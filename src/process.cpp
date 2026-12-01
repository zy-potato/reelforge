#include "process.hpp"

#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <thread>

#include "raii.hpp"

namespace gs::vid {
namespace {

bool setNonBlocking(int fd) noexcept {
  const int flags = ::fcntl(fd, F_GETFL, 0);
  if (flags < 0) return false;
  return ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
}

bool createPipeCloexec(int fds[2]) noexcept {
#ifdef __linux__
  return ::pipe2(fds, O_CLOEXEC) == 0;
#else
  if (::pipe(fds) != 0) return false;
  ::fcntl(fds[0], F_SETFD, FD_CLOEXEC);
  ::fcntl(fds[1], F_SETFD, FD_CLOEXEC);
  return true;
#endif
}

int reapChild(pid_t pid, int* status) noexcept {
  for (;;) {
    const pid_t r = ::waitpid(pid, status, WNOHANG);
    if (r == -1 && errno == EINTR) continue;
    return static_cast<int>(r);
  }
}

void waitChildBlocking(pid_t pid, int* status) noexcept {
  for (;;) {
    const pid_t r = ::waitpid(pid, status, 0);
    if (r == -1 && errno == EINTR) continue;
    break;
  }
}

// 优先按进程组 (-pid) 投递信号，连带清理子进程可能派生的孙进程；若 setpgid 尚未生效则回退单进程 pid
void signalChildGroup(pid_t pid, int sig) noexcept {
  if (pid <= 0) return;
  if (::kill(-pid, sig) != 0) {
    ::kill(pid, sig);
  }
}

}  // namespace

ProcessResult runProcess(const std::vector<std::string>& argv,
                         std::chrono::milliseconds timeout,
                         std::stop_token stopToken,
                         std::size_t maxOutputBytes) {
  ProcessResult res;
  if (argv.empty() || argv[0].empty()) return res;

  int rawPipe[2]{-1, -1};
  if (!createPipeCloexec(rawPipe)) {
    res.output = "pipe failed";
    return res;
  }
  UniqueFd readFd{rawPipe[0]};
  UniqueFd writeFd{rawPipe[1]};
  setNonBlocking(readFd.get());

  // fork 前先把 argv 指针数组准备在父进程内存上，保证 fork 后子进程仅调 async-signal-safe 系统调用
  std::vector<char*> cArgs;
  cArgs.reserve(argv.size() + 1);
  for (const auto& arg : argv) cArgs.push_back(const_cast<char*>(arg.c_str()));
  cArgs.push_back(nullptr);

  const pid_t pid = ::fork();
  if (pid < 0) {
    res.output = "fork failed";
    return res;
  }

  if (pid == 0) {
    // 1. 独立进程组（pgid = pid）：超时/取消时 kill(-pid, SIGKILL) 可整组清理，防孤儿孙进程残留占住管道
    (void)::setpgid(0, 0);

    // 2. 恢复默认信号处置与清空信号掩码（execve 会继承 SIG_IGN 与掩码，必须显式还原）
    struct sigaction dfl {};
    dfl.sa_handler = SIG_DFL;
    sigemptyset(&dfl.sa_mask);
    ::sigaction(SIGTERM, &dfl, nullptr);
    ::sigaction(SIGINT, &dfl, nullptr);
    ::sigaction(SIGPIPE, &dfl, nullptr);
    sigset_t emptyMask;
    sigemptyset(&emptyMask);
    ::sigprocmask(SIG_SETMASK, &emptyMask, nullptr);

    // 3. 脱离控制终端输入、合并 stdout/stderr 到管道写端并直接 execvp
    readFd.reset();
    const int devNull = ::open("/dev/null", O_RDONLY);
    if (devNull >= 0) {
      if (devNull != STDIN_FILENO) {
        ::dup2(devNull, STDIN_FILENO);
        ::close(devNull);
      }
    }
    ::dup2(writeFd.get(), STDOUT_FILENO);
    ::dup2(writeFd.get(), STDERR_FILENO);
    // 防御低 fd 边界：若父进程此前关闭过 1/2，writeFd 本身可能就是 1 或 2，此时释放所有权而不 close
    if (writeFd.get() > STDERR_FILENO) {
      writeFd.reset();
    } else {
      (void)writeFd.release();
    }
    ::execvp(cArgs[0], cArgs.data());
    ::_exit(127);
  }

  // 父进程也尝试设置一次 setpgid，消除父发信号与子执行 setpgid 之间的竞态窗口（EACCES 忽略即可）
  (void)::setpgid(pid, pid);
  // 父进程立即关闭写端，否则 read() 永远收不到 EOF
  writeFd.reset();

  const auto deadline = std::chrono::steady_clock::now() + timeout;
  bool sentTerm = false;
  auto termSentAt = std::chrono::steady_clock::time_point{};
  bool pipeOpen = true;
  int childStatus = 0;
  bool reaped = false;

  auto drainPipeNonBlocking = [&]() {
    char buf[4096];
    for (;;) {
      const ssize_t n = ::read(readFd.get(), buf, sizeof(buf));
      if (n > 0) {
        if (res.output.size() < maxOutputBytes) {
          const std::size_t take =
              std::min<std::size_t>(static_cast<std::size_t>(n), maxOutputBytes - res.output.size());
          res.output.append(buf, take);
        }
      } else if (n == 0) {
        pipeOpen = false;
        readFd.reset();
        break;
      } else if (errno == EINTR) {
        continue;
      } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
        break;
      } else {
        pipeOpen = false;
        readFd.reset();
        break;
      }
    }
  };

  while (pipeOpen || !reaped) {
    const auto now = std::chrono::steady_clock::now();

    if (!reaped) {
      const int r = reapChild(pid, &childStatus);
      if (r == pid || (r < 0 && errno == ECHILD)) {
        reaped = true;
      }
    }

    // 子进程已退出后，内核管道缓冲中已写入的数据可非阻塞一次性读空；
    // 若仍有孙进程意外继承了写端，不能无限 poll 卡死 Worker，读完当前缓冲即主动关闭读端并整组清理
    if (reaped) {
      if (pipeOpen) {
        drainPipeNonBlocking();
        if (pipeOpen) {
          signalChildGroup(pid, SIGKILL);
          pipeOpen = false;
          readFd.reset();
        }
      }
      break;
    }

    if (now >= deadline || stopToken.stop_requested()) {
      if (stopToken.stop_requested()) {
        res.cancelled = true;
      } else {
        res.timedOut = true;
      }

      if (!sentTerm) {
        signalChildGroup(pid, SIGTERM);
        sentTerm = true;
        termSentAt = now;
      } else if (now - termSentAt >= std::chrono::seconds(2)) {
        // SIGTERM 宽限 2 秒仍不退出的僵死转码进程（如畸形码流卡死解码器）强制 SIGKILL + waitpid 彻底回收
        signalChildGroup(pid, SIGKILL);
        waitChildBlocking(pid, &childStatus);
        reaped = true;
        if (pipeOpen) {
          drainPipeNonBlocking();
          pipeOpen = false;
          readFd.reset();
        }
        break;
      }
    }

    if (pipeOpen) {
      const int pollWaitMs = sentTerm ? 40 : 100;
      struct pollfd pfd{.fd = readFd.get(), .events = POLLIN | POLLHUP, .revents = 0};
      const int pr = ::poll(&pfd, 1, pollWaitMs);
      if (pr > 0) {
        drainPipeNonBlocking();
      }
    } else {
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
  }

  if (WIFEXITED(childStatus)) {
    res.exitCode = WEXITSTATUS(childStatus);
  } else if (WIFSIGNALED(childStatus)) {
    res.termSignal = WTERMSIG(childStatus);
  }
  return res;
}

}  // namespace gs::vid
