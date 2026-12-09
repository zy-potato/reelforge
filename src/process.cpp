#include "process.hpp"

#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#ifdef __linux__
#include <sys/syscall.h>
#endif

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <cstring>
#include <span>
#include <thread>

#include "io_reactor.hpp"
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

struct SpawnedChild {
  pid_t pid = -1;
  UniqueFd readFd;
};

// 同步版与协程版共用的 fork/exec 红线：fork 前备好 argv、子进程 setpgid + 复位信号处置与掩码 + _exit(127)。
// 失败时返回 pid=-1 并把原因写入 err（不含 argv，零敏感日志）。
SpawnedChild spawnChild(const std::vector<std::string>& argv, std::string& err) {
  SpawnedChild child;
  int rawPipe[2]{-1, -1};
  if (!createPipeCloexec(rawPipe)) {
    err = "pipe failed";
    return child;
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
    err = "fork failed";
    return child;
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
  child.pid = pid;
  child.readFd = std::move(readFd);
  return child;
}

// 非阻塞读到 EAGAIN；超过上限的部分照常读走丢弃（防子进程写满管道阻塞）。返回管道是否仍打开。
bool drainPipeNonBlocking(UniqueFd& readFd, std::string& out, std::size_t maxOutputBytes) {
  char buf[4096];
  for (;;) {
    const ssize_t n = ::read(readFd.get(), buf, sizeof(buf));
    if (n > 0) {
      if (out.size() < maxOutputBytes) {
        const std::size_t take = std::min<std::size_t>(static_cast<std::size_t>(n), maxOutputBytes - out.size());
        out.append(buf, take);
      }
    } else if (n == 0) {
      readFd.reset();
      return false;
    } else if (errno == EINTR) {
      continue;
    } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
      return true;
    } else {
      readFd.reset();
      return false;
    }
  }
}

void fillExitStatus(ProcessResult& res, int childStatus) noexcept {
  if (WIFEXITED(childStatus)) {
    res.exitCode = WEXITSTATUS(childStatus);
  } else if (WIFSIGNALED(childStatus)) {
    res.termSignal = WTERMSIG(childStatus);
  }
}

std::atomic<bool> gPidfdDisabledForTesting{false};

// pidfd：把「子进程退出」变成一个可 epoll 的 fd，和管道读端一起等，免去 SIGCHLD 处理器/signalfd 的进程级全局副作用
// （signalfd 需要全进程屏蔽 SIGCHLD，且会抢走其他组件的子进程通知）。内核 < 5.3 或 seccomp 拦截时返回 -1 走降级。
int openPidfd(pid_t pid) noexcept {
#if defined(__linux__) && defined(SYS_pidfd_open)
  if (gPidfdDisabledForTesting.load(std::memory_order_relaxed)) return -1;
  const long fd = ::syscall(SYS_pidfd_open, pid, 0);  // pidfd 天生 O_CLOEXEC
  return fd >= 0 ? static_cast<int>(fd) : -1;
#else
  (void)pid;
  return -1;
#endif
}

}  // namespace

ProcessResult runProcess(const std::vector<std::string>& argv,
                         std::chrono::milliseconds timeout,
                         std::stop_token stopToken,
                         std::size_t maxOutputBytes) {
  ProcessResult res;
  if (argv.empty() || argv[0].empty()) return res;

  SpawnedChild child = spawnChild(argv, res.output);
  if (child.pid < 0) return res;
  const pid_t pid = child.pid;
  UniqueFd& readFd = child.readFd;

  const auto deadline = std::chrono::steady_clock::now() + timeout;
  bool sentTerm = false;
  auto termSentAt = std::chrono::steady_clock::time_point{};
  bool pipeOpen = true;
  int childStatus = 0;
  bool reaped = false;

  auto drainPipe = [&]() { pipeOpen = drainPipeNonBlocking(readFd, res.output, maxOutputBytes); };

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
        drainPipe();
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
          drainPipe();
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
        drainPipe();
      }
    } else {
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
  }

  fillExitStatus(res, childStatus);
  return res;
}

namespace detail {
void setPidfdDisabledForTesting(bool disabled) noexcept {
  gPidfdDisabledForTesting.store(disabled, std::memory_order_relaxed);
}
}  // namespace detail

Task<ProcessResult> runProcessAsync(IoReactor& reactor,
                                    ThreadPool& pool,
                                    std::vector<std::string> argv,
                                    std::chrono::milliseconds timeout,
                                    std::stop_token stopToken,
                                    std::size_t maxOutputBytes) {
#ifndef __linux__
  (void)reactor;
  (void)pool;
  co_return runProcess(argv, timeout, stopToken, maxOutputBytes);
#else
  using Clock = std::chrono::steady_clock;
  // 降级模式（无 pidfd）下周期探测 waitpid 的间隔：只在旧内核/seccomp 拦截时出现，正常路径零轮询
  constexpr auto kFallbackReapPoll = std::chrono::milliseconds(100);
  constexpr auto kTermGrace = std::chrono::seconds(2);

  ProcessResult res;
  if (argv.empty() || argv[0].empty()) co_return res;

  SpawnedChild child = spawnChild(argv, res.output);
  if (child.pid < 0) co_return res;
  const pid_t pid = child.pid;
  UniqueFd readFd = std::move(child.readFd);
  UniqueFd pidFd{openPidfd(pid)};

  const auto deadline = Clock::now() + timeout;
  bool sentTerm = false;
  auto termSentAt = Clock::time_point{};
  bool pipeOpen = true;
  int childStatus = 0;
  bool reaped = false;

  // 只做清理：整组 SIGKILL + 阻塞 waitpid（进程已被杀，回收是瞬时的）+ 读走残留输出
  auto forceKillAndReap = [&]() {
    signalChildGroup(pid, SIGKILL);
    waitChildBlocking(pid, &childStatus);
    reaped = true;
    if (pipeOpen) {
      (void)drainPipeNonBlocking(readFd, res.output, maxOutputBytes);
      pipeOpen = false;
      readFd.reset();
    }
  };

  for (;;) {
    // 每次被唤醒都无条件「读到 EAGAIN + 探测回收」：唤醒原因只是提示，LT+ONESHOT 下不依赖 readyMask 也不会漏事件
    if (pipeOpen) pipeOpen = drainPipeNonBlocking(readFd, res.output, maxOutputBytes);

    if (!reaped) {
      const int r = reapChild(pid, &childStatus);
      if (r == pid || (r < 0 && errno == ECHILD)) reaped = true;
    }

    // 与同步版一致：子进程已退出但孙进程仍占着管道写端时，读完当前缓冲即整组清理，绝不无限等待
    if (reaped) {
      if (pipeOpen) {
        pipeOpen = drainPipeNonBlocking(readFd, res.output, maxOutputBytes);
        if (pipeOpen) {
          signalChildGroup(pid, SIGKILL);
          pipeOpen = false;
          readFd.reset();
        }
      }
      break;
    }

    const auto now = Clock::now();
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
      } else if (now - termSentAt >= kTermGrace) {
        forceKillAndReap();
        break;
      }
    }

    std::array<int, detail::kMaxWaitFds> fds{-1, -1};
    std::size_t nfds = 0;
    if (pipeOpen) fds[nfds++] = readFd.get();
    if (pidFd) fds[nfds++] = pidFd.get();
    auto waitDeadline = sentTerm ? termSentAt + kTermGrace : deadline;
    if (!pidFd) waitDeadline = std::min(waitDeadline, now + kFallbackReapPoll);

    // SIGTERM 之后不再挂 stop_token：取消已经生效，只等 pidfd 或 2s 宽限到期。
    // awaiter 先落成具名局部再 co_await：GCC 12 对「co_await 完整表达式里条件运算符产生的类类型临时量」
    // 会重复析构（实测 stop_token 引用计数被多减一次 → ASan heap-use-after-free），具名变量规避该编译器缺陷。
    std::stop_token waitToken;
    if (!sentTerm) waitToken = stopToken;
    auto waiter = reactor.waitReadable(pool, std::span<const int>{fds.data(), nfds}, waitDeadline, std::move(waitToken));
    const IoWaitResult wr = co_await waiter;
    // 恢复时 Reactor 已对这些 fd 执行 EPOLL_CTL_DEL，之后本协程 close 它们是安全的

    if (wr.status == IoWaitStatus::Error) {
      // epoll 注册失败（如 ENOMEM）：本轮退化为一次有界同步 poll，语义不变
      std::array<pollfd, detail::kMaxWaitFds> pfds{};
      for (std::size_t i = 0; i < nfds; ++i) pfds[i] = pollfd{.fd = fds[i], .events = POLLIN, .revents = 0};
      (void)::poll(pfds.data(), static_cast<nfds_t>(nfds), 100);
      continue;
    }
    if (wr.status == IoWaitStatus::Cancelled &&
        (sentTerm || reactor.stopping() || !stopToken.stop_requested())) {
      // 不是本任务的 stop_token：Reactor 停机或线程池拒绝投递（可能正在 Reactor 线程上就地恢复），只做清理
      res.cancelled = true;
      forceKillAndReap();
      break;
    }
  }

  fillExitStatus(res, childStatus);
  co_return res;
#endif
}

}  // namespace gs::vid
