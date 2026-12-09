// 【文件导读】子进程执行器的实现（对外语义见 process.hpp）。
// 函数清单（阅读顺序）：
// - setNonBlocking / createPipeCloexec：fd 小工具
// - reapChild / waitChildBlocking：非阻塞 / 阻塞回收子进程
// - signalChildGroup：向整个进程组发信号
// - spawnChild：fork + execvp 的唯一入口（两个版本共用）
// - drainPipeNonBlocking / fillExitStatus：读输出、解析退出状态
// - openPidfd：为子进程拿一个可 epoll 的 pidfd
// - runProcess：同步版主循环；runProcessAsync：协程版主循环
// 本文件第一次出现的 POSIX 概念：
// - fork()：复制当前进程，父进程返回子进程 pid，子进程返回 0，失败返回 -1。子进程只复制「调用 fork 的那一个线程」，
//   其他线程持有的锁可能永远处于加锁状态，所以多线程程序中 fork 之后、exec 之前只能调用 async-signal-safe 函数（不能 malloc、不能打日志）。
// - execvp(file, argv)：在 PATH 中查找 file，用新程序替换当前进程映像（pid 不变）；成功则永不返回，返回即失败。
//   argv 数组以 nullptr 结尾；参数逐个原样传递，不经 Shell 解析，因此不存在 ; | $() 之类的注入。
// - _exit(code)：立即结束进程，不执行 atexit、不刷新 stdio 缓冲（fork 出的子进程失败时必须用它而不是 exit）。
// - waitpid(pid, &status, flags)：回收已退出的子进程并取得退出状态；不回收的子进程会变成「僵尸」占着进程表项。
//   WNOHANG：子进程还没退出就立即返回 0 而不阻塞。返回 -1 且 errno==ECHILD 表示已无此子进程（已被回收）。
// - 进程组：setpgid(0,0) 让子进程自成一个新进程组（组号 = 自己的 pid）；kill(-pgid, sig) 向整个组发信号，
//   ffmpeg 若派生了孙进程也能一并杀掉。
// - pipe2(fds, O_CLOEXEC)：创建管道，fds[0] 读端、fds[1] 写端；O_CLOEXEC 表示 exec 时自动关闭，防止 fd 泄漏给子进程。
//   O_NONBLOCK（经 fcntl 设置）让 read 在无数据时返回 EAGAIN 而不是阻塞。所有写端都关闭后，读端 read 返回 0（EOF）。
// - SIGTERM 礼貌请求退出（可被捕获处理），SIGKILL 强制杀死（不可捕获）。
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

// setNonBlocking：fcntl(F_GETFL) 读出文件状态标志，或上 O_NONBLOCK 后 F_SETFL 写回。返回是否成功。
bool setNonBlocking(int fd) noexcept {
  const int flags = ::fcntl(fd, F_GETFL, 0);
  if (flags < 0) return false;
  return ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
}

// createPipeCloexec：Linux 用 pipe2 原子地创建带 O_CLOEXEC 的管道；其他平台先 pipe 再逐个设 FD_CLOEXEC
// （两步之间若别的线程 fork 会有泄漏窗口，仅用于非 Linux 的本机测试）。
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

// reapChild：非阻塞回收。返回 pid = 已回收（status 有效）；0 = 仍在运行；-1 = 出错（看 errno）。被信号打断（EINTR）则重试。
int reapChild(pid_t pid, int* status) noexcept {
  for (;;) {
    const pid_t r = ::waitpid(pid, status, WNOHANG);
    if (r == -1 && errno == EINTR) continue;
    return static_cast<int>(r);
  }
}

// waitChildBlocking：阻塞直到子进程退出并回收。只在已发送 SIGKILL 之后调用，因此不会长时间阻塞。
void waitChildBlocking(pid_t pid, int* status) noexcept {
  for (;;) {
    const pid_t r = ::waitpid(pid, status, 0);
    if (r == -1 && errno == EINTR) continue;
    break;
  }
}

// 优先按进程组 (-pid) 投递信号，连带清理子进程可能派生的孙进程；若 setpgid 尚未生效则回退单进程 pid
// signalChildGroup：先尝试 kill(-pid) 发给整个进程组，失败（例如组尚未建立）再发给单个进程。
void signalChildGroup(pid_t pid, int sig) noexcept {
  if (pid <= 0) return;
  if (::kill(-pid, sig) != 0) {
    ::kill(pid, sig);
  }
}

// SpawnedChild：spawnChild 的返回值。pid = -1 表示启动失败；readFd 是子进程 stdout/stderr 管道的读端（非阻塞），所有权归调用方。
struct SpawnedChild {
  pid_t pid = -1;
  UniqueFd readFd;
};

// 同步版与协程版共用的 fork/exec 红线：fork 前备好 argv、子进程 setpgid + 复位信号处置与掩码 + _exit(127)。
// 失败时返回 pid=-1 并把原因写入 err（不含 argv，零敏感日志）。
// spawnChild：运行在调用者线程（线程池线程）。
// ① 创建 CLOEXEC 管道，读端设非阻塞；
// ② fork 之前在父进程里构造 char* argv 数组（fork 后子进程不能再分配内存）；
// ③ fork：失败返回 pid=-1；
// ④ 子进程分支（pid==0）：设独立进程组 → 复位信号处置与信号掩码 → stdin 接 /dev/null、stdout/stderr 接管道写端 → execvp；
//    execvp 返回说明启动失败（如找不到程序），_exit(127)（127 是 Shell 约定的「命令未找到」）；
// ⑤ 父进程分支：再设一次进程组（父子谁先执行不确定，两边都设可消除竞态），关闭自己的写端，返回 pid 与读端。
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
    // setpgid(0, 0)：把调用进程（子进程自己）放进以自身 pid 为组号的新进程组。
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
    // dup2(old, new)：让 new 号 fd 指向 old 所指的同一个打开文件（必要时先关闭 new）。这里把 1、2 号重定向到管道写端，
    // dup2 出来的 fd 不带 CLOEXEC，因此 exec 后 ffmpeg 仍能写它们；原 writeFd 带 CLOEXEC，关不关都会在 exec 时关闭。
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
// drainPipeNonBlocking：循环 read 直到 EAGAIN。返回 true = 管道仍打开（暂时没数据）；false = 已 EOF 或出错（读端已关闭）。
// read 返回值：>0 读到字节；0 = EOF（所有写端已关闭）；-1 看 errno（EINTR 重试、EAGAIN/EWOULDBLOCK 暂无数据）。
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

// fillExitStatus：解析 waitpid 的 status。WIFEXITED/WEXITSTATUS = 正常退出及退出码；WIFSIGNALED/WTERMSIG = 被信号终止及信号编号。
void fillExitStatus(ProcessResult& res, int childStatus) noexcept {
  if (WIFEXITED(childStatus)) {
    res.exitCode = WEXITSTATUS(childStatus);
  } else if (WIFSIGNALED(childStatus)) {
    res.termSignal = WTERMSIG(childStatus);
  }
}

// 测试开关：为 true 时 openPidfd 一律返回 -1，模拟旧内核，覆盖降级路径。
std::atomic<bool> gPidfdDisabledForTesting{false};

// pidfd：把「子进程退出」变成一个可 epoll 的 fd，和管道读端一起等，免去 SIGCHLD 处理器/signalfd 的进程级全局副作用
// （signalfd 需要全进程屏蔽 SIGCHLD，且会抢走其他组件的子进程通知）。内核 < 5.3 或 seccomp 拦截时返回 -1 走降级。
// openPidfd：pidfd_open（Linux 5.3+）返回一个指向该进程的 fd，进程退出时该 fd 变为可读，因此可以和管道一起放进 epoll 等待。
// glibc 旧版本没有包装函数，所以用 syscall(SYS_pidfd_open, ...) 直接发起系统调用。失败返回 -1，调用方降级为定时 waitpid 探测。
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

// runProcess（同步版）：运行在调用者线程，整个过程阻塞该线程。
// 主循环（直到「管道已关闭且子进程已回收」）：
// ① 非阻塞探测子进程是否已退出；
// ② 已退出：读空管道残留；若管道仍未 EOF（孙进程继承了写端），整组 SIGKILL 并关闭读端，结束循环；
// ③ 超时或被取消：首次发 SIGTERM 并记时；SIGTERM 后超过 2 秒仍未退出则 SIGKILL + 阻塞回收，结束循环；
// ④ 管道打开时 poll 最多 100ms（SIGTERM 后 40ms）等新输出并读走；管道已关闭则 sleep 20ms 后再探测回收。
// 最后把退出状态写进结果。
// poll（首次出现）：传入一组 {fd, 关心的事件}，阻塞到其中有事件或超时（毫秒），返回就绪数量（0 = 超时，-1 = 出错）。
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

  // drainPipe：读走当前可读的全部输出，并更新 pipeOpen。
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
// setPidfdDisabledForTesting：仅测试使用（见 process_async_test.cpp）。
void setPidfdDisabledForTesting(bool disabled) noexcept {
  gPidfdDisabledForTesting.store(disabled, std::memory_order_relaxed);
}
}  // namespace detail

// runProcessAsync（协程版）：调用者通常在线程池线程上 co_await 它；等待期间协程挂起、线程被释放；
// 被 Reactor 唤醒后由线程池线程恢复（停机时也可能在 Reactor 线程就地恢复，只做清理）。
// 主循环每轮：
// ① 读空管道 + 非阻塞探测回收（不管被谁唤醒都做一遍，避免依赖唤醒原因）；
// ② 已回收：处理残留输出（孙进程占着写端时整组 SIGKILL），结束循环；
// ③ 超时/取消：首次发 SIGTERM；宽限 2 秒到期则 forceKillAndReap 并结束；
// ④ 组装要等的 fd（管道读端 + pidfd）与本轮 deadline（SIGTERM 前用总 deadline，之后用宽限到期时刻；
//    没有 pidfd 时最多等 100ms 就回来探测一次 waitpid）；
// ⑤ co_await reactor.waitReadable 挂起；
// ⑥ 根据结果：Error → 降级为一次 100ms 的同步 poll 后继续循环；
//    非本任务 stop_token 引起的 Cancelled（Reactor/线程池停机，或 SIGTERM 后不再挂 token 却被取消）→ 只做清理并结束；
//    其他情况（Ready / TimedOut / 本任务取消）→ 回到 ① 重新判断。
// 非 Linux：直接调用同步版 runProcess。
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
  // forceKillAndReap：整组 SIGKILL → 阻塞回收 → 读走残留输出并关闭读端。只在必须立即结束时调用。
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
    // 这里排除的是「本任务 stop_token 触发且尚未发 SIGTERM」的取消：那种情况回到循环顶部走 ③ 的正常 SIGTERM→宽限流程。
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
