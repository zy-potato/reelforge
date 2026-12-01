// 引力切片 C++20 异步视频安全转码 Worker 入口（docs/data/v1.2-6-media-stickers.md）。
//
// 信号安全设计（LEARNING §2 · Linux 系统编程高频考点）：
// 注意：C++20 std::stop_source::request_stop() 并非 POSIX async-signal-safe！
// 其内部需获取自旋锁遍历并同步回调已注册的 std::stop_callback（如 condition_variable_any 内部互斥锁），
// 若 SIGTERM 恰好打断正在持锁的主线程/心跳线程，在信号处理函数内直接调 request_stop() 会触发死锁。
// 因此这里采用经典的 Self-Pipe Trick：
//   1. 信号处理函数仅对非阻塞管道写 1 字节（::write 属 signal-safety(7) 严格异步信号安全系统调用）；
//   2. 独立守护 jthread 用 poll() 同时监听「信号管道」与「主流程退出管道」，在普通线程上下文安全调用 request_stop()。
#include <curl/curl.h>
#include <fcntl.h>
#include <poll.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <csignal>
#include <stop_token>
#include <string_view>
#include <thread>

#include "config.hpp"
#include "log.hpp"
#include "raii.hpp"
#include "worker.hpp"

namespace {

std::atomic<int> g_sigPipeWriteFd{-1};
static_assert(std::atomic<int>::is_always_lock_free, "signal pipe fd atomic must be lock-free");

extern "C" void onTerminateSignal(int /*signo*/) {
  const int savedErrno = errno;
  const int fd = g_sigPipeWriteFd.load(std::memory_order_relaxed);
  if (fd >= 0) {
    const char byte = 1;
    // ::write 属于 POSIX signal-safety(7) 白名单；非阻塞写满时直接忽略（说明已有未读唤醒字节）
    [[maybe_unused]] const ssize_t n = ::write(fd, &byte, 1);
  }
  errno = savedErrno;
}

bool makeNonblockCloexecPipe(int fds[2]) noexcept {
#ifdef __linux__
  return ::pipe2(fds, O_CLOEXEC | O_NONBLOCK) == 0;
#else
  if (::pipe(fds) != 0) return false;
  for (int i = 0; i < 2; ++i) {
    ::fcntl(fds[i], F_SETFD, FD_CLOEXEC);
    const int fl = ::fcntl(fds[i], F_GETFL, 0);
    if (fl >= 0) ::fcntl(fds[i], F_SETFL, fl | O_NONBLOCK);
  }
  return true;
#endif
}

// RAII 自管道信号桥：构造即接管 SIGTERM/SIGINT，析构自动唤醒并汇合监听线程
class SignalStopBridge {
 public:
  explicit SignalStopBridge(std::stop_source& stopSrc) {
    int sigFds[2]{-1, -1};
    int quitFds[2]{-1, -1};
    if (!makeNonblockCloexecPipe(sigFds) || !makeNonblockCloexecPipe(quitFds)) {
      if (sigFds[0] >= 0) ::close(sigFds[0]);
      if (sigFds[1] >= 0) ::close(sigFds[1]);
      stopSrc.request_stop();
      return;
    }
    sigRead_.reset(sigFds[0]);
    sigWrite_.reset(sigFds[1]);
    quitRead_.reset(quitFds[0]);
    quitWrite_.reset(quitFds[1]);

    g_sigPipeWriteFd.store(sigWrite_.get(), std::memory_order_release);

    struct sigaction sa {};
    sa.sa_handler = onTerminateSignal;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = SA_RESTART;
    ::sigaction(SIGTERM, &sa, nullptr);
    ::sigaction(SIGINT, &sa, nullptr);
    std::signal(SIGPIPE, SIG_IGN);

    watcher_ = std::jthread([this, &stopSrc] {
      struct pollfd pfds[2]{
          {.fd = sigRead_.get(), .events = POLLIN, .revents = 0},
          {.fd = quitRead_.get(), .events = POLLIN | POLLHUP, .revents = 0},
      };
      for (;;) {
        const int r = ::poll(pfds, 2, -1);
        if (r < 0 && errno == EINTR) continue;
        if (r <= 0) break;
        if ((pfds[0].revents & POLLIN) != 0) {
          char drain[16];
          while (::read(sigRead_.get(), drain, sizeof(drain)) > 0) {}
          stopSrc.request_stop();
          break;
        }
        if ((pfds[1].revents & (POLLIN | POLLHUP | POLLERR)) != 0) {
          break;
        }
      }
    });
  }

  ~SignalStopBridge() {
    g_sigPipeWriteFd.store(-1, std::memory_order_release);
    std::signal(SIGTERM, SIG_DFL);
    std::signal(SIGINT, SIG_DFL);
    // 关闭 quitWrite_ 产生 POLLHUP，确保无信号正常退出时 watcher_ 立即解除阻塞并 join
    quitWrite_.reset();
    if (watcher_.joinable()) watcher_.join();
  }

  SignalStopBridge(const SignalStopBridge&) = delete;
  SignalStopBridge& operator=(const SignalStopBridge&) = delete;

 private:
  gs::vid::UniqueFd sigRead_;
  gs::vid::UniqueFd sigWrite_;
  gs::vid::UniqueFd quitRead_;
  gs::vid::UniqueFd quitWrite_;
  std::jthread watcher_;
};

struct CurlGlobalGuard {
  CurlGlobalGuard() { curl_global_init(CURL_GLOBAL_DEFAULT); }
  ~CurlGlobalGuard() { curl_global_cleanup(); }
  CurlGlobalGuard(const CurlGlobalGuard&) = delete;
  CurlGlobalGuard& operator=(const CurlGlobalGuard&) = delete;
};

}  // namespace

int main(int argc, char** argv) {
  auto cfg = gs::vid::loadConfigFromEnv();
  if (argc > 1 && std::string_view{argv[1]} == "--healthcheck") {
    std::signal(SIGPIPE, SIG_IGN);
    return gs::vid::runWorkerHealthcheck(cfg);
  }

  CurlGlobalGuard curlGuard;
  std::stop_source stopSource;
  SignalStopBridge sigBridge{stopSource};

  gs::vid::log::info("starting video worker");
  gs::vid::VideoWorker worker{std::move(cfg)};
  const int rc = worker.run(stopSource.get_token());
  gs::vid::log::info(rc == 0 ? "stopped gracefully" : "stopped with error");
  return rc;
}
