// 引力切片 C++20 异步视频安全转码 Worker 入口（docs/data/v1.2-6-media-stickers.md）。
//
// 信号安全设计（LEARNING §2 · Linux 系统编程高频考点）：
// 注意：C++20 std::stop_source::request_stop() 并非 POSIX async-signal-safe！
// 其内部需获取自旋锁遍历并同步回调已注册的 std::stop_callback（如 condition_variable_any 内部互斥锁），
// 若 SIGTERM 恰好打断正在持锁的主线程/心跳线程，在信号处理函数内直接调 request_stop() 会触发死锁。
// 因此这里采用经典的 Self-Pipe Trick：
//   1. 信号处理函数仅对非阻塞管道写 1 字节（::write 属 signal-safety(7) 严格异步信号安全系统调用）；
//   2. 独立守护 jthread 用 poll() 同时监听「信号管道」与「主流程退出管道」，在普通线程上下文安全调用 request_stop()。
//
// 【文件导读】
// 解决什么问题：进程入口。负责读配置、区分「健康检查」与「正常运行」两种模式、初始化 libcurl 全局状态，
// 并把 SIGTERM/SIGINT（docker stop / Ctrl+C）安全地转换成 std::stop_source 的停止请求，让 worker 优雅停机。
// 整体位置：调用 config.cpp 的 loadConfigFromEnv 与 worker.cpp 的 VideoWorker::run / runWorkerHealthcheck。
// 主要类型/函数：g_sigPipeWriteFd（信号处理函数可见的管道写端）、onTerminateSignal（信号处理函数）、
// makeNonblockCloexecPipe、SignalStopBridge（自管道信号桥）、CurlGlobalGuard、main。
// 建议阅读顺序：main → SignalStopBridge 构造 → onTerminateSignal → 监听线程 lambda → 析构。
// 信号基础（首次出现）：信号是内核异步打断进程的通知。sigaction 为某个信号注册处理函数；处理函数可能在任意线程、
// 任意指令处被插入执行，因此里面只能调用 async-signal-safe 函数（signal-safety(7) 列表，如 write/read/_exit），
// 不能加锁、不能分配内存、不能打日志。SA_RESTART 让被信号打断的部分系统调用自动重启而不是返回 EINTR。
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

// g_sigPipeWriteFd：信号处理函数只能访问全局变量；用原子 int 保存管道写端 fd，-1 表示桥未就绪/已拆除。
// static_assert 确保该原子类型无锁（有锁的原子在信号处理函数中使用同样会死锁）。
std::atomic<int> g_sigPipeWriteFd{-1};
static_assert(std::atomic<int>::is_always_lock_free, "signal pipe fd atomic must be lock-free");

// onTerminateSignal：SIGTERM/SIGINT 的处理函数。只做一件事：向信号管道写 1 字节。
// 保存并恢复 errno：被打断的代码可能正准备读取 errno，处理函数里的 write 不能把它改掉。
// extern "C"：使用 C 链接方式，与 sigaction 期望的函数指针类型一致。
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

// makeNonblockCloexecPipe：创建非阻塞 + close-on-exec 的管道（pipe2 等概念见 process.cpp 的解释）。
// 非阻塞写端保证信号处理函数永远不会阻塞；非阻塞读端便于监听线程一次读空。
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
// SignalStopBridge：「自管道技巧（self-pipe trick）」的 RAII 实现。
// 所有权：main 的局部对象；持有两对管道 fd 与一个监听线程；析构时恢复默认信号处置并汇合线程。
// 构造参数 stopSrc 必须活得比本对象久（main 中 stopSource 先声明）。
// 线程模型：信号处理函数（任意线程）→ 写 sigWrite_；监听线程 watcher_ poll 两个读端 → 在普通线程上下文调 request_stop()。
class SignalStopBridge {
 public:
  // 构造：① 创建信号管道与退出管道，失败则直接请求停止（无法可靠处理信号时不启动 worker）；
  // ② 发布写端 fd 给信号处理函数；③ 注册 SIGTERM/SIGINT 处理函数，忽略 SIGPIPE（向已关闭的 socket/管道写时
  // 不要让进程被杀，而是让 write 返回 EPIPE）；④ 启动监听线程。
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

    // 监听线程：poll 无限等待两个读端。
    // 信号管道可读 → 读空后 request_stop()，退出线程；退出管道挂断（析构时关闭了写端）→ 直接退出线程；
    // poll 被信号打断（EINTR）则重试，其他错误退出。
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

  // 析构：① 让信号处理函数不再写管道；② 恢复默认信号处置；③ 关闭退出管道写端唤醒监听线程；④ join。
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
  // 成员：sigRead_/sigWrite_ 信号管道；quitRead_/quitWrite_ 退出管道；watcher_ 最后声明（析构时最先汇合，之后才关 fd）。
  gs::vid::UniqueFd sigRead_;
  gs::vid::UniqueFd sigWrite_;
  gs::vid::UniqueFd quitRead_;
  gs::vid::UniqueFd quitWrite_;
  std::jthread watcher_;
};

// CurlGlobalGuard：libcurl 要求在创建任何线程使用 curl 之前调用一次 curl_global_init，进程结束前调用 curl_global_cleanup。
// 用 RAII 对象绑定到 main 的作用域。
struct CurlGlobalGuard {
  CurlGlobalGuard() { curl_global_init(CURL_GLOBAL_DEFAULT); }
  ~CurlGlobalGuard() { curl_global_cleanup(); }
  CurlGlobalGuard(const CurlGlobalGuard&) = delete;
  CurlGlobalGuard& operator=(const CurlGlobalGuard&) = delete;
};

}  // namespace

// main：
// ① 从环境变量读取配置；
// ② 带 --healthcheck 参数时只做健康检查并以其返回值退出（Docker HEALTHCHECK 调用，不启动 worker）；
// ③ 初始化 curl → 创建停止源 → 安装信号桥 → 运行 worker（阻塞直到停机）→ 返回退出码。
// 局部对象析构顺序与声明相反：worker → sigBridge → stopSource → curlGuard，保证监听线程引用的 stopSource 仍然有效。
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
