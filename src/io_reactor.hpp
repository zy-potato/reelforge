// 手写 epoll Reactor + C++20 协程 I/O awaiter（VW-1，docs/data/vw-1-io-reactor.md，LEARNING §2）：
// 1. 结构：epoll_create1(EPOLL_CLOEXEC) + eventfd 唤醒 + 单个 std::jthread 跑 epoll_wait；超时由 steady_clock
//    deadline 有序集合管理，epoll_wait 的 timeout 取最近 deadline（无 deadline 时无限等），绝不固定周期轮询；
// 2. 只唤醒一次：每个挂起点（IoWaitOp）的「就绪 / 超时 / stop_token 取消 / Reactor 停机」四条路径
//    以同一个原子状态 compare_exchange 竞争，唯一胜者负责注销与恢复，严禁双重 resume；
// 3. 恢复线程：Reactor 线程只做「判定 + 投递」，业务续体一律经 ThreadPool 恢复；投递被拒（停机）时以 Cancelled 就地恢复，
//    此时协程只会执行清理代码（整组 SIGKILL + waitpid），保证协程帧被销毁而非悬空泄漏。
// 非 Linux 平台无 epoll：构造即抛错，配置层强制 GS_VID_IO_MODE=blocking，永远不会走到这里。
#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <stop_token>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "raii.hpp"
#include "thread_pool.hpp"

namespace gs::vid {

enum class IoWaitStatus : std::uint8_t {
  Ready,      // 某个 fd 可读 / 挂断 / 出错（恢复方仍须自行非阻塞读到 EAGAIN 或探测子进程）
  TimedOut,   // 到达 deadline
  Cancelled,  // stop_token 取消、Reactor 停机或线程池拒绝投递
  Error,      // epoll_ctl 注册失败（error 为 errno），调用方应降级为同步等待
};

struct IoWaitResult {
  IoWaitStatus status = IoWaitStatus::Cancelled;
  std::uint32_t readyMask = 0;  // bit i = fds[i] 首先就绪（仅提示）
  int error = 0;
};

class IoReactor;

namespace detail {

inline constexpr std::size_t kMaxWaitFds = 2;

struct IoWaitOp {
  // Idle → Armed → Done 为正常路径；Idle → CancelEarly 表示 stop_callback 在登记前就已触发（含构造时同步回调）
  enum State : std::uint8_t { kIdle = 0, kArmed = 1, kDone = 2, kCancelEarly = 3 };

  IoReactor* reactor = nullptr;
  ThreadPool* pool = nullptr;
  std::array<int, kMaxWaitFds> fds{-1, -1};
  std::size_t nfds = 0;
  bool hasDeadline = false;
  std::chrono::steady_clock::time_point deadline{};
  std::uint64_t id = 0;  // 0 = 未登记（只在 Reactor 锁内读写）
  std::coroutine_handle<> handle{};
  std::atomic<std::uint8_t> state{kIdle};
  IoWaitResult result{};
};

struct CancelOnStop {
  IoWaitOp* op;
  void operator()() const noexcept;
};

}  // namespace detail

// 单次 co_await 的等待体：生命周期在协程帧内，析构时保证已从 Reactor 注销（含协程被提前销毁的路径）。
class [[nodiscard]] IoWaitAwaiter {
 public:
  IoWaitAwaiter(IoReactor& reactor, ThreadPool& pool, std::span<const int> fds,
                std::optional<std::chrono::steady_clock::time_point> deadline, std::stop_token stopToken) noexcept;
  ~IoWaitAwaiter();

  IoWaitAwaiter(const IoWaitAwaiter&) = delete;
  IoWaitAwaiter& operator=(const IoWaitAwaiter&) = delete;
  IoWaitAwaiter(IoWaitAwaiter&&) = delete;
  IoWaitAwaiter& operator=(IoWaitAwaiter&&) = delete;

  bool await_ready() noexcept;
  bool await_suspend(std::coroutine_handle<> h) noexcept;
  IoWaitResult await_resume() const noexcept { return op_.result; }

 private:
  detail::IoWaitOp op_;
  std::stop_token stopToken_;
  std::optional<std::stop_callback<detail::CancelOnStop>> stopCb_;
};

class IoReactor {
 public:
  using Clock = std::chrono::steady_clock;

  IoReactor();  // 失败抛 std::system_error
  ~IoReactor();

  IoReactor(const IoReactor&) = delete;
  IoReactor& operator=(const IoReactor&) = delete;
  IoReactor(IoReactor&&) = delete;
  IoReactor& operator=(IoReactor&&) = delete;

  // 等待任一 fd（最多 2 个）可读，或到达 deadline，或 stopToken 取消。恢复后一定已在 epoll 中注销全部 fd。
  // 调用方约定（审查 L-5）：收到 Cancelled 且并非自己的 stopToken 触发时（Reactor 停机 / 线程池拒绝投递），
  // 协程可能正运行在 Reactor 线程或取消方线程上，只允许执行清理（杀进程、回收、释放资源）后尽快结束，不得继续业务续体。
  // 生命周期约定（审查 L-1）：挂起中的协程只有在尚无任何路径取得恢复权时才可被外部 destroy（析构路径会注销）；
  // 一旦就绪/超时/取消已判定，恢复已在投递途中，此时 destroy 属于调用方错误。生产代码从不外部销毁挂起协程。
  [[nodiscard]] IoWaitAwaiter waitReadable(ThreadPool& pool, std::span<const int> fds,
                                           std::optional<Clock::time_point> deadline,
                                           std::stop_token stopToken = {}) noexcept {
    return IoWaitAwaiter{*this, pool, fds, deadline, std::move(stopToken)};
  }

  [[nodiscard]] IoWaitAwaiter sleepUntil(ThreadPool& pool, Clock::time_point deadline,
                                         std::stop_token stopToken = {}) noexcept {
    return IoWaitAwaiter{*this, pool, {}, deadline, std::move(stopToken)};
  }

  // 幂等停机：拒绝新登记，以 Cancelled 唤醒全部挂起者并 join Reactor 线程。
  void stop() noexcept;

  [[nodiscard]] bool stopping() const noexcept { return stopping_.load(std::memory_order_acquire); }
  [[nodiscard]] std::thread::id threadId() const noexcept { return threadId_; }
  // 当前仍登记在 Reactor 中的挂起点数量（测试与诊断用）
  [[nodiscard]] std::size_t registeredCount() const;

 private:
  friend class IoWaitAwaiter;
  friend struct detail::CancelOnStop;

  struct PendingResume {
    std::coroutine_handle<> handle;
    ThreadPool* pool;
    detail::IoWaitOp* op;
  };

  bool arm(detail::IoWaitOp& op) noexcept;
  void cancelArmed(detail::IoWaitOp& op) noexcept;
  void abandon(detail::IoWaitOp& op) noexcept;
  void detachLocked(detail::IoWaitOp& op) noexcept;
  void dispatch(const PendingResume& r) noexcept;
  void wake() noexcept;
  int computeTimeoutMs() const;
  void loop() noexcept;

  UniqueFd epollFd_;
  UniqueFd wakeFd_;
  std::atomic<bool> stopping_{false};
  std::mutex stopMu_;
  mutable std::mutex mu_;
  std::uint64_t nextId_ = 1;
  bool loopExited_ = false;
  std::unordered_map<std::uint64_t, detail::IoWaitOp*> ops_;
  std::set<std::pair<Clock::time_point, std::uint64_t>> deadlines_;
  std::vector<PendingResume> pendingResumes_;
  std::thread::id threadId_{};
  // thread_ 最后声明：析构时最先 join，之后才销毁锁、容器与 fd
  std::jthread thread_;
};

}  // namespace gs::vid
