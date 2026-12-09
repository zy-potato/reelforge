// 手写 epoll Reactor + C++20 协程 I/O awaiter（VW-1，docs/data/vw-1-io-reactor.md，LEARNING §2）：
// 1. 结构：epoll_create1(EPOLL_CLOEXEC) + eventfd 唤醒 + 单个 std::jthread 跑 epoll_wait；超时由 steady_clock
//    deadline 有序集合管理，epoll_wait 的 timeout 取最近 deadline（无 deadline 时无限等），绝不固定周期轮询；
// 2. 只唤醒一次：每个挂起点（IoWaitOp）的「就绪 / 超时 / stop_token 取消 / Reactor 停机」四条路径
//    以同一个原子状态 compare_exchange 竞争，唯一胜者负责注销与恢复，严禁双重 resume；
// 3. 恢复线程：Reactor 线程只做「判定 + 投递」，业务续体一律经 ThreadPool 恢复；投递被拒（停机）时以 Cancelled 就地恢复，
//    此时协程只会执行清理代码（整组 SIGKILL + waitpid），保证协程帧被销毁而非悬空泄漏。
// 非 Linux 平台无 epoll：构造即抛错，配置层强制 GS_VID_IO_MODE=blocking，永远不会走到这里。
//
// 【文件导读】
// 解决什么问题：转码一个视频要等 ffmpeg 子进程几十秒到几十分钟。同步做法（process.cpp 的 runProcess）是让线程池线程
// 在 poll() 里一直陪着等；本文件提供一个「事件循环」：协程把要等的 fd 交给 Reactor 后挂起、把线程还给线程池，
// fd 就绪/超时/取消时 Reactor 再把协程投递回线程池继续执行。于是 2 个线程也能同时看管很多个子进程。
// 整体位置：上游是 process.cpp 的 runProcessAsync（co_await reactor.waitReadable(...)）与 worker.cpp（创建唯一的 IoReactor 实例）；
// 下游是 Linux epoll/eventfd 系统调用和 thread_pool.hpp 的 ThreadPool（恢复协程用）。
// 主要类型/函数：
// - IoWaitStatus / IoWaitResult：一次等待的结果（就绪 / 超时 / 取消 / 注册失败）
// - detail::IoWaitOp：一次挂起的全部状态（要等的 fd、deadline、协程句柄、原子状态机）
// - detail::CancelOnStop：stop_token 被触发时执行的回调
// - IoWaitAwaiter：co_await 的对象（await_ready / await_suspend / await_resume）
// - IoReactor：事件循环本体（waitReadable / sleepUntil / stop，以及私有的 arm / cancelArmed / abandon / dispatch / loop）
// 建议阅读顺序：本文件的 IoWaitOp 状态机注释 → IoWaitAwaiter → io_reactor.cpp 的 arm → loop → cancelArmed → dispatch → abandon。
// 协程基础（co_await 三个函数的调用时机等）见 coro_task.hpp 的解释。
//
// 【核心不变量：一次挂起只被恢复一次】
// 同一个挂起点可能同时被四条路径「抢着唤醒」：fd 就绪（Reactor 线程）、deadline 到期（Reactor 线程）、
// stop_token 取消（调用 request_stop 的任意线程）、Reactor 停机（Reactor 线程）。若两条路径都 resume 同一协程就是 UB。
// 解决办法：每条路径都先对 IoWaitOp::state 做 compare_exchange(Armed → Done)，只有 CAS 成功的唯一胜者
// 有权注销 fd 并投递恢复，失败者什么也不做。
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

// IoWaitStatus：co_await waitReadable(...) 的返回状态。
enum class IoWaitStatus : std::uint8_t {
  Ready,      // 某个 fd 可读 / 挂断 / 出错（恢复方仍须自行非阻塞读到 EAGAIN 或探测子进程）
  TimedOut,   // 到达 deadline
  Cancelled,  // stop_token 取消、Reactor 停机或线程池拒绝投递
  Error,      // epoll_ctl 注册失败（error 为 errno），调用方应降级为同步等待
};

// IoWaitResult：await_resume 返回给协程的结果。readyMask 只表示「是哪个 fd 先触发的」，恢复方仍应检查全部 fd。
struct IoWaitResult {
  IoWaitStatus status = IoWaitStatus::Cancelled;
  std::uint32_t readyMask = 0;  // bit i = fds[i] 首先就绪（仅提示）
  int error = 0;
};

class IoReactor;

namespace detail {

// 一次最多等 2 个 fd：runProcessAsync 只需要「输出管道 + pidfd」两个。
inline constexpr std::size_t kMaxWaitFds = 2;

// IoWaitOp：一次 co_await 的登记记录，内嵌在 IoWaitAwaiter 里（因此位于协程帧内），Reactor 只保存它的裸指针。
// 生命周期：随 IoWaitAwaiter 构造/析构；被登记期间 Reactor 的 ops_ 表里有指向它的指针，析构前必须先注销（abandon）。
// 线程安全：state 是原子变量，作为四路竞争的仲裁；id、ops_/deadlines_ 中的登记只在 Reactor 的 mu_ 锁内读写；
// result 由唯一胜者在恢复前写入，协程恢复后（经线程池投递的 happens-before）读取。
// 状态机：
//   kIdle        刚构造，尚未登记到 epoll；
//   kArmed       已登记，等待四路之一来唤醒；
//   kDone        已有胜者（就绪/超时/取消/出错），由它负责恢复；
//   kCancelEarly 登记前就被 stop_callback 取消，arm() 发现后不挂起、就地返回 Cancelled。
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
  // std::atomic::compare_exchange（首次出现）：「若当前值等于 expected 就改成 desired 并返回 true，否则把当前值写回 expected 并返回 false」，
  // 整个比较+交换是原子的，多线程同时 CAS 时只有一个能成功。
  std::atomic<std::uint8_t> state{kIdle};
  IoWaitResult result{};
};

// CancelOnStop：注册到 std::stop_callback 的可调用对象。stop_callback（首次出现）在构造时把回调挂到 stop_token 上，
// 一旦有人对对应 stop_source 调 request_stop()，回调就在调用 request_stop 的那个线程上同步执行；
// 若构造时已经 stop_requested，则在构造函数内立即执行；析构 stop_callback 会注销回调（若回调正在执行则等它结束）。
struct CancelOnStop {
  IoWaitOp* op;
  void operator()() const noexcept;
};

}  // namespace detail

// 单次 co_await 的等待体：生命周期在协程帧内，析构时保证已从 Reactor 注销（含协程被提前销毁的路径）。
// IoWaitAwaiter：由 IoReactor::waitReadable / sleepUntil 创建，作为 co_await 的临时对象存在于协程帧中。
// 所有权：持有 IoWaitOp（值成员）与 stop_callback；不拥有被等待的 fd（fd 归调用方，调用方必须在本对象析构后才 close）。
// 禁止拷贝和移动：Reactor 记录的是 op_ 的地址，对象一旦移动地址就变了。
class [[nodiscard]] IoWaitAwaiter {
 public:
  // 构造：只记录参数，不做任何系统调用。fds 超过 2 个时标记为非法，留到 await_ready 返回 Error。
  IoWaitAwaiter(IoReactor& reactor, ThreadPool& pool, std::span<const int> fds,
                std::optional<std::chrono::steady_clock::time_point> deadline, std::stop_token stopToken) noexcept;
  ~IoWaitAwaiter();

  IoWaitAwaiter(const IoWaitAwaiter&) = delete;
  IoWaitAwaiter& operator=(const IoWaitAwaiter&) = delete;
  IoWaitAwaiter(IoWaitAwaiter&&) = delete;
  IoWaitAwaiter& operator=(IoWaitAwaiter&&) = delete;

  // await_ready：参数非法或已取消/Reactor 已停机时返回 true（不挂起），直接带着 Error/Cancelled 结果继续。
  // await_suspend：挂 stop_callback 并登记到 epoll；返回 true 表示真正挂起，false 表示登记失败/早已取消而就地恢复。
  // await_resume：返回胜者写下的 IoWaitResult。
  bool await_ready() noexcept;
  bool await_suspend(std::coroutine_handle<> h) noexcept;
  IoWaitResult await_resume() const noexcept { return op_.result; }

 private:
  // op_：本次等待的登记记录；stopToken_：调用方的取消令牌；stopCb_：用 optional 延迟到 await_suspend 再构造回调。
  detail::IoWaitOp op_;
  std::stop_token stopToken_;
  std::optional<std::stop_callback<detail::CancelOnStop>> stopCb_;
};

// IoReactor：单线程 epoll 事件循环。
// 所有权：worker.cpp 在 run() 中创建一个实例（Reactor 模式时），生命周期覆盖全部任务；析构时 stop() 并 join 内部线程。
// 线程模型：内部一个 std::jthread 跑 loop()；其他线程通过 arm/cancelArmed/abandon 修改登记表，统一用 mu_ 保护，
// 修改后写 eventfd 把阻塞在 epoll_wait 里的 Reactor 线程叫醒。
// 受 mu_ 保护的成员：nextId_、loopExited_、ops_、deadlines_、pendingResumes_。stopping_ 是原子变量（锁外也可读）。
class IoReactor {
 public:
  using Clock = std::chrono::steady_clock;

  // 构造：创建 epoll 实例与 eventfd，并启动 Reactor 线程。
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
  // waitReadable：用法 auto r = co_await reactor.waitReadable(pool, fds, deadline, stopToken);
  // pool：恢复协程时投递到哪个线程池；fds：最多 2 个要等可读的 fd；deadline：nullopt 表示不设超时。
  [[nodiscard]] IoWaitAwaiter waitReadable(ThreadPool& pool, std::span<const int> fds,
                                           std::optional<Clock::time_point> deadline,
                                           std::stop_token stopToken = {}) noexcept {
    return IoWaitAwaiter{*this, pool, fds, deadline, std::move(stopToken)};
  }

  // sleepUntil：不等任何 fd，只等到 deadline（或被取消）。runProcessAsync 用它实现「SIGTERM 后宽限 2 秒」。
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

  // PendingResume：一条「待投递的恢复」：恢复哪个协程、投递到哪个线程池、对应哪个 op（用于 abandon 时撤回）。
  struct PendingResume {
    std::coroutine_handle<> handle;
    ThreadPool* pool;
    detail::IoWaitOp* op;
  };

  // 私有函数清单（实现与详细说明见 io_reactor.cpp）：
  // arm 登记；cancelArmed 取消路径；abandon 析构时注销；detachLocked 持锁注销 fd/deadline；
  // dispatch 把恢复投递到线程池；wake 写 eventfd 唤醒；computeTimeoutMs 计算 epoll_wait 超时；loop 事件循环主体。
  bool arm(detail::IoWaitOp& op) noexcept;
  void cancelArmed(detail::IoWaitOp& op) noexcept;
  void abandon(detail::IoWaitOp& op) noexcept;
  void detachLocked(detail::IoWaitOp& op) noexcept;
  void dispatch(const PendingResume& r) noexcept;
  void wake() noexcept;
  int computeTimeoutMs() const;
  void loop() noexcept;

  // epollFd_：epoll 实例；wakeFd_：用于跨线程唤醒的 eventfd；stopMu_：串行化并发 stop()；
  // ops_：id → 已登记的 op；deadlines_：按 (deadline, id) 有序的集合，begin() 即最近的超时；
  // pendingResumes_：取消路径交给 Reactor 线程代为投递的恢复；threadId_：Reactor 线程 id（测试用来断言「不在 Reactor 线程上恢复」）。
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
