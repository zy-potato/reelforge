#include "io_reactor.hpp"

#include <cerrno>
#include <climits>
#include <stdexcept>
#include <system_error>

#ifdef __linux__
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <unistd.h>
#endif

namespace gs::vid {

namespace detail {

// stop_callback 可能在任意线程执行（包括构造时同步执行）。这里只做 CAS：
// - Idle → CancelEarly：尚未登记，交给 await_suspend 里的 arm() 发现后不挂起；
// - Armed → Done：赢得「唯一恢复权」，转交 Reactor 线程注销并投递（不在调用 request_stop 的线程上跑续体）。
void CancelOnStop::operator()() const noexcept {
  std::uint8_t s = op->state.load(std::memory_order_acquire);
  for (;;) {
    if (s == IoWaitOp::kIdle) {
      if (op->state.compare_exchange_weak(s, IoWaitOp::kCancelEarly, std::memory_order_acq_rel)) return;
      continue;
    }
    if (s == IoWaitOp::kArmed) {
      if (op->state.compare_exchange_weak(s, IoWaitOp::kDone, std::memory_order_acq_rel)) {
        op->reactor->cancelArmed(*op);
        return;
      }
      continue;
    }
    return;  // Done / CancelEarly：别的路径已经赢了
  }
}

}  // namespace detail

// ---------------------------------------------------------------- IoWaitAwaiter

IoWaitAwaiter::IoWaitAwaiter(IoReactor& reactor, ThreadPool& pool, std::span<const int> fds,
                             std::optional<std::chrono::steady_clock::time_point> deadline,
                             std::stop_token stopToken) noexcept
    : stopToken_{std::move(stopToken)} {
  op_.reactor = &reactor;
  op_.pool = &pool;
  if (fds.size() > detail::kMaxWaitFds) {
    op_.nfds = SIZE_MAX;  // 交给 await_ready 报 Error（EINVAL）
  } else {
    op_.nfds = fds.size();
    for (std::size_t i = 0; i < fds.size(); ++i) op_.fds[i] = fds[i];
  }
  if (deadline) {
    op_.hasDeadline = true;
    op_.deadline = *deadline;
  }
}

IoWaitAwaiter::~IoWaitAwaiter() {
  // 先在不持任何锁的情况下析构 stop_callback：若回调正在别的线程执行，这里会阻塞等它跑完；
  // 回调内部要拿 Reactor 锁，所以持锁析构会死锁（不变量 5②）。
  stopCb_.reset();
  // 正常恢复时 op 早已注销，abandon 只是一次空查找；协程被提前 destroy 时这里负责 EPOLL_CTL_DEL 与摘除。
  if (op_.reactor != nullptr) op_.reactor->abandon(op_);
}

bool IoWaitAwaiter::await_ready() noexcept {
  if (op_.nfds == SIZE_MAX) {
    op_.state.store(detail::IoWaitOp::kDone, std::memory_order_release);
    op_.result = IoWaitResult{.status = IoWaitStatus::Error, .readyMask = 0, .error = EINVAL};
    return true;
  }
  if (stopToken_.stop_requested() || op_.reactor->stopping()) {
    op_.state.store(detail::IoWaitOp::kDone, std::memory_order_release);
    op_.result = IoWaitResult{.status = IoWaitStatus::Cancelled};
    return true;
  }
  return false;
}

bool IoWaitAwaiter::await_suspend(std::coroutine_handle<> h) noexcept {
  op_.handle = h;
  // 先挂 stop_callback 再登记：构造时若已 stop_requested 会同步执行回调，把状态打成 CancelEarly，
  // 随后 arm() 的 CAS(Idle→Armed) 失败即返回 false 就地恢复，避免「登记后再被同步取消」时在本线程写已恢复的帧。
  if (stopToken_.stop_possible()) stopCb_.emplace(stopToken_, detail::CancelOnStop{&op_});
  // arm() 返回 true 之后，协程可能已在别的线程恢复并销毁本 awaiter，这里不得再触碰任何成员。
  return op_.reactor->arm(op_);
}

#ifdef __linux__

namespace {

constexpr std::uint64_t kWakeToken = 0;
constexpr std::uint64_t kFdIndexBits = 2;  // token = id << 2 | fdIndex；id 从 1 起，永不与唤醒 token 冲突

constexpr std::uint32_t kWaitEvents = EPOLLIN | EPOLLRDHUP | EPOLLHUP | EPOLLERR | EPOLLONESHOT;

}  // namespace

IoReactor::IoReactor() {
  epollFd_.reset(::epoll_create1(EPOLL_CLOEXEC));
  if (!epollFd_) throw std::system_error(errno, std::generic_category(), "epoll_create1");
  wakeFd_.reset(::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC));
  if (!wakeFd_) throw std::system_error(errno, std::generic_category(), "eventfd");
  // 唤醒 fd 用普通 LT（非 ONESHOT）常驻：任何线程写 eventfd 都能把 epoll_wait 叫醒重算 deadline / 处理取消
  epoll_event ev{};
  ev.events = EPOLLIN;
  ev.data.u64 = kWakeToken;
  if (::epoll_ctl(epollFd_.get(), EPOLL_CTL_ADD, wakeFd_.get(), &ev) != 0) {
    throw std::system_error(errno, std::generic_category(), "epoll_ctl(eventfd)");
  }
  thread_ = std::jthread([this] { loop(); });
  threadId_ = thread_.get_id();
}

IoReactor::~IoReactor() { stop(); }

void IoReactor::stop() noexcept {
  std::lock_guard stopLock{stopMu_};
  {
    std::lock_guard lock{mu_};
    stopping_.store(true, std::memory_order_release);
  }
  // request_stop 让「队列满而阻塞在 pool.post」的 Reactor 线程也能脱困，随后以 Cancelled 就地恢复
  thread_.request_stop();
  wake();
  if (thread_.joinable()) thread_.join();
}

std::size_t IoReactor::registeredCount() const {
  std::lock_guard lock{mu_};
  return ops_.size();
}

void IoReactor::wake() noexcept {
  const std::uint64_t one = 1;
  // eventfd 计数器只会累加，满（2^64-2）前永远写得进；EAGAIN 也意味着已有未消费的唤醒，安全忽略
  (void)!::write(wakeFd_.get(), &one, sizeof(one));
}

bool IoReactor::arm(detail::IoWaitOp& op) noexcept {
  bool wakeNeeded = false;
  {
    std::lock_guard lock{mu_};
    if (stopping_.load(std::memory_order_relaxed)) {
      op.state.store(detail::IoWaitOp::kDone, std::memory_order_release);
      op.result = IoWaitResult{.status = IoWaitStatus::Cancelled};
      return false;
    }
    std::uint8_t expected = detail::IoWaitOp::kIdle;
    if (!op.state.compare_exchange_strong(expected, detail::IoWaitOp::kArmed, std::memory_order_acq_rel)) {
      op.result = IoWaitResult{.status = IoWaitStatus::Cancelled};  // CancelEarly
      return false;
    }
    const std::uint64_t id = nextId_++;
    // 每次 co_await 只 ADD 一次、触发一次（ONESHOT）；胜者随后立刻 DEL。
    // 不用 ET：协程恢复后本来就会把非阻塞管道读到 EAGAIN，ONESHOT 已保证不重复唤醒，
    // 而 LT 在「注册前数据已到达」时也会立即报告就绪，不会像 ET 那样漏掉注册前的边沿。
    for (std::size_t i = 0; i < op.nfds; ++i) {
      epoll_event ev{};
      ev.events = kWaitEvents;
      ev.data.u64 = (id << kFdIndexBits) | i;
      if (::epoll_ctl(epollFd_.get(), EPOLL_CTL_ADD, op.fds[i], &ev) != 0) {
        const int err = errno;
        for (std::size_t j = 0; j < i; ++j) ::epoll_ctl(epollFd_.get(), EPOLL_CTL_DEL, op.fds[j], nullptr);
        // 已是 Armed：若 stop_callback 恰好抢到 Armed→Done，它会在锁后发现 id==0 而放弃，恢复权归本线程
        op.state.store(detail::IoWaitOp::kDone, std::memory_order_release);
        op.result = IoWaitResult{.status = IoWaitStatus::Error, .readyMask = 0, .error = err};
        return false;
      }
    }
    op.id = id;
    ops_.emplace(id, &op);
    if (op.hasDeadline) {
      const auto it = deadlines_.emplace(op.deadline, id).first;
      wakeNeeded = (it == deadlines_.begin());  // 新的最近 deadline：叫醒 Reactor 缩短 epoll_wait 超时
    }
  }
  if (wakeNeeded) wake();
  return true;
}

// 调用方必须持有 mu_。DEL 一律先于调用方 close(fd)：epoll 跟踪的是底层打开文件（file description）而非 fd 号，
// 不注销就 close 时，若该文件还被 dup/fork 出的其他 fd 引用，注册会残留并在之后唤醒已销毁的协程帧。
void IoReactor::detachLocked(detail::IoWaitOp& op) noexcept {
  for (std::size_t i = 0; i < op.nfds; ++i) ::epoll_ctl(epollFd_.get(), EPOLL_CTL_DEL, op.fds[i], nullptr);
  ops_.erase(op.id);
  if (op.hasDeadline) deadlines_.erase({op.deadline, op.id});
  op.id = 0;
}

void IoReactor::cancelArmed(detail::IoWaitOp& op) noexcept {
  PendingResume r{};
  bool inlineDispatch = false;
  {
    std::lock_guard lock{mu_};
    if (op.id == 0) return;  // arm() 注册失败已回滚，恢复权在 await_suspend 本线程
    op.result = IoWaitResult{.status = IoWaitStatus::Cancelled};
    detachLocked(op);
    r = PendingResume{op.handle, op.pool, &op};
    if (loopExited_) {
      inlineDispatch = true;  // Reactor 线程已退出，不能再转交，由本线程直接投递
    } else {
      pendingResumes_.push_back(r);
    }
  }
  if (inlineDispatch) {
    dispatch(r);
  } else {
    wake();
  }
}

void IoReactor::abandon(detail::IoWaitOp& op) noexcept {
  std::lock_guard lock{mu_};
  if (op.id != 0) {
    // 协程挂起中被直接 destroy：抢占状态，注销 fd 与 deadline，之后对这些 fd 的写入不会再找到本帧
    op.state.store(detail::IoWaitOp::kDone, std::memory_order_release);
    detachLocked(op);
  }
  std::erase_if(pendingResumes_, [&op](const PendingResume& r) { return r.op == &op; });
}

// 恢复线程选择：Reactor 线程只负责「判定 + 投递」。若在这里直接 resume，几分钟的业务续体（S3 上传、MP4 审计）
// 会霸占唯一的事件循环线程，其他协程的就绪/超时全部被饿死。
void IoReactor::dispatch(const PendingResume& r) noexcept {
  bool posted = false;
  try {
    const auto h = r.handle;
    posted = r.pool->tryPost([h] { h.resume(); });
    if (!posted && !r.pool->isStopping()) {
      // 队列暂满（在途任务 ≤ GS_VID_WORKERS，正常不会发生）：阻塞背压等待空位，停机时放弃
      posted = r.pool->post([h] { h.resume(); }, thread_.get_stop_token());
    }
  } catch (...) {
    posted = false;
  }
  if (!posted) {
    // 线程池已停机：以 Cancelled 就地恢复，协程只会执行清理路径（整组 SIGKILL + waitpid + 回滚），
    // 保证协程帧被销毁而不是永远挂起泄漏。
    r.op->result = IoWaitResult{.status = IoWaitStatus::Cancelled};
    r.handle.resume();
  }
}

int IoReactor::computeTimeoutMs() const {
  std::lock_guard lock{mu_};
  if (deadlines_.empty()) return -1;
  const auto diff = deadlines_.begin()->first - Clock::now();
  if (diff <= Clock::duration::zero()) return 0;
  // 向上取整到毫秒：避免 deadline 前 0.x ms 被提前叫醒后反复空转
  const auto ms = std::chrono::ceil<std::chrono::milliseconds>(diff).count();
  return ms > INT_MAX ? INT_MAX : static_cast<int>(ms);
}

void IoReactor::loop() noexcept {
  std::array<epoll_event, 64> events{};
  std::vector<PendingResume> batch;
  batch.reserve(64);
  for (;;) {
    const int timeoutMs = computeTimeoutMs();
    const int n = ::epoll_wait(epollFd_.get(), events.data(), static_cast<int>(events.size()), timeoutMs);
    const int waitErr = n < 0 ? errno : 0;

    bool exiting = false;
    batch.clear();
    {
      std::lock_guard lock{mu_};
      for (int i = 0; i < n; ++i) {
        const std::uint64_t token = events[static_cast<std::size_t>(i)].data.u64;
        if (token == kWakeToken) {
          std::uint64_t cnt = 0;
          while (::read(wakeFd_.get(), &cnt, sizeof(cnt)) > 0) {
          }
          continue;
        }
        // 同一批次里可能包含已被前面事件/超时/取消拿走的 op：按 id 查表，查不到即是过期事件，直接丢弃
        const auto it = ops_.find(token >> kFdIndexBits);
        if (it == ops_.end()) continue;
        detail::IoWaitOp& op = *it->second;
        std::uint8_t expected = detail::IoWaitOp::kArmed;
        if (!op.state.compare_exchange_strong(expected, detail::IoWaitOp::kDone, std::memory_order_acq_rel)) {
          continue;  // stop_callback 已赢，由它注销并转交
        }
        op.result = IoWaitResult{.status = IoWaitStatus::Ready,
                                 .readyMask = 1U << (token & ((1U << kFdIndexBits) - 1)),
                                 .error = 0};
        detachLocked(op);
        batch.push_back(PendingResume{op.handle, op.pool, &op});
      }

      const auto now = Clock::now();
      while (!deadlines_.empty() && deadlines_.begin()->first <= now) {
        const std::uint64_t id = deadlines_.begin()->second;
        deadlines_.erase(deadlines_.begin());  // 无论 CAS 成败都先摘除，防止过期项卡住循环
        const auto it = ops_.find(id);
        if (it == ops_.end()) continue;
        detail::IoWaitOp& op = *it->second;
        std::uint8_t expected = detail::IoWaitOp::kArmed;
        if (!op.state.compare_exchange_strong(expected, detail::IoWaitOp::kDone, std::memory_order_acq_rel)) {
          continue;
        }
        op.result = IoWaitResult{.status = IoWaitStatus::TimedOut};
        detachLocked(op);
        batch.push_back(PendingResume{op.handle, op.pool, &op});
      }

      for (const auto& r : pendingResumes_) batch.push_back(r);
      pendingResumes_.clear();

      if (stopping_.load(std::memory_order_acquire) || (n < 0 && waitErr != EINTR)) {
        // 停机（或 epoll 自身不可用）：以 Cancelled 唤醒全部挂起者；之后 arm() 一律拒绝
        stopping_.store(true, std::memory_order_release);
        std::vector<detail::IoWaitOp*> remaining;
        remaining.reserve(ops_.size());
        for (const auto& [id, opPtr] : ops_) remaining.push_back(opPtr);
        for (detail::IoWaitOp* opPtr : remaining) {
          std::uint8_t expected = detail::IoWaitOp::kArmed;
          if (!opPtr->state.compare_exchange_strong(expected, detail::IoWaitOp::kDone,
                                                    std::memory_order_acq_rel)) {
            continue;  // stop_callback 已赢：它拿锁后看到 loopExited_ 会自行投递
          }
          opPtr->result = IoWaitResult{.status = IoWaitStatus::Cancelled};
          detachLocked(*opPtr);
          batch.push_back(PendingResume{opPtr->handle, opPtr->pool, opPtr});
        }
        loopExited_ = true;
        exiting = true;
      }
    }

    // 锁外投递：dispatch 可能就地恢复协程，而协程析构 awaiter 时要重新拿 mu_
    for (const auto& r : batch) dispatch(r);
    if (exiting) return;
  }
}

#else  // !__linux__

IoReactor::IoReactor() {
  throw std::system_error(ENOSYS, std::generic_category(), "IoReactor requires Linux epoll");
}
IoReactor::~IoReactor() = default;
void IoReactor::stop() noexcept { stopping_.store(true, std::memory_order_release); }
std::size_t IoReactor::registeredCount() const { return 0; }
void IoReactor::wake() noexcept {}
bool IoReactor::arm(detail::IoWaitOp& op) noexcept {
  op.state.store(detail::IoWaitOp::kDone, std::memory_order_release);
  op.result = IoWaitResult{.status = IoWaitStatus::Error, .readyMask = 0, .error = ENOSYS};
  return false;
}
void IoReactor::cancelArmed(detail::IoWaitOp&) noexcept {}
void IoReactor::abandon(detail::IoWaitOp&) noexcept {}
void IoReactor::detachLocked(detail::IoWaitOp&) noexcept {}
void IoReactor::dispatch(const PendingResume&) noexcept {}
int IoReactor::computeTimeoutMs() const { return -1; }
void IoReactor::loop() noexcept {}

#endif

}  // namespace gs::vid
