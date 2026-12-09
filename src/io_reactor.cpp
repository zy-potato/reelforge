// 【文件导读】io_reactor.hpp 中 IoReactor / IoWaitAwaiter 的实现（整体设计、状态机与「只恢复一次」不变量见头文件导读）。
// 建议阅读顺序：IoWaitAwaiter（构造 → await_ready → await_suspend → 析构）→ IoReactor 构造 → arm → loop
// → CancelOnStop / cancelArmed → dispatch → abandon → stop。
// 本文件第一次出现的 Linux 设施：
// - epoll（Linux 的 I/O 多路复用）：epoll_create1 创建一个内核事件表并返回其 fd；epoll_ctl(ADD/DEL/MOD) 往表里登记/注销
//   「关心某 fd 的哪些事件」，每条登记可附带一个 64 位 data（这里存 token，回来时据此找到是谁）；
//   epoll_wait 阻塞直到有登记的事件发生或超时（毫秒，-1 = 无限等），返回就绪事件数组。
//   相比 poll，每次等待不必把全部 fd 重新传给内核，适合一个线程同时看管大量 fd。
// - LT/ET/ONESHOT：LT（水平触发，默认）只要条件成立每次 epoll_wait 都会报告；ET（边沿触发）只在状态变化时报一次；
//   EPOLLONESHOT 报告一次后自动停用该登记，需要 MOD 或 DEL+ADD 才会再报。
// - eventfd：内核维护的一个 64 位计数器文件。write 8 字节把计数加上去、使其可读；read 读出并清零。
//   把它登记进 epoll，其他线程只要 write 一下就能把阻塞在 epoll_wait 里的线程叫醒（比 self-pipe 更轻）。
// - EPOLL_CLOEXEC / EFD_CLOEXEC：fd 带 close-on-exec 标志，fork+exec ffmpeg 时不会被子进程继承。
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
// 运行线程：调用 request_stop() 的线程（worker 停机时是主线程；也可能在 await_suspend 里构造 stop_callback 时同步执行）。
// 循环 CAS：compare_exchange_weak 允许「伪失败」（值没变也返回 false），所以要放在循环里，失败时 s 会被更新为最新值再判断。
// 分支：Idle → 标记 CancelEarly 后返回；Armed → 抢到恢复权，交给 cancelArmed 注销并安排恢复；其余状态说明已有胜者，直接返回。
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

// 构造：运行在协程所在线程（co_await 表达式求值时）。只拷贝参数；fds 超过上限时把 nfds 设为 SIZE_MAX 作为「非法」标记。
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

// 析构：co_await 表达式结束（协程恢复后）或协程帧被 destroy 时执行。
// ① 先注销 stop_callback（必须在不持锁时做）；② 再让 Reactor 确认本 op 已不在任何登记表/待投递列表里。
IoWaitAwaiter::~IoWaitAwaiter() {
  // 先在不持任何锁的情况下析构 stop_callback：若回调正在别的线程执行，这里会阻塞等它跑完；
  // 回调内部要拿 Reactor 锁，所以持锁析构会死锁（不变量 5②）。
  stopCb_.reset();
  // 正常恢复时 op 早已注销，abandon 只是一次空查找；协程被提前 destroy 时这里负责 EPOLL_CTL_DEL 与摘除。
  if (op_.reactor != nullptr) op_.reactor->abandon(op_);
}

// await_ready：在挂起前做三种快速判断，命中则不挂起：
// ① 参数非法 → Error(EINVAL)；② 调用方已取消或 Reactor 正在停机 → Cancelled；③ 否则返回 false 进入 await_suspend。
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

// await_suspend：协程已挂起，参数 h 是它的句柄。
// ① 记录句柄；② 可取消时挂上 stop_callback；③ 调 arm 登记到 epoll。
// 返回值即 arm 的返回值：true = 保持挂起，等四路之一来恢复；false = 未能登记（已取消/停机/epoll_ctl 失败），立刻就地恢复。
// stop_possible()：该 token 关联的 stop_source 仍存在且可能被请求停止；默认构造的空 token 返回 false，就不必挂回调。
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

// epoll 登记的 data.u64 编码：低 2 位为 fd 在 op.fds 中的下标，高位为 op 的 id；0 专门留给唤醒用的 eventfd。
constexpr std::uint64_t kWakeToken = 0;
constexpr std::uint64_t kFdIndexBits = 2;  // token = id << 2 | fdIndex；id 从 1 起，永不与唤醒 token 冲突

// 关心的事件：EPOLLIN 可读；EPOLLRDHUP 对端关闭写端；EPOLLHUP 挂断（管道写端全部关闭时会报）；EPOLLERR 出错；
// EPOLLONESHOT 报告一次后自动停用。挂断/出错也算「就绪」，由协程恢复后自行读取确认（读到 EOF 或探测子进程）。
constexpr std::uint32_t kWaitEvents = EPOLLIN | EPOLLRDHUP | EPOLLHUP | EPOLLERR | EPOLLONESHOT;

}  // namespace

// 构造（运行在创建者线程，worker 的 run 内）：
// ① 创建 epoll 实例；② 创建非阻塞 eventfd；③ 把 eventfd 常驻登记进 epoll；④ 启动 Reactor 线程运行 loop()。
// 任一步失败抛 std::system_error，此时已创建的 fd 由 UniqueFd 析构自动关闭。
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

// stop：幂等，可从任意线程（除 Reactor 线程自身）调用，析构也会调用。
// ① 持锁置 stopping_，之后 arm 一律拒绝；② request_stop 让可能阻塞在 pool.post 的 Reactor 线程脱困；
// ③ 写 eventfd 叫醒 epoll_wait；④ join 等 loop 把剩余挂起者以 Cancelled 全部投递后退出。
// std::jthread（首次出现，见 thread_pool.hpp 的解释）：request_stop 请求其内部 stop_source 停止。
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

// wake：向 eventfd 写入 1，使 epoll_wait 立即返回。可在任意线程调用，不持锁。
// `(void)!` 是为了消除 write 的 warn_unused_result 告警。
void IoReactor::wake() noexcept {
  const std::uint64_t one = 1;
  // eventfd 计数器只会累加，满（2^64-2）前永远写得进；EAGAIN 也意味着已有未消费的唤醒，安全忽略
  (void)!::write(wakeFd_.get(), &one, sizeof(one));
}

// arm：把 op 登记进 epoll 与超时表。运行在协程所在线程（await_suspend 内）。
// 返回 true = 已登记，协程保持挂起；返回 false = 结果已写好，协程就地恢复。
// 主流程：
// ① 持 mu_；Reactor 已停机 → Cancelled 返回 false；
// ② CAS(Idle → Armed)；失败说明 stop_callback 已抢先打成 CancelEarly → Cancelled 返回 false；
// ③ 分配 id，逐个 fd 做 EPOLL_CTL_ADD；中途失败则回滚已 ADD 的 fd，置 Done + Error 返回 false（调用方降级为同步等待）；
// ④ 写入 ops_ 与 deadlines_；若新 deadline 成为最近的一个，解锁后 wake 让 Reactor 重算 epoll_wait 超时。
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
// detachLocked：把 op 从 epoll、ops_ 与 deadlines_ 中摘除，并把 id 置 0 表示「已注销」。所有胜者路径都调用它。
void IoReactor::detachLocked(detail::IoWaitOp& op) noexcept {
  for (std::size_t i = 0; i < op.nfds; ++i) ::epoll_ctl(epollFd_.get(), EPOLL_CTL_DEL, op.fds[i], nullptr);
  ops_.erase(op.id);
  if (op.hasDeadline) deadlines_.erase({op.deadline, op.id});
  op.id = 0;
}

// cancelArmed：stop_callback 赢得 Armed→Done 之后调用（运行在 request_stop 的线程）。
// ① 持锁；id==0 说明 arm 已自行回滚，恢复权在 arm 那边，直接返回；
// ② 写 Cancelled 结果并注销；
// ③ Reactor 线程仍在运行 → 放进 pendingResumes_ 并 wake，由 Reactor 线程统一投递（不在取消方线程上跑业务续体）；
//    Reactor 线程已退出 → 只能由本线程直接 dispatch。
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

// abandon：IoWaitAwaiter 析构时调用（运行在协程所在线程）。
// 正常恢复后 op.id 已为 0，仅清理 pendingResumes_ 中可能残留的同一 op；
// 若协程在挂起中被外部 destroy（id 仍非 0），则抢占状态并注销，防止之后的事件指向已释放的协程帧。
// std::erase_if（C++20）：删除容器中所有满足条件的元素。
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
// dispatch：把「恢复协程」投递到线程池。通常运行在 Reactor 线程，必须在不持 mu_ 时调用。
// ① 先 tryPost（不阻塞）；② 队列满且线程池未停机 → 阻塞 post，用 Reactor 线程的 stop_token 保证停机时能脱困；
// ③ 都失败（线程池已停机）→ 把结果改成 Cancelled 并在当前线程直接 resume，让协程执行清理后结束。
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

// computeTimeoutMs：返回下一次 epoll_wait 的超时毫秒数：无 deadline → -1（无限等）；最近 deadline 已过 → 0（立即返回）。
int IoReactor::computeTimeoutMs() const {
  std::lock_guard lock{mu_};
  if (deadlines_.empty()) return -1;
  const auto diff = deadlines_.begin()->first - Clock::now();
  if (diff <= Clock::duration::zero()) return 0;
  // 向上取整到毫秒：避免 deadline 前 0.x ms 被提前叫醒后反复空转
  const auto ms = std::chrono::ceil<std::chrono::milliseconds>(diff).count();
  return ms > INT_MAX ? INT_MAX : static_cast<int>(ms);
}

// loop：Reactor 线程主体。每轮：
// ① 按最近 deadline 计算超时并 epoll_wait 阻塞；
// ② 持锁处理三类事件，把胜出的 op 收集进 batch：
//    a. eventfd 唤醒：读空计数即可（唤醒本身就是目的，后续步骤会重新检查超时/待投递/停机）；
//    b. fd 就绪：按 token 找 op，CAS(Armed→Done) 成功则记 Ready 并注销；
//    c. 超时：从 deadlines_ 头部取出所有已到期项，CAS 成功则记 TimedOut 并注销；
//    再并入取消路径放进来的 pendingResumes_；
// ③ 停机（或 epoll_wait 出现非 EINTR 错误）：把仍登记的 op 全部以 Cancelled 收集，设 loopExited_ 后准备退出；
// ④ 解锁后逐个 dispatch；③ 成立则返回，线程结束。
// EINTR：系统调用被信号打断，属于正常情况，下一轮重试即可。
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
          // eventfd 是非阻塞的：读到计数后清零，再读返回 EAGAIN（-1）退出循环。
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
                                 // token 的低 2 位还原出 fd 下标，转成 readyMask 的对应位。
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

// 非 Linux 平台（如 macOS 本机编译单测）：只提供能编译的空实现，构造即抛错；配置层保证此时只走 blocking 模式。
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
