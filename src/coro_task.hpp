// 轻量零依赖 C++20 无栈协程流水线（LEARNING §2）：
// 1. Task<T> / Task<void>：惰性启动（initial_suspend=suspend_always）、RAII 独占 coroutine_handle（禁拷贝仅可移动）、
//    std::exception_ptr 异常传播，以及 final_suspend 对称转移（Symmetric Transfer）彻底杜绝链式恢复栈溢出；
// 2. scheduleOn(ThreadPool&, stop_token)：将协程后续步骤切到线程池执行；线程池拒绝时立即就地恢复并抛错，绝不泄漏协程帧；
// 3. whenAll(Task<A>, Task<B>)：无锁原子倒计数栅栏（remaining = 3，覆盖 2 子任务 + 启动者自身），
//    零锁无竞态同时驱动两个子协程并发执行（例如并发上传成品 MP4 与封面），任一侧异常时仍等待另一侧安全退出再重抛，零泄漏；
// 4. spawnTask(...)：真正非阻塞的顶层异步协程启动器，不在线程池工作线程上阻塞 syncWait，
//    即使 GS_VID_WORKERS=1 也不会在 co_await whenAll(...) 时发生线程池自死锁。
//
// 【文件导读】
// 解决什么问题：worker 的单个视频任务是「下载 → 探测 → 转码 → 审计 → 并发上传两件成品 → 回写结果」的长流水线，
// 其中大部分时间在等子进程/网络。若每个任务独占一个线程从头阻塞到尾，2 个线程就只能同时跑 2 个任务。
// 用 C++20 协程把流水线写成「看起来是顺序代码」，但每个 co_await 点都可以挂起、把线程让给别的任务。
// 整体位置：上游 worker.cpp 的 handleJobCoro 返回 Task<bool>，由 spawnTask 启动；process.cpp 的 runProcessAsync
// 返回 Task<ProcessResult>；下游依赖 thread_pool.hpp 的 ThreadPool::post 把「恢复协程」投递到工作线程。
// 主要类型/函数：
// - Task<T> / Task<void>：协程返回类型（惰性启动、独占句柄、异常经 exception_ptr 传播）
// - detail::PromiseBase / FinalTransferAwaiter：公共 promise 行为与 final_suspend 对称转移
// - ScheduleOnAwaiter / scheduleOn：co_await 之后「换到线程池线程继续跑」
// - detail::WhenAllLatch / WhenAllBranch / makeBranch，whenAll：并发跑两个子任务并汇合
// - detail::SyncWaitTask / makeSyncWait，syncWait：在普通函数里阻塞等一个 Task 跑完（测试与工具用）
// - detail::SpawnedTask / makeSpawned，spawnTask：顶层「发射后不管」，完成时自毁并回调
// 建议阅读顺序：先看下面「协程基础速览」→ Task<T> → FinalTransferAwaiter → scheduleOn → whenAll → syncWait/spawnTask。
//
// 【协程基础速览（本项目第一次出现，其他文件写「见 coro_task.hpp」）】
// - 函数体里出现 co_await / co_return / co_yield 的函数就是协程。编译器把它的局部变量放进堆上的「协程帧」，
//   所以协程可以在中途挂起（返回调用方），之后从挂起点恢复继续执行，局部变量仍在。
// - std::coroutine_handle<P>：指向协程帧的「遥控器」（一个裸指针大小）。resume() 从挂起点继续执行，
//   destroy() 释放协程帧（析构其中局部变量），done() 判断是否停在 final_suspend。句柄本身不管理生命周期，
//   所以本文件用 Task 等 RAII 包装确保每个帧恰好 destroy 一次。
// - promise_type：协程返回类型里必须嵌套的类型，编译器把它放在协程帧里，用来定制协程行为：
//   get_return_object() 生成返回给调用方的对象（这里是 Task）；initial_suspend() 决定一进函数是否先挂起；
//   return_value/return_void 接收 co_return 的值；unhandled_exception() 接收协程体里逃逸的异常；
//   final_suspend() 决定协程体跑完后做什么（这里用于唤醒等待者）。
// - co_await expr 的执行步骤（expr 得到一个 Awaiter）：
//   ① 调 await_ready()：返回 true 表示「结果已就绪，不必挂起」，直接跳到 ③；
//   ② 返回 false 则协程先挂起，再调 await_suspend(当前协程句柄)：
//      返回 void → 保持挂起，控制权回到 resume 本协程的那个调用者；
//      返回 bool → true 保持挂起，false 立刻恢复本协程；
//      返回 coroutine_handle → 「对称转移」：立刻恢复返回的那个协程（尾调用，不增长栈）；
//   ③ 协程恢复后调 await_resume()，它的返回值就是整个 co_await 表达式的值，也可以在这里抛异常。
// - 「惰性启动」：initial_suspend 返回 suspend_always，创建协程时不执行函数体，等到有人 co_await 或 resume 才开始。
//   好处是父协程先登记好 continuation（结束后该唤醒谁）再启动子协程，不会出现「子协程已跑完但没人接」的竞态。
// - 注意：协程的引用参数只保存引用本身，若实参是临时对象，第一次挂起后就悬空（见 process.hpp 中 argv 按值传入的说明）。
#pragma once

#include <atomic>
#include <coroutine>
#include <exception>
#include <optional>
#include <semaphore>
#include <stdexcept>
#include <stop_token>
#include <type_traits>
#include <utility>

#include "thread_pool.hpp"

namespace gs::vid {

template <class T = void>
// 前向声明：Task 默认模板参数为 void；[[nodiscard]] 让「创建了 Task 却没 co_await」的写法在编译期告警
// （惰性协程不 await 就永远不会执行，通常是 bug）。
class [[nodiscard]] Task;

namespace detail {

// FinalTransferAwaiter：Task 协程体执行完（co_return 或异常被 unhandled_exception 吞下）后，在 final_suspend 处使用。
// 职责：把控制权交还给「co_await 我的那个父协程」（promise.continuation）。
// await_ready 恒为 false：必须真正挂起，协程帧才能保持存活，让父协程在 await_resume 中取走结果；
// 帧的释放由持有句柄的 Task/Awaiter 析构负责，而不是协程自己。
struct FinalTransferAwaiter {
  bool await_ready() const noexcept { return false; }

  template <class Promise>
  // 参数 h：刚执行完的子协程；返回值：接下来要恢复的协程。
  // 没有父协程（例如被 resume() 直接驱动）时返回 noop_coroutine()：一个「什么也不做的协程」，
  // 效果等同于把控制权交还给 resume() 的调用者。
  std::coroutine_handle<> await_suspend(std::coroutine_handle<Promise> h) const noexcept {
    // 对称转移（Symmetric Transfer）：直接将控制权尾部跳转至父协程 continuation，
    // 不增长调用栈帧，支持数万层链式 co_await 零栈溢出。
    return h.promise().continuation ? h.promise().continuation : std::noop_coroutine();
  }

  void await_resume() const noexcept {}
};

// PromiseBase：Task<T> 与 Task<void> 共用的 promise 部分。
// continuation：父协程句柄，由 Task::Awaiter::await_suspend 写入，FinalTransferAwaiter 读取。
// exception：协程体中未捕获的异常先存在这里，等父协程 await_resume 时再 rethrow，实现「异常沿 co_await 链向上传播」。
// 线程安全：写 continuation 发生在子协程启动前，读发生在子协程结束时，二者被 resume 的 happens-before 关系串起，无需加锁。
struct PromiseBase {
  std::coroutine_handle<> continuation{};
  std::exception_ptr exception{};

  // 惰性启动：创建即挂起，函数体等到被 co_await（或 resume）才开始执行。
  std::suspend_always initial_suspend() const noexcept { return {}; }
  FinalTransferAwaiter final_suspend() const noexcept { return {}; }
  // std::current_exception() 在 catch 上下文中取得当前异常的 exception_ptr（可跨线程保存、之后 rethrow_exception 重抛）。
  void unhandled_exception() noexcept { exception = std::current_exception(); }
};

}  // namespace detail

template <class T>
// Task<T>：返回值为 T 的协程类型。
// 所有权：Task 独占协程帧句柄（类似 unique_ptr），禁拷贝只可移动；Task 析构时若仍持有句柄就 destroy 协程帧。
// 生命周期：调用协程函数 → get_return_object 创建 Task（此时协程挂起在 initial_suspend）→
// co_await std::move(task) 时句柄转交给临时 Awaiter → 子协程跑完后父协程在 await_resume 取结果 →
// co_await 表达式结束时 Awaiter 析构 destroy 子协程帧。
// 线程安全：单个 Task 不支持多线程同时操作；跨线程的只是「谁来 resume」，由 scheduleOn / IoReactor 保证串行。
class [[nodiscard]] Task {
 public:
  // value 用 std::optional<T> 存放 co_return 的值：T 可能没有默认构造函数，optional 允许「先空着、之后再 emplace」。
  struct promise_type : detail::PromiseBase {
    std::optional<T> value;

    // from_promise(*this)：由 promise 对象地址反推出所在协程帧的句柄。
    Task get_return_object() noexcept {
      return Task{std::coroutine_handle<promise_type>::from_promise(*this)};
    }

    template <class U>
      // co_return expr; 会调用 return_value(expr)。用模板 + requires 约束，既支持移动也支持可隐式转换为 T 的值。
      requires std::convertible_to<U&&, T>
    void return_value(U&& v) {
      value.emplace(std::forward<U>(v));
    }

    // 父协程在 await_resume 中调用：有异常就重抛，否则把值移出。只能调用一次（值被 move 走）。
    T takeResult() {
      if (exception) std::rethrow_exception(exception);
      return std::move(*value);
    }
  };

  using Handle = std::coroutine_handle<promise_type>;

  // 默认构造得到空 Task（无协程帧），co_await 空 Task 会在 await_resume 抛 logic_error。
  Task() noexcept = default;
  explicit Task(Handle h) noexcept : handle_{h} {}
  // 析构：仍持有句柄说明该任务从未被 co_await（或已被移交），此时直接 destroy 释放协程帧，避免内存泄漏。
  ~Task() {
    if (handle_) handle_.destroy();
  }

  Task(const Task&) = delete;
  Task& operator=(const Task&) = delete;

  // 移动构造：std::exchange 把对方句柄取走并置空，保证同一帧只有一个所有者。
  Task(Task&& other) noexcept : handle_{std::exchange(other.handle_, {})} {}
  // 移动赋值：先释放自己原有的帧，再接管对方的帧。
  Task& operator=(Task&& other) noexcept {
    if (this != &other) {
      if (handle_) handle_.destroy();
      handle_ = std::exchange(other.handle_, {});
    }
    return *this;
  }

  [[nodiscard]] bool valid() const noexcept { return static_cast<bool>(handle_); }

  // 仅允许对右值（co_await std::move(task) 或临时对象）执行 co_await，移交句柄所有权至 Awaiter，
  // 杜绝重复 co_await 同一 Task；若对默认构造/已移走的空句柄 co_await，抛出 std::logic_error 而非 UB。
  // operator co_await 的「&&」限定：只有右值 Task 才能 co_await，强制写成 co_await std::move(task) 或直接 co_await f()。
  auto operator co_await() && noexcept {
    // Awaiter：co_await 期间临时持有子协程句柄；它是父协程帧里的临时对象，co_await 表达式结束时析构并 destroy 子帧。
    struct Awaiter {
      Handle h{};

      explicit Awaiter(Handle handle) noexcept : h{handle} {}
      ~Awaiter() {
        if (h) h.destroy();
      }
      Awaiter(const Awaiter&) = delete;
      Awaiter& operator=(const Awaiter&) = delete;
      Awaiter(Awaiter&& other) noexcept : h{std::exchange(other.h, {})} {}
      Awaiter& operator=(Awaiter&&) = delete;

      // 空句柄 → 不挂起，直接进入 await_resume 抛 logic_error；已 done（理论上惰性协程不会出现）→ 直接取结果。
      bool await_ready() const noexcept { return !h || h.done(); }

      // 参数 caller：父协程（正在执行 co_await 的那个）。
      // ① 把父协程登记为子协程的 continuation（子协程结束时 FinalTransferAwaiter 会跳回来）；
      // ② 返回子协程句柄 h：对称转移，立刻开始执行子协程体（惰性启动在此真正启动）。
      std::coroutine_handle<> await_suspend(std::coroutine_handle<> caller) noexcept {
        h.promise().continuation = caller;
        return h;  // 对称转移直接进入子协程，避免额外栈帧
      }

      // 父协程被恢复后执行：返回子协程 co_return 的值，或重抛子协程中的异常。
      T await_resume() {
        if (!h) throw std::logic_error("cannot co_await empty Task");
        return h.promise().takeResult();
      }
    };
    // 句柄所有权从 Task 转交给 Awaiter，Task 自身变空（之后析构不会重复 destroy）。
    return Awaiter{std::exchange(handle_, {})};
  }

 private:
  Handle handle_{};
};

template <>
// Task<void>：Task<T> 针对无返回值的全特化。结构与上面完全一致，区别只有：
// promise 用 return_void() 代替 return_value()，takeResult() 只负责重抛异常，Awaiter::await_resume 返回 void。
class [[nodiscard]] Task<void> {
 public:
  struct promise_type : detail::PromiseBase {
    Task<void> get_return_object() noexcept {
      return Task<void>{std::coroutine_handle<promise_type>::from_promise(*this)};
    }

    void return_void() const noexcept {}

    void takeResult() {
      if (exception) std::rethrow_exception(exception);
    }
  };

  using Handle = std::coroutine_handle<promise_type>;

  Task() noexcept = default;
  explicit Task(Handle h) noexcept : handle_{h} {}
  ~Task() {
    if (handle_) handle_.destroy();
  }

  Task(const Task&) = delete;
  Task& operator=(const Task&) = delete;

  Task(Task&& other) noexcept : handle_{std::exchange(other.handle_, {})} {}
  Task& operator=(Task&& other) noexcept {
    if (this != &other) {
      if (handle_) handle_.destroy();
      handle_ = std::exchange(other.handle_, {});
    }
    return *this;
  }

  [[nodiscard]] bool valid() const noexcept { return static_cast<bool>(handle_); }

  auto operator co_await() && noexcept {
    struct Awaiter {
      Handle h{};

      explicit Awaiter(Handle handle) noexcept : h{handle} {}
      ~Awaiter() {
        if (h) h.destroy();
      }
      Awaiter(const Awaiter&) = delete;
      Awaiter& operator=(const Awaiter&) = delete;
      Awaiter(Awaiter&& other) noexcept : h{std::exchange(other.h, {})} {}
      Awaiter& operator=(Awaiter&&) = delete;

      bool await_ready() const noexcept { return !h || h.done(); }

      std::coroutine_handle<> await_suspend(std::coroutine_handle<> caller) noexcept {
        h.promise().continuation = caller;
        return h;
      }

      void await_resume() {
        if (!h) throw std::logic_error("cannot co_await empty Task");
        h.promise().takeResult();
      }
    };
    return Awaiter{std::exchange(handle_, {})};
  }

 private:
  Handle handle_{};
};

// ---------------------------------------------------------------- scheduleOn(ThreadPool&)

// ScheduleOnAwaiter：用法 co_await scheduleOn(pool, stopToken);
// 效果：当前协程挂起，把「恢复我」这个小任务投递进线程池；某个工作线程取到后 h.resume()，
// 协程从 co_await 的下一行开始改在那个工作线程上运行。用于把重活从主线程/IoReactor 线程挪到线程池。
// 成员：pool 不拥有线程池（只是指针，线程池生命周期必须长于所有协程）；stopToken 传给 post 用于在队列满等待时可取消；
// rejected 记录投递是否被拒，供 await_resume 判断。
struct ScheduleOnAwaiter {
  ThreadPool* pool;
  std::stop_token stopToken;
  bool rejected = false;

  // 永远需要挂起（换线程本身就是目的）。
  bool await_ready() const noexcept { return false; }

  // 返回 bool 版本的 await_suspend：true = 保持挂起；false = 立刻在当前线程恢复本协程。
  // 注意 post 成功后，工作线程可能在 post 返回之前就已经 resume 了 h；此后本函数不得再访问协程帧内对象
  // （这里 return true 只读局部常量，安全；rejected 只在失败路径写，此时协程尚未被别人恢复）。
  bool await_suspend(std::coroutine_handle<> h) {
    // 投递成功后返回 true（保持挂起，由工作线程恢复 h）；
    // 投递被拒绝（停机/取消）时返回 false 就地恢复并在 await_resume 抛错，杜绝协程帧悬空泄漏。
    const bool accepted = pool->post([h]() mutable { h.resume(); }, stopToken);
    if (!accepted) {
      rejected = true;
      return false;
    }
    return true;
  }

  // 恢复后检查：被拒绝则抛 runtime_error，由协程的 try/catch 或 unhandled_exception 接住，协程帧按正常路径销毁。
  void await_resume() const {
    if (rejected) {
      throw std::runtime_error("scheduleOn rejected: thread pool stopped or cancelled");
    }
  }
};

// scheduleOn：构造 ScheduleOnAwaiter 的工厂函数（指定成员初始化写法 .pool = ... 是 C++20 designated initializer）。
[[nodiscard]] inline ScheduleOnAwaiter scheduleOn(ThreadPool& pool, std::stop_token stopToken = {}) noexcept {
  return ScheduleOnAwaiter{.pool = &pool, .stopToken = std::move(stopToken), .rejected = false};
}

// ---------------------------------------------------------------- whenAll(Task<A>, Task<B>)

namespace detail {

// WhenAllLatch：whenAll 的「倒计数栅栏」，放在 whenAll 协程帧里，生命周期覆盖两个子分支的整个执行期。
// remaining 初值 3 = 分支 A 结束 + 分支 B 结束 + 启动者（Launcher）把两个分支都启动完毕。
// 谁把计数从 1 减到 0，谁就负责恢复 continuation（等待 whenAll 的父协程）；三方中恰好一方会做这件事。
// 线程安全：A、B 可能在不同线程上同时结束，计数用原子变量；continuation 在启动分支之前写好，
// 其可见性由 fetch_sub 的 acq_rel 语义保证。
struct WhenAllLatch {
  // 初值 = 3（子任务 A + 子任务 B + 启动者自身），避免子任务同步完成时过早恢复父协程
  std::atomic<int> remaining{3};
  std::coroutine_handle<> continuation{};

  // 到达栅栏：计数减一。返回值是「接下来要恢复的协程」：最后到达者拿到 continuation，其他人拿到 noop（什么也不做）。
  // std::atomic::fetch_sub 原子地减并返回「减之前的值」，因此返回 1 表示自己是最后一个。
  // memory_order_acq_rel（首次出现）：release 部分保证「我在到达之前写下的结果（分支的 value/exception）」
  // 对后到达者可见；acquire 部分保证「最后到达者能看到前面所有到达者写下的结果」。
  // 这样父协程被恢复后读取两个分支的 value/exception 不会读到半成品。
  std::coroutine_handle<> arriveAndGetNext() noexcept {
    if (remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
      return continuation ? continuation : std::noop_coroutine();
    }
    return std::noop_coroutine();
  }
};

template <class T>
// WhenAllBranch<T>：包裹一个子 Task 的「分支协程」。它 co_await 子 Task，结束时（final_suspend）向 latch 报到。
// 所有权：whenAll 协程帧里的局部变量 branchA/branchB 拥有分支协程帧，whenAll 结束时析构并 destroy。
// promise 中 value/exception 存放子任务结果，供 whenAll 在汇合后读取。
struct WhenAllBranch {
  struct promise_type {
    WhenAllLatch* latch = nullptr;
    std::optional<T> value;
    std::exception_ptr exception;

    WhenAllBranch get_return_object() noexcept {
      return WhenAllBranch{std::coroutine_handle<promise_type>::from_promise(*this)};
    }
    std::suspend_always initial_suspend() const noexcept { return {}; }
    void unhandled_exception() noexcept { exception = std::current_exception(); }
    void return_value(T v) { value.emplace(std::move(v)); }

    // 分支结束：挂起自身（帧保留以便 whenAll 读取结果），并把控制权交给 latch 决定的下一个协程。
    auto final_suspend() const noexcept {
      struct NotifyAwaiter {
        bool await_ready() const noexcept { return false; }
        std::coroutine_handle<> await_suspend(std::coroutine_handle<promise_type> h) const noexcept {
          return h.promise().latch->arriveAndGetNext();
        }
        void await_resume() const noexcept {}
      };
      return NotifyAwaiter{};
    }
  };

  using Handle = std::coroutine_handle<promise_type>;
  Handle h{};

  explicit WhenAllBranch(Handle handle) noexcept : h{handle} {}
  ~WhenAllBranch() {
    if (h) h.destroy();
  }
  WhenAllBranch(const WhenAllBranch&) = delete;
  WhenAllBranch& operator=(const WhenAllBranch&) = delete;
  WhenAllBranch(WhenAllBranch&& other) noexcept : h{std::exchange(other.h, {})} {}

  // start：登记 latch 后启动分支（惰性协程第一次 resume）。分支跑到第一个真正挂起点（例如 scheduleOn）就返回这里。
  void start(WhenAllLatch& latch) noexcept {
    h.promise().latch = &latch;
    h.resume();
  }
};

template <>
// WhenAllBranch<void>：无返回值版本，逻辑同上。
struct WhenAllBranch<void> {
  struct promise_type {
    WhenAllLatch* latch = nullptr;
    std::exception_ptr exception;

    WhenAllBranch get_return_object() noexcept {
      return WhenAllBranch{std::coroutine_handle<promise_type>::from_promise(*this)};
    }
    std::suspend_always initial_suspend() const noexcept { return {}; }
    void unhandled_exception() noexcept { exception = std::current_exception(); }
    void return_void() const noexcept {}

    auto final_suspend() const noexcept {
      struct NotifyAwaiter {
        bool await_ready() const noexcept { return false; }
        std::coroutine_handle<> await_suspend(std::coroutine_handle<promise_type> h) const noexcept {
          return h.promise().latch->arriveAndGetNext();
        }
        void await_resume() const noexcept {}
      };
      return NotifyAwaiter{};
    }
  };

  using Handle = std::coroutine_handle<promise_type>;
  Handle h{};

  explicit WhenAllBranch(Handle handle) noexcept : h{handle} {}
  ~WhenAllBranch() {
    if (h) h.destroy();
  }
  WhenAllBranch(const WhenAllBranch&) = delete;
  WhenAllBranch& operator=(const WhenAllBranch&) = delete;
  WhenAllBranch(WhenAllBranch&& other) noexcept : h{std::exchange(other.h, {})} {}

  void start(WhenAllLatch& latch) noexcept {
    h.promise().latch = &latch;
    h.resume();
  }
};

template <class T>
// makeBranch：把 Task<T> 包装成分支协程。Task 按值传入（被移动进分支协程帧），避免引用悬空。
// if constexpr 在编译期按 T 是否为 void 选择两种写法之一。
WhenAllBranch<T> makeBranch(Task<T> task) {
  if constexpr (std::is_void_v<T>) {
    co_await std::move(task);
  } else {
    co_return co_await std::move(task);
  }
}

}  // namespace detail

// whenAll(Task<A>, Task<B>)：并发执行两个子任务，两者都结束后返回 pair<A, B>。
// 执行流程：
// ① 把两个子任务包装成分支协程（此时都未启动）；
// ② co_await Launcher：在 Launcher::await_suspend 中登记 continuation，依次启动 A、B，然后自己到达栅栏；
// ③ 若 A、B 都已同步完成，启动者是最后到达者，直接恢复本协程；否则本协程挂起，由最后结束的分支恢复它
//    （所以 whenAll 之后的代码可能运行在完成较晚那一侧的线程上）；
// ④ 两侧都结束后按 A、B 顺序检查异常并重抛（只抛第一个；另一侧的结果/异常随分支帧一起释放）。
// 前提：两个子任务若要真正并行，内部必须 co_await scheduleOn(pool) 切到线程池，否则只是串行执行。
// 双任务并发汇合 Awaitable：两个子任务若内部调用 scheduleOn(pool) 将真正在线程池上并行执行；
// 无论任一侧成功或抛异常，均等待两侧全部落幕后再销毁子协程帧并传播异常，严防悬空引用与内存泄漏。
template <class A, class B>
  requires(!std::is_void_v<A> && !std::is_void_v<B>)
[[nodiscard]] Task<std::pair<A, B>> whenAll(Task<A> taskA, Task<B> taskB) {
  detail::WhenAllLatch latch;
  auto branchA = detail::makeBranch(std::move(taskA));
  auto branchB = detail::makeBranch(std::move(taskB));

  // Launcher：一次性 awaiter，持有 latch 与两个分支的引用（它们都在 whenAll 协程帧里，挂起期间一直有效）。
  struct Launcher {
    detail::WhenAllLatch& latch;
    detail::WhenAllBranch<A>& a;
    detail::WhenAllBranch<B>& b;

    bool await_ready() const noexcept { return false; }
    std::coroutine_handle<> await_suspend(std::coroutine_handle<> caller) noexcept {
      latch.continuation = caller;
      a.start(latch);
      b.start(latch);
      // 若 A 与 B 均已同步完成，arriveAndGetNext() 将返回 caller 立即恢复，否则返回 noop_coroutine 挂起等待
      return latch.arriveAndGetNext();
    }
    void await_resume() const noexcept {}
  };

  // 这一行 co_await 返回时两侧都已结束；之后先检查异常再取值（有异常时 value 为空，不能解引用）。
  co_await Launcher{latch, branchA, branchB};

  if (branchA.h.promise().exception) std::rethrow_exception(branchA.h.promise().exception);
  if (branchB.h.promise().exception) std::rethrow_exception(branchB.h.promise().exception);
  co_return std::pair<A, B>{std::move(*branchA.h.promise().value), std::move(*branchB.h.promise().value)};
}

// whenAll(Task<void>, Task<void>)：无返回值版本，流程与上面的模板版本完全相同。
[[nodiscard]] inline Task<void> whenAll(Task<void> taskA, Task<void> taskB) {
  detail::WhenAllLatch latch;
  auto branchA = detail::makeBranch(std::move(taskA));
  auto branchB = detail::makeBranch(std::move(taskB));

  struct Launcher {
    detail::WhenAllLatch& latch;
    detail::WhenAllBranch<void>& a;
    detail::WhenAllBranch<void>& b;

    bool await_ready() const noexcept { return false; }
    std::coroutine_handle<> await_suspend(std::coroutine_handle<> caller) noexcept {
      latch.continuation = caller;
      a.start(latch);
      b.start(latch);
      return latch.arriveAndGetNext();
    }
    void await_resume() const noexcept {}
  };

  co_await Launcher{latch, branchA, branchB};

  if (branchA.h.promise().exception) std::rethrow_exception(branchA.h.promise().exception);
  if (branchB.h.promise().exception) std::rethrow_exception(branchB.h.promise().exception);
}

// ---------------------------------------------------------------- syncWait & spawnTask

namespace detail {

template <class T>
// SyncWaitTask<T>：syncWait 内部用的包装协程。结束时（final_suspend）对 doneSem 执行 release，
// 唤醒在普通线程里 acquire 阻塞等待的 syncWait。
// std::binary_semaphore（首次出现）：计数上限为 1 的信号量；acquire() 在计数为 0 时阻塞，release() 计数加一并唤醒等待者。
// 所有权：syncWait 的局部变量 runner 拥有协程帧，syncWait 返回时析构 destroy。
struct SyncWaitTask {
  struct promise_type {
    std::binary_semaphore* doneSem = nullptr;
    std::optional<T> value;
    std::exception_ptr exception;

    SyncWaitTask get_return_object() noexcept {
      return SyncWaitTask{std::coroutine_handle<promise_type>::from_promise(*this)};
    }
    std::suspend_always initial_suspend() const noexcept { return {}; }
    void unhandled_exception() noexcept { exception = std::current_exception(); }
    void return_value(T v) { value.emplace(std::move(v)); }

    auto final_suspend() const noexcept {
      struct SignalAwaiter {
        bool await_ready() const noexcept { return false; }
        // 返回 void：保持挂起，控制权回到最后一次 resume 本协程的线程。
        void await_suspend(std::coroutine_handle<promise_type> h) const noexcept {
          // 先将指针拷贝到当前栈变量再 release，防止主线程立刻析构协程帧引发 UAF
          auto* sem = h.promise().doneSem;
          sem->release();
        }
        void await_resume() const noexcept {}
      };
      return SignalAwaiter{};
    }
  };

  using Handle = std::coroutine_handle<promise_type>;
  Handle h{};

  explicit SyncWaitTask(Handle handle) noexcept : h{handle} {}
  ~SyncWaitTask() {
    if (h) h.destroy();
  }
  SyncWaitTask(const SyncWaitTask&) = delete;
  SyncWaitTask& operator=(const SyncWaitTask&) = delete;
};

template <>
// SyncWaitTask<void>：无返回值版本，逻辑同上。
struct SyncWaitTask<void> {
  struct promise_type {
    std::binary_semaphore* doneSem = nullptr;
    std::exception_ptr exception;

    SyncWaitTask get_return_object() noexcept {
      return SyncWaitTask{std::coroutine_handle<promise_type>::from_promise(*this)};
    }
    std::suspend_always initial_suspend() const noexcept { return {}; }
    void unhandled_exception() noexcept { exception = std::current_exception(); }
    void return_void() const noexcept {}

    auto final_suspend() const noexcept {
      struct SignalAwaiter {
        bool await_ready() const noexcept { return false; }
        void await_suspend(std::coroutine_handle<promise_type> h) const noexcept {
          auto* sem = h.promise().doneSem;
          sem->release();
        }
        void await_resume() const noexcept {}
      };
      return SignalAwaiter{};
    }
  };

  using Handle = std::coroutine_handle<promise_type>;
  Handle h{};

  explicit SyncWaitTask(Handle handle) noexcept : h{handle} {}
  ~SyncWaitTask() {
    if (h) h.destroy();
  }
  SyncWaitTask(const SyncWaitTask&) = delete;
  SyncWaitTask& operator=(const SyncWaitTask&) = delete;
};

template <class T>
// makeSyncWait：把 Task<T> 包装成 SyncWaitTask（按值接收 Task，转移所有权进包装协程帧）。
SyncWaitTask<T> makeSyncWait(Task<T> task) {
  if constexpr (std::is_void_v<T>) {
    co_await std::move(task);
  } else {
    co_return co_await std::move(task);
  }
}

// SpawnedTask：spawnTask 用的「自毁型」顶层协程。与 Task 不同，它没有析构函数、没有所有者：
// 协程帧在 final_suspend 中自己 destroy，因此调用方无需（也不能）持有或等待它。
// onDone：完成回调（worker 用它释放 in-flight 计数）；result：被包装的 Task<bool> 的返回值；
// unhandled_exception 把异常吞掉并视为失败（result=false），因为顶层没有人能接住异常。
// 非阻塞顶层协程执行器：完成时先拷贝回调到栈上、显式销毁自身协程帧，再回调上层释放 in-flight 信号量，
// 保证上层检测到 activeJobs==0 时所有协程帧均已彻底析构（ASan/LSan 零泄漏）。
struct SpawnedTask {
  struct promise_type {
    std::function<void(bool)> onDone;
    bool result = false;

    SpawnedTask get_return_object() noexcept {
      return SpawnedTask{std::coroutine_handle<promise_type>::from_promise(*this)};
    }
    std::suspend_always initial_suspend() const noexcept { return {}; }
    void return_value(bool v) noexcept { result = v; }
    void unhandled_exception() noexcept { result = false; }

    auto final_suspend() const noexcept {
      struct DestroyAndNotify {
        bool await_ready() const noexcept { return false; }
        // ① 先把回调与结果拷到本函数的栈上（帧销毁后 promise 里的成员就不能再访问了）；
        // ② h.destroy() 释放整个协程帧（包括被包装 Task 的所有局部对象）；
        // ③ 最后调用回调；回调异常被吞掉，因为这里是 noexcept 的 final_suspend，抛出会直接 terminate。
        // 在 await_suspend 中 destroy 自己是合法的：此时协程已处于挂起状态，函数返回 void 后不会再触碰该帧。
        void await_suspend(std::coroutine_handle<promise_type> h) const noexcept {
          auto cb = std::move(h.promise().onDone);
          const bool ok = h.promise().result;
          h.destroy();
          if (cb) {
            try {
              cb(ok);
            } catch (...) {
            }
          }
        }
        void await_resume() const noexcept {}
      };
      return DestroyAndNotify{};
    }
  };

  std::coroutine_handle<promise_type> h{};
};

// makeSpawned：co_await 被包装的 Task<bool>，把它的结果作为自己的 co_return 值。
inline SpawnedTask makeSpawned(Task<bool> task) { co_return co_await std::move(task); }

}  // namespace detail

// syncWait：在「普通函数」里同步阻塞等待一个 Task 完成并返回其结果（或重抛其异常）。
// 运行线程：调用者线程启动协程；协程中途可能切到线程池，最终由某个线程 release 信号量。
// 警告：不要在线程池工作线程上调用 syncWait 等待一个需要同一线程池的任务，线程被阻塞会导致线程池自死锁
// （这正是 worker 主循环改用 spawnTask 的原因）。主要用于单测与 healthcheck 等外围代码。
// ① 创建包装协程并登记信号量；② resume 启动；③ acquire 阻塞直到 final_suspend release；④ 取结果或重抛异常。
template <class T>
T syncWait(Task<T> task) {
  std::binary_semaphore done{0};
  auto runner = detail::makeSyncWait(std::move(task));
  runner.h.promise().doneSem = &done;
  runner.h.resume();
  done.acquire();
  if (runner.h.promise().exception) std::rethrow_exception(runner.h.promise().exception);
  if constexpr (!std::is_void_v<T>) {
    return std::move(*runner.h.promise().value);
  }
}

// 调用者：worker.cpp 主循环为每条消息调用一次。spawned.h.resume() 会在当前线程同步执行协程，
// 直到它第一次真正挂起（通常是 co_await scheduleOn 投递到线程池）就返回，因此主循环不会被长时间阻塞。
// 返回后不得再访问 spawned.h：协程可能已在别的线程结束并自毁。
// 异步启动顶层 Task<bool> 协程：不占用主线程或线程池线程阻塞等待，完成并销毁协程帧后触发 onDone(result)。
inline void spawnTask(Task<bool> task, std::function<void(bool)> onDone) {
  auto spawned = detail::makeSpawned(std::move(task));
  spawned.h.promise().onDone = std::move(onDone);
  spawned.h.resume();
}

}  // namespace gs::vid
