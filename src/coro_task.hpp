// 轻量零依赖 C++20 无栈协程流水线（LEARNING §2）：
// 1. Task<T> / Task<void>：惰性启动（initial_suspend=suspend_always）、RAII 独占 coroutine_handle（禁拷贝仅可移动）、
//    std::exception_ptr 异常传播，以及 final_suspend 对称转移（Symmetric Transfer）彻底杜绝链式恢复栈溢出；
// 2. scheduleOn(ThreadPool&, stop_token)：将协程后续步骤切到线程池执行；线程池拒绝时立即就地恢复并抛错，绝不泄漏协程帧；
// 3. whenAll(Task<A>, Task<B>)：无锁原子倒计数栅栏（remaining = 3，覆盖 2 子任务 + 启动者自身），
//    零锁无竞态同时驱动两个子协程并发执行（例如并发上传成品 MP4 与封面），任一侧异常时仍等待另一侧安全退出再重抛，零泄漏；
// 4. spawnTask(...)：真正非阻塞的顶层异步协程启动器，不在线程池工作线程上阻塞 syncWait，
//    即使 GS_VID_WORKERS=1 也不会在 co_await whenAll(...) 时发生线程池自死锁。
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
class [[nodiscard]] Task;

namespace detail {

struct FinalTransferAwaiter {
  bool await_ready() const noexcept { return false; }

  template <class Promise>
  std::coroutine_handle<> await_suspend(std::coroutine_handle<Promise> h) const noexcept {
    // 对称转移（Symmetric Transfer）：直接将控制权尾部跳转至父协程 continuation，
    // 不增长调用栈帧，支持数万层链式 co_await 零栈溢出。
    return h.promise().continuation ? h.promise().continuation : std::noop_coroutine();
  }

  void await_resume() const noexcept {}
};

struct PromiseBase {
  std::coroutine_handle<> continuation{};
  std::exception_ptr exception{};

  std::suspend_always initial_suspend() const noexcept { return {}; }
  FinalTransferAwaiter final_suspend() const noexcept { return {}; }
  void unhandled_exception() noexcept { exception = std::current_exception(); }
};

}  // namespace detail

template <class T>
class [[nodiscard]] Task {
 public:
  struct promise_type : detail::PromiseBase {
    std::optional<T> value;

    Task get_return_object() noexcept {
      return Task{std::coroutine_handle<promise_type>::from_promise(*this)};
    }

    template <class U>
      requires std::convertible_to<U&&, T>
    void return_value(U&& v) {
      value.emplace(std::forward<U>(v));
    }

    T takeResult() {
      if (exception) std::rethrow_exception(exception);
      return std::move(*value);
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

  // 仅允许对右值（co_await std::move(task) 或临时对象）执行 co_await，移交句柄所有权至 Awaiter，
  // 杜绝重复 co_await 同一 Task；若对默认构造/已移走的空句柄 co_await，抛出 std::logic_error 而非 UB。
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
        return h;  // 对称转移直接进入子协程，避免额外栈帧
      }

      T await_resume() {
        if (!h) throw std::logic_error("cannot co_await empty Task");
        return h.promise().takeResult();
      }
    };
    return Awaiter{std::exchange(handle_, {})};
  }

 private:
  Handle handle_{};
};

template <>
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

struct ScheduleOnAwaiter {
  ThreadPool* pool;
  std::stop_token stopToken;
  bool rejected = false;

  bool await_ready() const noexcept { return false; }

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

  void await_resume() const {
    if (rejected) {
      throw std::runtime_error("scheduleOn rejected: thread pool stopped or cancelled");
    }
  }
};

[[nodiscard]] inline ScheduleOnAwaiter scheduleOn(ThreadPool& pool, std::stop_token stopToken = {}) noexcept {
  return ScheduleOnAwaiter{.pool = &pool, .stopToken = std::move(stopToken), .rejected = false};
}

// ---------------------------------------------------------------- whenAll(Task<A>, Task<B>)

namespace detail {

struct WhenAllLatch {
  // 初值 = 3（子任务 A + 子任务 B + 启动者自身），避免子任务同步完成时过早恢复父协程
  std::atomic<int> remaining{3};
  std::coroutine_handle<> continuation{};

  std::coroutine_handle<> arriveAndGetNext() noexcept {
    if (remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
      return continuation ? continuation : std::noop_coroutine();
    }
    return std::noop_coroutine();
  }
};

template <class T>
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

template <>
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
WhenAllBranch<T> makeBranch(Task<T> task) {
  if constexpr (std::is_void_v<T>) {
    co_await std::move(task);
  } else {
    co_return co_await std::move(task);
  }
}

}  // namespace detail

// 双任务并发汇合 Awaitable：两个子任务若内部调用 scheduleOn(pool) 将真正在线程池上并行执行；
// 无论任一侧成功或抛异常，均等待两侧全部落幕后再销毁子协程帧并传播异常，严防悬空引用与内存泄漏。
template <class A, class B>
  requires(!std::is_void_v<A> && !std::is_void_v<B>)
[[nodiscard]] Task<std::pair<A, B>> whenAll(Task<A> taskA, Task<B> taskB) {
  detail::WhenAllLatch latch;
  auto branchA = detail::makeBranch(std::move(taskA));
  auto branchB = detail::makeBranch(std::move(taskB));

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

  co_await Launcher{latch, branchA, branchB};

  if (branchA.h.promise().exception) std::rethrow_exception(branchA.h.promise().exception);
  if (branchB.h.promise().exception) std::rethrow_exception(branchB.h.promise().exception);
  co_return std::pair<A, B>{std::move(*branchA.h.promise().value), std::move(*branchB.h.promise().value)};
}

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
SyncWaitTask<T> makeSyncWait(Task<T> task) {
  if constexpr (std::is_void_v<T>) {
    co_await std::move(task);
  } else {
    co_return co_await std::move(task);
  }
}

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

inline SpawnedTask makeSpawned(Task<bool> task) { co_return co_await std::move(task); }

}  // namespace detail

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

// 异步启动顶层 Task<bool> 协程：不占用主线程或线程池线程阻塞等待，完成并销毁协程帧后触发 onDone(result)。
inline void spawnTask(Task<bool> task, std::function<void(bool)> onDone) {
  auto spawned = detail::makeSpawned(std::move(task));
  spawned.h.promise().onDone = std::move(onDone);
  spawned.h.resume();
}

}  // namespace gs::vid
