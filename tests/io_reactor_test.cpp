// VW-1 IoReactor 单测（仅 Linux）：唤醒线程、超时精度、取消、就绪/取消/超时三方竞态、停机与协程提前销毁。
// 【测试导读】覆盖 IoReactor（src/io_reactor.*）的：就绪唤醒与恢复线程、双 fd 与注销、超时精度、更早 deadline 打断长睡、
// stop_token 取消（挂起中/挂起前）、注册失败、三方竞态压测（每轮恰好恢复一次）、Reactor/线程池停机、协程挂起中被销毁。
// 怎么跑：仅 Linux 编译（epoll），在容器的 build/asan 阶段由 ctest 自动执行；也可 ctest --test-dir <build> -R io_reactor_test。
// 测试协程直接 co_await reactor.waitReadable(...)，用 Outcome 记录结果、恢复所在线程、恢复次数与帧销毁次数。
#include <fcntl.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <coroutine>
#include <cstdio>
#include <exception>
#include <optional>
#include <semaphore>
#include <span>
#include <stop_token>
#include <thread>
#include <vector>

#include "io_reactor.hpp"
#include "raii.hpp"
#include "thread_pool.hpp"

#define CHECK(expr)                                                                  \
  do {                                                                               \
    if (!(expr)) {                                                                   \
      std::fprintf(stderr, "CHECK failed: %s (%s:%d)\n", #expr, __FILE__, __LINE__); \
      return 1;                                                                      \
    }                                                                                \
  } while (false)

using namespace std::chrono_literals;
using gs::vid::IoReactor;
using gs::vid::IoWaitResult;
using gs::vid::IoWaitStatus;
using gs::vid::ThreadPool;
using gs::vid::UniqueFd;
using Clock = std::chrono::steady_clock;

namespace {

// 立即开始、结束时自毁帧的测试协程
// Fire：最简单的「发射后不管」协程类型：initial_suspend 不挂起（调用即开始执行），final_suspend 不挂起（结束时帧自动销毁）。
struct Fire {
  struct promise_type {
    Fire get_return_object() noexcept { return {}; }
    std::suspend_never initial_suspend() const noexcept { return {}; }
    std::suspend_never final_suspend() const noexcept { return {}; }
    void return_void() const noexcept {}
    void unhandled_exception() const noexcept { std::terminate(); }
  };
};

// 结束时保持挂起、由测试显式 destroy 的协程（用于「挂起中被提前销毁」）
// Owned：结束时保持挂起、由测试持有句柄的协程类型，用于测试「挂起中被外部 destroy」。
struct Owned {
  struct promise_type {
    Owned get_return_object() noexcept { return Owned{std::coroutine_handle<promise_type>::from_promise(*this)}; }
    std::suspend_never initial_suspend() const noexcept { return {}; }
    std::suspend_always final_suspend() const noexcept { return {}; }
    void return_void() const noexcept {}
    void unhandled_exception() const noexcept { std::terminate(); }
  };
  std::coroutine_handle<promise_type> h;
};

// Outcome：一次等待的观测结果；done 信号量在协程恢复后 release，供测试线程等待。
struct Outcome {
  IoWaitResult result{};
  std::thread::id thread{};
  std::atomic<int> resumes{0};
  std::atomic<int> destroyed{0};
  std::counting_semaphore<1024> done{0};
};

// FrameGuard：放在协程帧里的局部对象，析构即说明帧已销毁，用于检测「帧恰好销毁一次」。
struct FrameGuard {
  Outcome* out;
  ~FrameGuard() { out->destroyed.fetch_add(1); }
};

// waitOp：等待指定 fd/deadline/stop_token，恢复后把结果写入 out。fds 按值传入（避免协程挂起后引用悬空）。
Fire waitOp(IoReactor& reactor, ThreadPool& pool, std::vector<int> fds, std::optional<Clock::time_point> deadline,
            std::stop_token st, Outcome* out) {
  FrameGuard guard{out};
  const IoWaitResult r = co_await reactor.waitReadable(pool, std::span<const int>{fds}, deadline, std::move(st));
  out->result = r;
  out->thread = std::this_thread::get_id();
  out->resumes.fetch_add(1);
  out->done.release();
}

// waitOwned：只等一个 fd、无超时，返回可被外部 destroy 的句柄。
Owned waitOwned(IoReactor& reactor, ThreadPool& pool, int fd, Outcome* out) {
  FrameGuard guard{out};
  const IoWaitResult r = co_await reactor.waitReadable(pool, std::span<const int>{&fd, 1}, std::nullopt);
  out->result = r;
  out->resumes.fetch_add(1);
  out->done.release();
}

// Pipe：一个非阻塞管道；write1 写 1 字节让读端变为可读。
struct Pipe {
  UniqueFd r;
  UniqueFd w;
  Pipe() {
    int fds[2]{-1, -1};
    if (::pipe2(fds, O_NONBLOCK | O_CLOEXEC) == 0) {
      r.reset(fds[0]);
      w.reset(fds[1]);
    }
  }
  void write1() const { (void)!::write(w.get(), "x", 1); }
};

// 等待协程恢复并且帧已销毁（FrameGuard 析构发生在 done.release() 之后，Outcome 出作用域前必须落定）
// finished：等待协程恢复（done）并等帧析构完成；超时返回 false。
bool finished(Outcome& o, std::chrono::milliseconds limit = 2s) {
  if (!o.done.try_acquire_for(limit)) return false;
  for (int spin = 0; spin < 20000 && o.destroyed.load() == 0; ++spin) std::this_thread::sleep_for(50us);
  return o.destroyed.load() == 1;
}

long long msSince(Clock::time_point t0) {
  return std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - t0).count();
}

}  // namespace

int main() {
  // 1. 管道写入后被唤醒，且恢复在线程池线程（≠ Reactor 线程、≠ 调用线程）
  // 写入前 30ms 内不应被恢复；写入后应在线程池线程（既不是 Reactor 线程也不是测试主线程）上恢复。
  {
    ThreadPool pool{2};
    IoReactor reactor;
    Pipe p;
    CHECK(p.r && p.w);
    Outcome out;
    waitOp(reactor, pool, {p.r.get()}, std::nullopt, {}, &out);
    std::this_thread::sleep_for(30ms);
    CHECK(out.resumes.load() == 0);
    CHECK(reactor.registeredCount() == 1);
    p.write1();
    CHECK(finished(out));
    CHECK(out.result.status == IoWaitStatus::Ready);
    CHECK(out.result.readyMask == 1U);
    CHECK(out.thread != reactor.threadId());
    CHECK(out.thread != std::this_thread::get_id());
    CHECK(reactor.registeredCount() == 0);
  }

  // 2. 双 fd 等待：第二个 fd 就绪时 readyMask = 0b10，且两个 fd 均已注销（可立即重新登记）
  {
    ThreadPool pool{1};
    IoReactor reactor;
    Pipe a;
    Pipe b;
    Outcome out;
    waitOp(reactor, pool, {a.r.get(), b.r.get()}, std::nullopt, {}, &out);
    b.write1();
    CHECK(finished(out));
    CHECK(out.result.status == IoWaitStatus::Ready);
    CHECK(out.result.readyMask == 2U);
    Outcome again;
    waitOp(reactor, pool, {a.r.get(), b.r.get()}, std::nullopt, {}, &again);
    CHECK(finished(again));  // b 仍有数据，LT 立即报告；若残留注册则 ADD 会 EEXIST 变 Error
    CHECK(again.result.status == IoWaitStatus::Ready);
  }

  // 3. 超时精度：100ms deadline，不早于 100ms、不晚于 500ms（ASan/TSan 容器留余量）
  {
    ThreadPool pool{1};
    IoReactor reactor;
    Pipe p;
    Outcome out;
    const auto t0 = Clock::now();
    waitOp(reactor, pool, {p.r.get()}, t0 + 100ms, {}, &out);
    CHECK(finished(out));
    const auto elapsed = msSince(t0);
    std::fprintf(stderr, "[io_reactor_test] timeout 100ms elapsed=%lldms\n", elapsed);
    CHECK(out.result.status == IoWaitStatus::TimedOut);
    CHECK(elapsed >= 100 && elapsed < 500);  // 上界给 TSan / 高负载留余量（审查 L-6）
    CHECK(reactor.registeredCount() == 0);
  }

  // 4. 新登记的更早 deadline 必须叫醒正在长睡的 epoll_wait（不能等到旧的 5s deadline）
  {
    ThreadPool pool{1};
    IoReactor reactor;
    Outcome longOut;
    Outcome shortOut;
    std::stop_source longStop;
    const auto t0 = Clock::now();
    waitOp(reactor, pool, {}, t0 + 5s, longStop.get_token(), &longOut);
    std::this_thread::sleep_for(20ms);
    waitOp(reactor, pool, {}, Clock::now() + 50ms, {}, &shortOut);
    CHECK(finished(shortOut));
    CHECK(shortOut.result.status == IoWaitStatus::TimedOut);
    CHECK(msSince(t0) < 400);
    longStop.request_stop();
    CHECK(finished(longOut));
    CHECK(longOut.result.status == IoWaitStatus::Cancelled);
  }

  // 5. stop_token：挂起后取消立即唤醒；已取消时 await_ready 直接返回不挂起
  {
    ThreadPool pool{1};
    IoReactor reactor;
    Pipe p;
    std::stop_source src;
    Outcome out;
    waitOp(reactor, pool, {p.r.get()}, Clock::now() + 10s, src.get_token(), &out);
    std::this_thread::sleep_for(30ms);
    const auto t0 = Clock::now();
    src.request_stop();
    CHECK(finished(out));
    CHECK(out.result.status == IoWaitStatus::Cancelled);
    CHECK(msSince(t0) < 200);
    CHECK(out.thread != reactor.threadId());
    CHECK(reactor.registeredCount() == 0);

    Outcome early;
    waitOp(reactor, pool, {p.r.get()}, std::nullopt, src.get_token(), &early);
    CHECK(early.resumes.load() == 1);  // 同步完成，未挂起
    CHECK(early.result.status == IoWaitStatus::Cancelled);
    CHECK(early.thread == std::this_thread::get_id());
  }

  // 6. 注册失败报 Error（坏 fd → EBADF；超过 2 个 fd → EINVAL），不挂起、不泄漏
  {
    ThreadPool pool{1};
    IoReactor reactor;
    Outcome bad;
    waitOp(reactor, pool, {987654}, std::nullopt, {}, &bad);
    CHECK(bad.resumes.load() == 1);
    CHECK(bad.result.status == IoWaitStatus::Error);
    CHECK(bad.result.error == EBADF);
    Outcome tooMany;
    waitOp(reactor, pool, {0, 1, 2}, std::nullopt, {}, &tooMany);
    CHECK(tooMany.result.status == IoWaitStatus::Error);
    CHECK(tooMany.result.error == EINVAL);
    CHECK(reactor.registeredCount() == 0);
  }

  // 7. 就绪 / 取消 / 超时三方竞态压测：每轮恰好恢复一次、帧恰好销毁一次（ASan 下零双重 resume、零泄漏）
  // 每轮同时制造三种唤醒源：管道写入、另一个线程 request_stop、极短 deadline（每 3 轮一次），并用自旋抖动错开时机。
  // 无论谁赢，都必须恰好恢复 1 次、帧恰好销毁 1 次；ASan 下若出现双重恢复会直接报错。
  {
    constexpr int kIterations = 10'000;
    ThreadPool pool{2};
    IoReactor reactor;
    int ready = 0;
    int cancelled = 0;
    int timedOut = 0;
    for (int i = 0; i < kIterations; ++i) {
      Pipe p;
      CHECK(p.r && p.w);
      std::stop_source src;
      Outcome out;
      // deadline 0~60us：与写入、取消几乎同时到期，三条路径真正同场竞争
      const auto deadline = (i % 3 == 0) ? std::optional{Clock::now() + std::chrono::microseconds((i % 7) * 10)}
                                         : std::optional<Clock::time_point>{};
      std::atomic<bool> go{false};
      std::atomic<bool> spinning{false};
      // 取消方额外自旋 0~数十微秒（随轮次变化），让「同步 CAS 的取消」与「epoll 唤醒的就绪」时间窗口互相覆盖
      const int jitter = (i % 32) * 400;
      std::thread canceller([&src, &go, &spinning, jitter] {
        spinning.store(true, std::memory_order_release);
        while (!go.load(std::memory_order_acquire)) {
        }
        for (volatile int k = 0; k < jitter; k = k + 1) {
        }
        src.request_stop();
      });
      while (!spinning.load(std::memory_order_acquire)) {
      }
      waitOp(reactor, pool, {p.r.get()}, deadline, src.get_token(), &out);
      if (i % 2 == 0) {
        go.store(true, std::memory_order_release);
        p.write1();
      } else {
        p.write1();
        go.store(true, std::memory_order_release);
      }
      canceller.join();
      CHECK(finished(out, 5s));
      CHECK(out.resumes.load() == 1);
      CHECK(out.destroyed.load() == 1);
      switch (out.result.status) {
        case IoWaitStatus::Ready: ++ready; break;
        case IoWaitStatus::Cancelled: ++cancelled; break;
        case IoWaitStatus::TimedOut: ++timedOut; break;
        case IoWaitStatus::Error: CHECK(false);
      }
    }
    std::fprintf(stderr, "[io_reactor_test] race x%d ready=%d cancelled=%d timedOut=%d\n", kIterations, ready,
                 cancelled, timedOut);
    CHECK(ready + cancelled + timedOut == kIterations);
    CHECK(reactor.registeredCount() == 0);
  }

  // 7b. 「登记前 / 登记进行中」被取消（审查 M-1）：取消与 waitOp 同时放行，覆盖 stopCb_.emplace 同步回调
  //     （Idle→CancelEarly）、arm() 持锁期间的 Armed→Done 与正常挂起后取消三种交错；另加坏 fd + 并发取消
  {
    constexpr int kIterations = 5'000;
    ThreadPool pool{2};
    IoReactor reactor;
    int early = 0;
    int suspendedCancel = 0;
    for (int i = 0; i < kIterations; ++i) {
      Pipe p;
      std::stop_source src;
      Outcome out;
      std::atomic<bool> go{false};
      std::atomic<bool> spinning{false};
      const int jitter = (i % 16) * 50;
      std::thread canceller([&src, &go, &spinning, jitter] {
        spinning.store(true, std::memory_order_release);
        while (!go.load(std::memory_order_acquire)) {
        }
        for (volatile int k = 0; k < jitter; k = k + 1) {
        }
        src.request_stop();
      });
      while (!spinning.load(std::memory_order_acquire)) {
      }
      go.store(true, std::memory_order_release);
      // 坏 fd 轮次：arm() 注册失败回滚与并发取消竞争，结果只能是 Error 或 Cancelled，且恰好恢复一次
      const int fd = (i % 5 == 4) ? 987654 : p.r.get();
      waitOp(reactor, pool, {fd}, std::nullopt, src.get_token(), &out);
      const bool syncDone = out.resumes.load() == 1;
      canceller.join();
      CHECK(finished(out, 5s));
      CHECK(out.resumes.load() == 1);
      if (fd == 987654) {
        CHECK(out.result.status == IoWaitStatus::Error || out.result.status == IoWaitStatus::Cancelled);
      } else {
        CHECK(out.result.status == IoWaitStatus::Cancelled);
        if (syncDone) {
          ++early;
        } else {
          ++suspendedCancel;
        }
      }
    }
    std::fprintf(stderr, "[io_reactor_test] pre-arm cancel race x%d early=%d suspended=%d\n", kIterations, early,
                 suspendedCancel);
    CHECK(reactor.registeredCount() == 0);
  }

  // 8. Reactor 停机时有挂起者：全部以 Cancelled 恢复（线程池存活 → 在池线程恢复）并销毁帧；停机后新等待立即 Cancelled
  {
    ThreadPool pool{2};
    IoReactor reactor;
    std::vector<Pipe> pipes(4);
    std::vector<Outcome> outs(4);
    for (std::size_t i = 0; i < 4; ++i) waitOp(reactor, pool, {pipes[i].r.get()}, std::nullopt, {}, &outs[i]);
    CHECK(reactor.registeredCount() == 4);
    const auto reactorTid = reactor.threadId();
    reactor.stop();
    for (auto& o : outs) {
      CHECK(finished(o));
      CHECK(o.result.status == IoWaitStatus::Cancelled);
      CHECK(o.thread != reactorTid);
    }
    pool.shutdown();
    for (auto& o : outs) CHECK(o.destroyed.load() == 1);
    CHECK(reactor.registeredCount() == 0);
    Outcome after;
    waitOp(reactor, pool, {pipes[0].r.get()}, std::nullopt, {}, &after);
    CHECK(after.resumes.load() == 1);
    CHECK(after.result.status == IoWaitStatus::Cancelled);
  }

  // 9. 线程池先停机再停 Reactor：投递被拒，以 Cancelled 在 Reactor 线程就地恢复（只跑清理），帧照样销毁
  {
    ThreadPool pool{1};
    IoReactor reactor;
    Pipe p;
    Outcome out;
    waitOp(reactor, pool, {p.r.get()}, std::nullopt, {}, &out);
    pool.shutdown();
    const auto reactorTid = reactor.threadId();
    reactor.stop();
    CHECK(finished(out));
    CHECK(out.result.status == IoWaitStatus::Cancelled);
    CHECK(out.thread == reactorTid);
    CHECK(out.destroyed.load() == 1);
  }

  // 10. 协程挂起中被提前销毁：析构路径注销 fd，之后写入不会恢复已销毁的帧；同一 fd 可立即重新登记
  {
    ThreadPool pool{1};
    IoReactor reactor;
    Pipe p;
    Outcome out;
    Owned owned = waitOwned(reactor, pool, p.r.get(), &out);
    CHECK(reactor.registeredCount() == 1);
    owned.h.destroy();
    CHECK(out.destroyed.load() == 1);
    CHECK(reactor.registeredCount() == 0);
    p.write1();
    std::this_thread::sleep_for(100ms);
    CHECK(out.resumes.load() == 0);
    Outcome again;
    waitOp(reactor, pool, {p.r.get()}, std::nullopt, {}, &again);
    CHECK(finished(again));
    CHECK(again.result.status == IoWaitStatus::Ready);
  }

  std::fprintf(stderr, "[io_reactor_test] all passed\n");
  return 0;
}
