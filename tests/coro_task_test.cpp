#include <atomic>
#include <chrono>
#include <cstdio>
#include <semaphore>
#include <stdexcept>
#include <string>
#include <thread>

#include "coro_task.hpp"
#include "thread_pool.hpp"

#define CHECK(expr)                                                                     \
  do {                                                                                  \
    if (!(expr)) {                                                                      \
      std::fprintf(stderr, "CHECK failed: %s (%s:%d)\n", #expr, __FILE__, __LINE__);    \
      return 1;                                                                         \
    }                                                                                   \
  } while (false)

using namespace std::chrono_literals;

namespace {

gs::vid::Task<int> computeValue(int x) { co_return x + 1; }

gs::vid::Task<int> nestedCompute(int x) {
  const int a = co_await computeValue(x);
  const int b = co_await computeValue(a);
  co_return b * 2;
}

gs::vid::Task<void> voidTask(std::atomic<int>& counter) {
  const int v = co_await computeValue(9);
  counter.fetch_add(v);
}

gs::vid::Task<int> throwingTask() {
  co_await computeValue(1);
  throw std::runtime_error("coro-err");
  co_return 0;
}

gs::vid::Task<int> deepStep(int n) { co_return n + 1; }

// 验证 final_suspend 对称转移（Symmetric Transfer）：连续 20,000 次链式 co_await 零栈溢出
gs::vid::Task<int> deepChain(int iters) {
  int acc = 0;
  for (int i = 0; i < iters; ++i) {
    acc = co_await deepStep(acc);
  }
  co_return acc;
}

gs::vid::Task<std::thread::id> runOnPool(gs::vid::ThreadPool& pool) {
  co_await gs::vid::scheduleOn(pool);
  co_return std::this_thread::get_id();
}

gs::vid::Task<int> delayedWorkOnPool(gs::vid::ThreadPool& pool, int value, std::chrono::milliseconds delay) {
  co_await gs::vid::scheduleOn(pool);
  std::this_thread::sleep_for(delay);
  co_return value;
}

gs::vid::Task<int> delayedThrowOnPool(gs::vid::ThreadPool& pool, std::chrono::milliseconds delay) {
  co_await gs::vid::scheduleOn(pool);
  std::this_thread::sleep_for(delay);
  throw std::runtime_error("whenall-left-failed");
  co_return 0;
}

gs::vid::Task<int> delayedCleanupTrackOnPool(gs::vid::ThreadPool& pool,
                                             std::chrono::milliseconds delay,
                                             std::atomic<bool>& finishedFlag) {
  co_await gs::vid::scheduleOn(pool);
  std::this_thread::sleep_for(delay);
  finishedFlag.store(true, std::memory_order_release);
  co_return 99;
}

gs::vid::Task<std::pair<int, int>> runParallelWhenAll(gs::vid::ThreadPool& pool) {
  auto res = co_await gs::vid::whenAll(delayedWorkOnPool(pool, 10, 90ms), delayedWorkOnPool(pool, 20, 90ms));
  co_return res;
}

gs::vid::Task<std::pair<int, int>> runFailingWhenAll(gs::vid::ThreadPool& pool, std::atomic<bool>& rightFinished) {
  auto res = co_await gs::vid::whenAll(delayedThrowOnPool(pool, 15ms),
                                       delayedCleanupTrackOnPool(pool, 70ms, rightFinished));
  co_return res;
}

gs::vid::Task<bool> singleThreadSpawnedPipeline(gs::vid::ThreadPool& pool, std::atomic<int>& sumOut) {
  co_await gs::vid::scheduleOn(pool);
  auto [a, b] = co_await gs::vid::whenAll(delayedWorkOnPool(pool, 7, 10ms), delayedWorkOnPool(pool, 8, 10ms));
  sumOut.store(a + b);
  co_return true;
}

}  // namespace

int main() {
  // 1. Task<T> 与 Task<void> 基本值传递与嵌套 co_await
  CHECK(gs::vid::syncWait(nestedCompute(4)) == 12);
  {
    std::atomic<int> counter{0};
    gs::vid::syncWait(voidTask(counter));
    CHECK(counter.load() == 10);
  }

  // 2. 异常传播
  {
    bool caught = false;
    try {
      (void)gs::vid::syncWait(throwingTask());
    } catch (const std::runtime_error& e) {
      caught = (std::string{e.what()} == "coro-err");
    }
    CHECK(caught);
  }

  // 3. 深链对称转移（20,000 次循环 co_await，验证零栈溢出）
  CHECK(gs::vid::syncWait(deepChain(20'000)) == 20'000);

  // 4. scheduleOn(ThreadPool&) 真实切换工作线程；停机后的线程池拒绝调度且零协程帧泄漏
  {
    gs::vid::ThreadPool pool{2, 16};
    const auto mainTid = std::this_thread::get_id();
    const auto workerTid = gs::vid::syncWait(runOnPool(pool));
    CHECK(workerTid != mainTid);

    pool.shutdown();
    bool rejected = false;
    try {
      (void)gs::vid::syncWait(runOnPool(pool));
    } catch (const std::runtime_error&) {
      rejected = true;
    }
    CHECK(rejected);
  }

  // 5. whenAll 真并发加速（双 90ms 任务在 2 线程池上并行完成 < 160ms）
  {
    gs::vid::ThreadPool pool{2, 16};
    const auto t0 = std::chrono::steady_clock::now();
    const auto [a, b] = gs::vid::syncWait(runParallelWhenAll(pool));
    const auto elapsedMs =
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();
    CHECK(a == 10 && b == 20);
    CHECK(elapsedMs < 160);
  }

  // 6. whenAll 一侧抛异常：等待另一侧安全完成后再销毁双协程帧并重抛，ASan/LSan 零悬空零泄漏
  {
    gs::vid::ThreadPool pool{2, 16};
    std::atomic<bool> rightFinished{false};
    bool caught = false;
    try {
      (void)gs::vid::syncWait(runFailingWhenAll(pool, rightFinished));
    } catch (const std::runtime_error& e) {
      caught = (std::string{e.what()} == "whenall-left-failed");
    }
    CHECK(caught);
    CHECK(rightFinished.load(std::memory_order_acquire));
  }

  // 7. spawnTask + whenAll 在单线程池（GS_VID_WORKERS=1）下挂起让出线程，零自死锁且零泄漏
  {
    gs::vid::ThreadPool pool{1, 16};
    std::atomic<int> sumOut{0};
    std::atomic<bool> doneOk{false};
    std::binary_semaphore doneSem{0};
    gs::vid::spawnTask(singleThreadSpawnedPipeline(pool, sumOut), [&](bool ok) {
      doneOk.store(ok);
      doneSem.release();
    });
    doneSem.acquire();
    CHECK(doneOk.load());
    CHECK(sumOut.load() == 15);
  }

  // 8. 对空/已移走的 Task<T> 与 Task<void> 执行 co_await 必须抛出 std::logic_error 而非 UB
  {
    bool caughtInt = false;
    try {
      gs::vid::Task<int> emptyInt;
      (void)gs::vid::syncWait(std::move(emptyInt));
    } catch (const std::logic_error&) {
      caughtInt = true;
    }
    CHECK(caughtInt);

    bool caughtVoid = false;
    try {
      gs::vid::Task<void> emptyVoid;
      gs::vid::syncWait(std::move(emptyVoid));
    } catch (const std::logic_error&) {
      caughtVoid = true;
    }
    CHECK(caughtVoid);

    // 已被 co_await 消费过的 Task 再次 co_await 也必须抛 std::logic_error
    bool caughtDouble = false;
    try {
      auto t = computeValue(5);
      CHECK(gs::vid::syncWait(std::move(t)) == 6);
      (void)gs::vid::syncWait(std::move(t));
    } catch (const std::logic_error&) {
      caughtDouble = true;
    }
    CHECK(caughtDouble);
  }

  return 0;
}
