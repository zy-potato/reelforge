#include <atomic>
#include <chrono>
#include <cstdio>
#include <semaphore>
#include <stop_token>
#include <thread>

#include "coro_task.hpp"
#include "semaphore_guard.hpp"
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

gs::vid::Task<bool> slowTranscodeTask(gs::vid::ThreadPool& pool,
                                      std::counting_semaphore<4>& transcodeSem,
                                      std::atomic<int>& activeTranscodes,
                                      std::atomic<int>& peakTranscodes,
                                      std::binary_semaphore* entered,
                                      std::binary_semaphore* gate,
                                      std::stop_token st) {
  co_await gs::vid::scheduleOn(pool, st);
  auto permit = gs::vid::acquireSemaphoreInterruptible(transcodeSem, st, 15ms);
  if (!permit) co_return false;

  const int cur = activeTranscodes.fetch_add(1, std::memory_order_acq_rel) + 1;
  int prevPeak = peakTranscodes.load(std::memory_order_relaxed);
  while (cur > prevPeak && !peakTranscodes.compare_exchange_weak(prevPeak, cur)) {}

  if (entered) entered->release();
  if (gate) gate->acquire();
  std::this_thread::sleep_for(20ms);

  activeTranscodes.fetch_sub(1, std::memory_order_acq_rel);
  co_return true;
}

gs::vid::Task<bool> fastRemuxTask(gs::vid::ThreadPool& pool, std::atomic<bool>& fastDone, std::stop_token st) {
  co_await gs::vid::scheduleOn(pool, st);
  // 快通道（Remux / S3 / 隐私扫描）不获取 transcodeSem
  fastDone.store(true, std::memory_order_release);
  co_return true;
}

}  // namespace

int main() {
  // 场景 1：慢任务占满 transcodeSem(1) 期间，同线程池（2 线程）上的快任务立即完成，彻底消除队头阻塞
  {
    gs::vid::ThreadPool pool{2, 32};
    std::counting_semaphore<4> transcodeSem{1};
    std::atomic<int> activeTranscodes{0};
    std::atomic<int> peakTranscodes{0};
    std::binary_semaphore slow1Entered{0};
    std::binary_semaphore slow1Release{0};
    std::binary_semaphore slow1Done{0};
    std::binary_semaphore fastDoneSem{0};
    std::atomic<bool> fastDone{false};
    std::stop_source stopSrc;

    gs::vid::spawnTask(slowTranscodeTask(pool, transcodeSem, activeTranscodes, peakTranscodes, &slow1Entered,
                                         &slow1Release, stopSrc.get_token()),
                       [&](bool ok) {
                         if (ok) slow1Done.release();
                       });
    // 确保慢任务 1 已真实占满唯一 transcodeSem 槽位
    slow1Entered.acquire();

    // 在慢任务 1 仍牢牢占着 transcodeSem 的前提下投递快通道任务
    const auto t0 = std::chrono::steady_clock::now();
    gs::vid::spawnTask(fastRemuxTask(pool, fastDone, stopSrc.get_token()), [&](bool ok) {
      if (ok) fastDoneSem.release();
    });
    // 快任务必须在慢任务释放前极速完成
    CHECK(fastDoneSem.try_acquire_for(150ms));
    const auto fastMs =
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();
    CHECK(fastDone.load(std::memory_order_acquire));
    CHECK(fastMs < 150);
    // 此时慢任务 1 仍在执行（证明未被阻塞等待慢任务结束）
    CHECK(activeTranscodes.load(std::memory_order_acquire) == 1);

    // 场景 2：再投递慢任务 2，验证 transcodeSem(1) 严控转码并发峰值为 1，且 stop_token 可中断等待
    std::stop_source cancelWaitSrc;
    std::binary_semaphore slow2Exited{0};
    std::atomic<bool> slow2Ok{true};
    gs::vid::spawnTask(slowTranscodeTask(pool, transcodeSem, activeTranscodes, peakTranscodes, nullptr, nullptr,
                                         cancelWaitSrc.get_token()),
                       [&](bool ok) {
                         slow2Ok.store(ok);
                         slow2Exited.release();
                       });
    std::this_thread::sleep_for(40ms);
    // 慢任务 2 仍在等 transcodeSem，并发峰值严格为 1
    CHECK(peakTranscodes.load(std::memory_order_acquire) == 1);
    cancelWaitSrc.request_stop();
    CHECK(slow2Exited.try_acquire_for(300ms));
    CHECK(!slow2Ok.load());

    // 放行慢任务 1，验证正常收尾与槽位归还
    slow1Release.release();
    CHECK(slow1Done.try_acquire_for(500ms));
    CHECK(activeTranscodes.load(std::memory_order_acquire) == 0);
    // 归还后信号量立即可重新获取
    CHECK(transcodeSem.try_acquire());
    transcodeSem.release();
  }

  return 0;
}
