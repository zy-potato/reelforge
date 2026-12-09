// 【测试导读】thread_pool_test：线程池（src/thread_pool.*）的行为测试。
// 覆盖：多线程执行与 future 返回值、异常经 future 传播、有界队列背压（tryPost 拒绝 / post 阻塞与取消）、
// 优雅停机排空、并发 shutdown 安全、取消的生产者「接力唤醒」其他生产者。
// 怎么跑：本机 cmake -S server/video-worker -B build -DGS_BUILD_WORKER=OFF && cmake --build build && ctest --test-dir build -R thread_pool_test。
// 构造技巧：用 1 线程 + 队列容量 1 的线程池，再用 binary_semaphore 把唯一工作线程卡住，就能精确制造「队列已满」状态。
#include <atomic>
#include <chrono>
#include <cstdio>
#include <mutex>
#include <semaphore>
#include <set>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <thread>
#include <vector>

#include "thread_pool.hpp"

#define CHECK(expr)                                                                     \
  do {                                                                                  \
    if (!(expr)) {                                                                      \
      std::fprintf(stderr, "CHECK failed: %s (%s:%d)\n", #expr, __FILE__, __LINE__);    \
      return 1;                                                                         \
    }                                                                                   \
  } while (false)

using namespace std::chrono_literals;

int main() {
  // 1. 多线程并发执行与返回值汇聚
  {
    gs::vid::ThreadPool pool{3, 32};
    CHECK(pool.threadCount() == 3);

    std::mutex idMu;
    std::set<std::thread::id> seenThreads;
    std::vector<std::future<int>> futs;
    for (int i = 0; i < 12; ++i) {
      futs.push_back(pool.submit([i, &idMu, &seenThreads] {
        {
          std::lock_guard lock{idMu};
          seenThreads.insert(std::this_thread::get_id());
        }
        std::this_thread::sleep_for(15ms);
        return i * i;
      }));
    }
    for (int i = 0; i < 12; ++i) {
      CHECK(futs[static_cast<std::size_t>(i)].get() == i * i);
    }
    CHECK(seenThreads.size() >= 2);
  }

  // 2. 异常经 submit() 准确传播至 future，不崩溃工作线程
  {
    gs::vid::ThreadPool pool{2, 8};
    auto badFut = pool.submit([]() -> int { throw std::runtime_error("boom-from-worker"); });
    bool caught = false;
    try {
      (void)badFut.get();
    } catch (const std::runtime_error& e) {
      caught = (std::string{e.what()} == "boom-from-worker");
    }
    CHECK(caught);

    // 异常后工作线程仍可正常继续执行后续任务
    auto okFut = pool.submit([] { return 42; });
    CHECK(okFut.get() == 42);
  }

  // 3. 有界队列背压：tryPost 队列满立即拒绝；post 阻塞直至 stop_token 取消或空位释放
  {
    gs::vid::ThreadPool pool{1, 1};
    std::binary_semaphore entered{0};
    std::binary_semaphore releaseWorker{0};

    // 占满唯一工作线程
    CHECK(pool.tryPost([&] {
      entered.release();
      releaseWorker.acquire();
    }));
    entered.acquire();

    // 占满唯一队列槽位（maxQueueSize=1）
    std::atomic<int> queuedRan{0};
    CHECK(pool.tryPost([&] { queuedRan.fetch_add(1); }));

    // 此时队列已满，tryPost 必须立即拒绝
    CHECK(!pool.tryPost([] {}));

    // 阻塞 post 绑定 callerStop：触发取消后必须立刻返回 false 脱困
    std::stop_source callerStop;
    std::jthread canceler([&] {
      std::this_thread::sleep_for(40ms);
      callerStop.request_stop();
    });
    const bool acceptedWhenCancelled = pool.post([] {}, callerStop.get_token());
    CHECK(!acceptedWhenCancelled);

    // 启动另一个阻塞生产者，随后放行工作线程，生产者应成功入队并执行
    std::atomic<bool> producerAccepted{false};
    std::atomic<bool> thirdTaskRan{false};
    std::jthread producer([&] {
      producerAccepted.store(pool.post([&] { thirdTaskRan.store(true); }));
    });
    std::this_thread::sleep_for(30ms);
    releaseWorker.release();
    producer.join();
    pool.shutdown();

    CHECK(producerAccepted.load());
    CHECK(queuedRan.load() == 1);
    CHECK(thirdTaskRan.load());
  }

  // 4. 优雅停机：shutdown() 排空已入队与在途任务后退出，停机后拒绝新任务
  {
    gs::vid::ThreadPool pool{2, 64};
    std::atomic<int> done{0};
    for (int i = 0; i < 20; ++i) {
      CHECK(pool.post([&] {
        std::this_thread::sleep_for(5ms);
        done.fetch_add(1, std::memory_order_relaxed);
      }));
    }
    pool.shutdown();
    CHECK(done.load() == 20);
    CHECK(pool.isStopping());
    CHECK(!pool.tryPost([] {}));
    CHECK(!pool.post([] {}));
  }

  // 5. 并发 shutdown() 线程安全 + 阻塞生产者取消接力唤醒（防 notFullCv_ 丢失唤醒）
  // p1、p2 都阻塞在 post 上；先取消 p1 再放出一个空位：若 notify_one 恰好唤醒的是 p1，p1 放弃入队时必须再 notify 一次，
  // 否则 p2 会永远睡下去（「丢失唤醒」）。断言 p2 最终成功入队并执行。
  {
    gs::vid::ThreadPool pool{1, 1};
    std::binary_semaphore entered{0};
    std::binary_semaphore releaseWorker{0};

    CHECK(pool.tryPost([&] {
      entered.release();
      releaseWorker.acquire();
    }));
    entered.acquire();
    CHECK(pool.tryPost([] {}));  // 填满队列

    std::stop_source cancelSource;
    std::atomic<bool> p1Accepted{true};
    std::atomic<bool> p2Accepted{false};
    std::atomic<bool> p2Ran{false};

    std::jthread p1([&] { p1Accepted.store(pool.post([] {}, cancelSource.get_token())); });
    std::jthread p2([&] { p2Accepted.store(pool.post([&] { p2Ran.store(true); })); });
    std::this_thread::sleep_for(30ms);

    // 先取消 p1，再放行工作线程：即使 p1 拿到 notify_one 也必须接力唤醒 p2
    cancelSource.request_stop();
    releaseWorker.release();
    p1.join();
    p2.join();

    // 多线程并发调用 shutdown() 必须无数据竞争且幂等
    std::jthread s1([&] { pool.shutdown(); });
    std::jthread s2([&] { pool.shutdown(); });
    s1.join();
    s2.join();

    CHECK(!p1Accepted.load());
    CHECK(p2Accepted.load());
    CHECK(p2Ran.load());
  }

  return 0;
}
