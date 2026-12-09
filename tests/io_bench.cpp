// VW-1 基准（不进 ctest）：io_bench <reactor|blocking> <threads> <jobs> [seconds]
// 在 threads 线程的池上并发跑 jobs 个 `sleep seconds`，打印墙钟耗时；配合 `strace -c -f` 对比空转唤醒次数。
// 【基准导读】io_bench（仅 Linux，不进 ctest）：对比两种子进程等待模式的吞吐。
// 用法：io_bench reactor 1 8 0.3 与 io_bench blocking 1 8 0.3；reactor 模式下 8 个 sleep 应约 0.3 秒全部完成，
// blocking 模式因每个线程被一个子进程占住而串行，约 2.4 秒。可配合 strace -c -f 观察系统调用次数。
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <latch>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "coro_task.hpp"
#include "io_reactor.hpp"
#include "process.hpp"
#include "thread_pool.hpp"

using namespace std::chrono_literals;

namespace {

// job：一个基准任务。先切到线程池，再按模式执行 sleep 子进程；返回子进程是否正常退出。
gs::vid::Task<bool> job(gs::vid::ThreadPool& pool, gs::vid::IoReactor* reactor, std::string seconds) {
  co_await gs::vid::scheduleOn(pool);
  std::vector<std::string> argv{"/bin/sleep", std::move(seconds)};
  gs::vid::ProcessResult r;
  if (reactor != nullptr) {
    r = co_await gs::vid::runProcessAsync(*reactor, pool, std::move(argv), 60s);
  } else {
    r = gs::vid::runProcess(argv, 60s);
  }
  co_return r.exitCode == 0;
}

}  // namespace

// main：解析参数 → 创建线程池（队列容量 256）与可选的 Reactor → spawnTask 发出全部任务 →
// 用 std::latch（C++20 一次性倒计数门闩）等待全部完成 → 打印耗时 → 先停 Reactor 再关线程池。
int main(int argc, char** argv) {
  if (argc < 4) {
    std::fprintf(stderr, "usage: io_bench <reactor|blocking> <threads> <jobs> [seconds]\n");
    return 2;
  }
  const bool useReactor = std::string_view{argv[1]} == "reactor";
  const auto threads = static_cast<std::size_t>(std::atoi(argv[2]));
  const int jobs = std::atoi(argv[3]);
  const std::string seconds = argc > 4 ? argv[4] : "0.3";

  gs::vid::ThreadPool pool{threads, 256};
  std::optional<gs::vid::IoReactor> reactor;
  if (useReactor) reactor.emplace();
  std::latch done{jobs};
  std::atomic<int> ok{0};
  const auto t0 = std::chrono::steady_clock::now();
  for (int i = 0; i < jobs; ++i) {
    gs::vid::spawnTask(job(pool, reactor ? &*reactor : nullptr, seconds), [&](bool r) {
      if (r) ok.fetch_add(1);
      done.count_down();
    });
  }
  done.wait();
  const auto ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
  if (reactor) reactor->stop();
  pool.shutdown();
  std::printf("mode=%s threads=%zu jobs=%d sleep=%ss wall_ms=%.1f ok=%d\n", argv[1], threads, jobs, seconds.c_str(), ms,
              ok.load());
  return ok.load() == jobs ? 0 : 1;
}
