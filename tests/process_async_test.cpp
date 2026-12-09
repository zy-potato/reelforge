// VW-1 runProcessAsync 单测（仅 Linux）：与同步 runProcess 语义对齐 + 核心指标（1 线程池并发 8 个子进程）。
// 【测试导读】协程版子进程执行器 runProcessAsync（src/process.cpp）的测试，仅 Linux。
// 覆盖：输出与退出码、输出截断、非零退出/被信号杀/exec 失败、超时整组清理（含孙进程）、SIGTERM 被忽略时 2 秒后 SIGKILL、
// 孙进程占管道、stop_token 取消、Reactor 停机时的清理；全部场景分别在「pidfd 模式」与「无 pidfd 降级模式」各跑一遍；
// 最后测核心指标：1 个线程的池并发 8 个子进程，reactor 模式约 0.3 秒、blocking 模式约 2.4 秒。
// 怎么跑：容器的 build/asan 阶段由 ctest 自动执行；或 ctest --test-dir <build> -R process_async_test。
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <fstream>
#include <latch>
#include <optional>
#include <stop_token>
#include <string>
#include <thread>
#include <vector>

#include "coro_task.hpp"
#include "io_reactor.hpp"
#include "process.hpp"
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
using gs::vid::ProcessResult;
using gs::vid::Task;
using gs::vid::ThreadPool;
using Clock = std::chrono::steady_clock;

namespace {

// runAsync：用 syncWait 在测试主线程上同步等待协程版结果，便于逐条断言。
ProcessResult runAsync(IoReactor& reactor, ThreadPool& pool, std::vector<std::string> argv,
                       std::chrono::milliseconds timeout, std::stop_token st = {},
                       std::size_t maxOut = 64 * 1024) {
  return gs::vid::syncWait(gs::vid::runProcessAsync(reactor, pool, std::move(argv), timeout, std::move(st), maxOut));
}

long long msSince(Clock::time_point t0) {
  return std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - t0).count();
}

// noZombies：waitpid(-1, WNOHANG) 返回 -1 且 errno==ECHILD 说明本进程已没有任何未回收的子进程。
bool noZombies() {
  errno = 0;
  return ::waitpid(-1, nullptr, WNOHANG) == -1 && errno == ECHILD;
}

// /proc/<pid>/stat 不存在或状态为 Z（已死、只待 init 回收）即视为已被整组清理
bool processGone(pid_t pid) {
  std::ifstream in("/proc/" + std::to_string(pid) + "/stat");
  if (!in) return true;
  std::string line;
  std::getline(in, line);
  const auto rp = line.rfind(')');
  return rp != std::string::npos && rp + 2 < line.size() && line[rp + 2] == 'Z';
}

// sleeperJob：核心指标用的任务，按模式执行一个 sleep 子进程。
Task<bool> sleeperJob(ThreadPool& pool, IoReactor* reactor, std::string seconds) {
  co_await gs::vid::scheduleOn(pool);
  std::vector<std::string> argv{"/bin/sleep", std::move(seconds)};
  ProcessResult r;
  if (reactor != nullptr) {
    r = co_await gs::vid::runProcessAsync(*reactor, pool, std::move(argv), 10s);
  } else {
    r = gs::vid::runProcess(argv, 10s);
  }
  co_return r.exitCode == 0;
}

// 在 threads 线程的池上并发跑 jobs 个 sleep，返回墙钟毫秒；全部成功才返回非负值
long long concurrentSleeps(bool useReactor, std::size_t threads, int jobs, const char* seconds) {
  ThreadPool pool{threads, 64};
  std::optional<IoReactor> reactor;
  if (useReactor) reactor.emplace();
  std::latch done{jobs};
  std::atomic<int> ok{0};
  const auto t0 = Clock::now();
  for (int i = 0; i < jobs; ++i) {
    gs::vid::spawnTask(sleeperJob(pool, reactor ? &*reactor : nullptr, seconds), [&](bool r) {
      if (r) ok.fetch_add(1);
      done.count_down();
    });
  }
  done.wait();
  const auto elapsed = msSince(t0);
  if (reactor) reactor->stop();
  pool.shutdown();
  return ok.load() == jobs ? elapsed : -1;
}

// runAll：在指定 pidfd 模式下跑场景 1–8，任一失败返回 1。
int runAll(bool pidfdDisabled) {
  gs::vid::detail::setPidfdDisabledForTesting(pidfdDisabled);
  const char* tag = pidfdDisabled ? "fallback" : "pidfd";
  ThreadPool pool{2};
  IoReactor reactor;

  // 1. 正常输出与退出码；参数化 execvp 不经 shell
  {
    const auto r = runAsync(reactor, pool, {"/bin/echo", "hello;$(touch /tmp/nope)"}, 3s);
    CHECK(!r.timedOut && !r.cancelled);
    CHECK(r.exitCode == 0);
    CHECK(r.output.find("hello;$(touch /tmp/nope)") != std::string::npos);
  }

  // 2. 输出超过上限截断（默认 64KB 与自定义上限），且子进程不会因管道写满而卡死
  {
    const auto r = runAsync(reactor, pool, {"/bin/sh", "-c", "head -c 200000 /dev/zero | tr '\\0' a"}, 5s);
    CHECK(r.exitCode == 0);
    CHECK(r.output.size() == 64 * 1024);
    const auto small = runAsync(reactor, pool, {"/bin/sh", "-c", "head -c 5000 /dev/zero | tr '\\0' b"}, 5s, {}, 100);
    CHECK(small.exitCode == 0);
    CHECK(small.output.size() == 100);
  }

  // 3. 非零退出码；被信号杀死时 termSignal；exec 失败 _exit(127)
  {
    const auto r = runAsync(reactor, pool, {"/bin/sh", "-c", "exit 3"}, 3s);
    CHECK(r.exitCode == 3 && r.termSignal == 0);
    const auto k = runAsync(reactor, pool, {"/bin/sh", "-c", "kill -9 $$"}, 3s);
    CHECK(k.termSignal == SIGKILL && k.exitCode == -1);
    const auto missing = runAsync(reactor, pool, {"/nonexistent/binary-vw1"}, 3s);
    CHECK(missing.exitCode == 127);
  }

  // 4. 超时整组清理：sh 带后台孙进程，超时后 SIGTERM 整组；孙进程也被清掉，父进程零僵尸
  // sh 把后台 sleep 的 pid 写进文件后 wait；超时后整组 SIGTERM，断言孙进程也消失了（或只剩僵尸待 init 回收）。
  {
    const auto pidFile = std::string{"/tmp/vw1-grandchild-"} + tag + ".pid";
    const auto t0 = Clock::now();
    const auto r = runAsync(reactor, pool, {"/bin/sh", "-c", "sleep 30 & echo $! > " + pidFile + "; wait"}, 300ms);
    const auto elapsed = msSince(t0);
    CHECK(r.timedOut && !r.cancelled);
    CHECK(r.termSignal != 0);
    CHECK(elapsed >= 300 && elapsed < 3000);
    std::ifstream in(pidFile);
    pid_t grandchild = 0;
    in >> grandchild;
    CHECK(grandchild > 0);
    bool gone = false;
    for (int i = 0; i < 100 && !(gone = processGone(grandchild)); ++i) std::this_thread::sleep_for(10ms);
    CHECK(gone);
    std::remove(pidFile.c_str());
    CHECK(noZombies());
  }

  // 5. SIGTERM 被忽略：2s 宽限后整组 SIGKILL
  {
    const auto t0 = Clock::now();
    const auto r = runAsync(reactor, pool, {"/bin/sh", "-c", "trap '' TERM; sleep 30"}, 100ms);
    const auto elapsed = msSince(t0);
    CHECK(r.timedOut);
    CHECK(r.termSignal == SIGKILL);
    CHECK(elapsed >= 2000 && elapsed < 4000);
    CHECK(noZombies());
  }

  // 6. 子进程退出但孙进程占住管道：不能等孙进程（sleep 10），读完缓冲即整组清理返回
  {
    const auto t0 = Clock::now();
    const auto r = runAsync(reactor, pool, {"/bin/sh", "-c", "sleep 10 & echo done"}, 5s);
    CHECK(r.exitCode == 0);
    CHECK(r.output.find("done") != std::string::npos);
    CHECK(msSince(t0) < 1500);
    CHECK(noZombies());
  }

  // 7. stop_token：运行中取消 → SIGTERM → cancelled；预先取消同样 cancelled
  {
    std::stop_source src;
    std::thread canceller([&src] {
      std::this_thread::sleep_for(100ms);
      src.request_stop();
    });
    const auto t0 = Clock::now();
    const auto r = runAsync(reactor, pool, {"/bin/sleep", "5"}, 10s, src.get_token());
    canceller.join();
    CHECK(r.cancelled && !r.timedOut);
    CHECK(r.termSignal == SIGTERM);
    CHECK(msSince(t0) < 2000);

    std::stop_source pre;
    pre.request_stop();
    const auto p = runAsync(reactor, pool, {"/bin/sleep", "5"}, 10s, pre.get_token());
    CHECK(p.cancelled);
    CHECK(noZombies());
  }

  // 8. Reactor 停机时有在跑的子进程：以 Cancelled 恢复并只做清理（整组 SIGKILL + waitpid），零僵尸
  // runner 线程同步等待一个 30 秒的子进程；150ms 后停 Reactor，协程应以 Cancelled 恢复并 SIGKILL 子进程，1 秒内返回。
  {
    ThreadPool localPool{1};
    std::optional<IoReactor> localReactor;
    localReactor.emplace();
    ProcessResult got;
    std::atomic<bool> finished{false};
    std::thread runner([&] {
      got = gs::vid::syncWait(gs::vid::runProcessAsync(*localReactor, localPool, {"/bin/sleep", "30"}, 60s));
      finished.store(true);
    });
    std::this_thread::sleep_for(150ms);
    CHECK(!finished.load());
    const auto t0 = Clock::now();
    localReactor->stop();
    runner.join();
    CHECK(got.cancelled);
    CHECK(got.termSignal == SIGKILL);
    CHECK(msSince(t0) < 1000);
    localPool.shutdown();
    CHECK(noZombies());
  }

  std::fprintf(stderr, "[process_async_test] %s mode passed\n", tag);
  return 0;
}

}  // namespace

// main：忽略 SIGPIPE → 先 pidfd 模式、再降级模式各跑一遍 runAll → 跑核心指标对比。
int main() {
  ::signal(SIGPIPE, SIG_IGN);
  if (const int rc = runAll(false); rc != 0) return rc;
  if (const int rc = runAll(true); rc != 0) return rc;
  gs::vid::detail::setPidfdDisabledForTesting(false);

  // 9. 核心指标：1 线程池并发 8 个 sleep 0.3。reactor 挂起释放线程 ≈ 0.3s；blocking 串行 ≈ 2.4s
  const long long reactor1 = concurrentSleeps(true, 1, 8, "0.3");
  const long long blocking1 = concurrentSleeps(false, 1, 8, "0.3");
  std::fprintf(stderr, "[process_async_test] 1 thread x 8 sleep(0.3): reactor=%lldms blocking=%lldms\n", reactor1,
               blocking1);
  CHECK(reactor1 >= 0 && blocking1 >= 0);
  CHECK(reactor1 < 900);
  CHECK(blocking1 >= 2000);  // 对照组：阻塞模式必然串行，证明用例确实测到了线程释放
  CHECK(noZombies());

  std::fprintf(stderr, "[process_async_test] all passed\n");
  return 0;
}
