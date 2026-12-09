// 【测试导读】process_test：同步子进程执行器 runProcess（src/process.cpp）的行为测试。
// 覆盖：① 参数不经 Shell 解析（防注入）；② 超时后发信号终止并回收；③ stop_token 预先取消；
// ④ 子进程退出但后台孙进程仍占着管道写端时，不会一直阻塞。
// 怎么跑：本机 cmake -S server/video-worker -B build -DGS_BUILD_WORKER=OFF && cmake --build build && ctest --test-dir build -R process_test（Docker 的 build/asan 阶段也会自动跑）。
// 测试风格：本目录所有测试都是独立的 main 程序 + 自定义 CHECK 宏（失败打印位置并 return 1），不依赖测试框架。
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <stop_token>

#include "process.hpp"

// CHECK：条件不成立时打印表达式与行号并让 main 返回 1（ctest 视为失败）。do { ... } while (false) 让宏可以像普通语句一样跟分号使用。
#define CHECK(expr)                                                          \
  do {                                                                       \
    if (!(expr)) {                                                           \
      std::fprintf(stderr, "CHECK failed: %s (%s:%d)\n", #expr, __FILE__, __LINE__); \
      return 1;                                                              \
    }                                                                        \
  } while (false)

int main() {
  // 1. 参数化 execvp 不经过 shell，元字符原样输出
  // 参数里的 ; 和 $( ) 若经过 Shell 会被执行；这里断言 echo 原样输出了它们，证明没有经过 Shell。
  const auto echoRes = gs::vid::runProcess({"/bin/echo", "hello;$(touch /tmp/nope)"},
                                           std::chrono::seconds(3));
  CHECK(!echoRes.timedOut);
  CHECK(echoRes.exitCode == 0);
  CHECK(echoRes.output.find("hello;$(touch /tmp/nope)") != std::string::npos);

  // 2. 超时触发 SIGTERM/SIGKILL 并 waitpid 回收
  // sleep 5 配 150ms 超时：必然超时，且退出状态应为「被信号终止」。
  const auto timeoutRes = gs::vid::runProcess({"/bin/sleep", "5"}, std::chrono::milliseconds(150));
  CHECK(timeoutRes.timedOut);
  CHECK(timeoutRes.termSignal != 0);

  // 3. stop_token 取消立即中断
  // stop_source 在调用前就 request_stop，runProcess 第一轮循环即发 SIGTERM 并标记 cancelled。
  std::stop_source src;
  src.request_stop();
  const auto cancelRes =
      gs::vid::runProcess({"/bin/sleep", "5"}, std::chrono::seconds(5), src.get_token());
  CHECK(cancelRes.cancelled);

  // 4. 子进程派生后台孙进程继承管道写端并立即退出时，不得永久阻塞在 poll()
  // sh 先后台启动 sleep 10（继承了管道写端）再立刻退出：若只等管道 EOF 会卡 10 秒；断言 1.5 秒内返回。
  const auto t0 = std::chrono::steady_clock::now();
  const auto bgRes = gs::vid::runProcess({"/bin/sh", "-c", "sleep 10 & echo done"}, std::chrono::seconds(2));
  const auto elapsedMs =
      std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();
  CHECK(bgRes.exitCode == 0);
  CHECK(bgRes.output.find("done") != std::string::npos);
  CHECK(elapsedMs < 1500);

  return 0;
}
