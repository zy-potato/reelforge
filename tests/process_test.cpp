#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <stop_token>

#include "process.hpp"

#define CHECK(expr)                                                          \
  do {                                                                       \
    if (!(expr)) {                                                           \
      std::fprintf(stderr, "CHECK failed: %s (%s:%d)\n", #expr, __FILE__, __LINE__); \
      return 1;                                                              \
    }                                                                        \
  } while (false)

int main() {
  // 1. 参数化 execvp 不经过 shell，元字符原样输出
  const auto echoRes = gs::vid::runProcess({"/bin/echo", "hello;$(touch /tmp/nope)"},
                                           std::chrono::seconds(3));
  CHECK(!echoRes.timedOut);
  CHECK(echoRes.exitCode == 0);
  CHECK(echoRes.output.find("hello;$(touch /tmp/nope)") != std::string::npos);

  // 2. 超时触发 SIGTERM/SIGKILL 并 waitpid 回收
  const auto timeoutRes = gs::vid::runProcess({"/bin/sleep", "5"}, std::chrono::milliseconds(150));
  CHECK(timeoutRes.timedOut);
  CHECK(timeoutRes.termSignal != 0);

  // 3. stop_token 取消立即中断
  std::stop_source src;
  src.request_stop();
  const auto cancelRes =
      gs::vid::runProcess({"/bin/sleep", "5"}, std::chrono::seconds(5), src.get_token());
  CHECK(cancelRes.cancelled);

  // 4. 子进程派生后台孙进程继承管道写端并立即退出时，不得永久阻塞在 poll()
  const auto t0 = std::chrono::steady_clock::now();
  const auto bgRes = gs::vid::runProcess({"/bin/sh", "-c", "sleep 10 & echo done"}, std::chrono::seconds(2));
  const auto elapsedMs =
      std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();
  CHECK(bgRes.exitCode == 0);
  CHECK(bgRes.output.find("done") != std::string::npos);
  CHECK(elapsedMs < 1500);

  return 0;
}
