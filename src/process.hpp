// Linux 参数化子进程执行器（LEARNING §2）：
// 1. 直接 fork() + execvp(argv)，绝不经过 /bin/sh -c，彻底根除 Shell 命令注入；
// 2. 通过 pipe() + O_CLOEXEC + 非阻塞 poll() 收集有限缓冲输出（上限 64KB 防 OOM）；
// 3. 支持单调时钟超时与 std::stop_token 优雅中断：先 SIGTERM 等待宽限，超时强杀 SIGKILL 并 waitpid() 彻底回收，杜绝僵尸进程。
#pragma once

#include <chrono>
#include <cstddef>
#include <stop_token>
#include <string>
#include <vector>

namespace gs::vid {

struct ProcessResult {
  int exitCode = -1;
  int termSignal = 0;
  bool timedOut = false;
  bool cancelled = false;
  std::string output;
};

[[nodiscard]] ProcessResult runProcess(const std::vector<std::string>& argv,
                                       std::chrono::milliseconds timeout,
                                       std::stop_token stopToken = {},
                                       std::size_t maxOutputBytes = 64 * 1024);

}  // namespace gs::vid
