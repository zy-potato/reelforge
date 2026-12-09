// Linux 参数化子进程执行器（LEARNING §2）：
// 1. 直接 fork() + execvp(argv)，绝不经过 /bin/sh -c，彻底根除 Shell 命令注入；
// 2. 通过 pipe() + O_CLOEXEC + 非阻塞 poll() 收集有限缓冲输出（上限 64KB 防 OOM）；
// 3. 支持单调时钟超时与 std::stop_token 优雅中断：先 SIGTERM 等待宽限，超时强杀 SIGKILL 并 waitpid() 彻底回收，杜绝僵尸进程。
// 4. VW-1：runProcessAsync 与同步版共用 fork/exec 红线，但等待阶段 co_await IoReactor（管道 + pidfd），
//    挂起期间释放线程池线程；GS_VID_IO_MODE=blocking 时 worker 仍走同步 runProcess（线上免重编回滚）。
#pragma once

#include <chrono>
#include <cstddef>
#include <stop_token>
#include <string>
#include <vector>

#include "coro_task.hpp"

namespace gs::vid {

class IoReactor;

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

// 协程版：语义与 runProcess 完全一致（64KB 截断、timedOut/cancelled/exitCode/termSignal、
// SIGTERM→2s→kill(-pid,SIGKILL) 整组清理、最终必定 waitpid 零僵尸）。
// argv 按值传入：惰性协程的引用参数在首次挂起后可能悬空（C++ Core Guidelines CP.53）。
// 非 Linux 平台退化为同步 runProcess。
[[nodiscard]] Task<ProcessResult> runProcessAsync(IoReactor& reactor,
                                                  ThreadPool& pool,
                                                  std::vector<std::string> argv,
                                                  std::chrono::milliseconds timeout,
                                                  std::stop_token stopToken = {},
                                                  std::size_t maxOutputBytes = 64 * 1024);

namespace detail {
// 测试钩子：强制不用 pidfd，覆盖「pidfd_open 返回 ENOSYS（内核 < 5.3 / seccomp 拦截）」的降级路径
void setPidfdDisabledForTesting(bool disabled) noexcept;
}  // namespace detail

}  // namespace gs::vid
