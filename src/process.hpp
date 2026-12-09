// Linux 参数化子进程执行器（LEARNING §2）：
// 1. 直接 fork() + execvp(argv)，绝不经过 /bin/sh -c，彻底根除 Shell 命令注入；
// 2. 通过 pipe() + O_CLOEXEC + 非阻塞 poll() 收集有限缓冲输出（上限 64KB 防 OOM）；
// 3. 支持单调时钟超时与 std::stop_token 优雅中断：先 SIGTERM 等待宽限，超时强杀 SIGKILL 并 waitpid() 彻底回收，杜绝僵尸进程。
// 4. VW-1：runProcessAsync 与同步版共用 fork/exec 红线，但等待阶段 co_await IoReactor（管道 + pidfd），
//    挂起期间释放线程池线程；GS_VID_IO_MODE=blocking 时 worker 仍走同步 runProcess（线上免重编回滚）。
//
// 【文件导读】
// 解决什么问题：worker 需要安全地调用外部程序 ffmpeg/ffprobe（参数来自用户上传文件的路径与探测结果），
// 要求无 Shell 注入、输出有上限、可超时、可取消、绝不留下僵尸/孤儿进程。
// 整体位置：上游是 worker.cpp（探测、转码、截封面三处调用）；参数由 ffmpeg_cmd.cpp 构造；
// 协程版下游依赖 io_reactor.hpp（等待管道与 pidfd）与 thread_pool.hpp（恢复线程）。
// 主要类型/函数：
// - ProcessResult：子进程运行结果
// - runProcess：同步版，在当前线程用 poll() 轮询等待（GS_VID_IO_MODE=blocking 或非 Linux 时使用）
// - runProcessAsync：协程版，等待期间挂起、不占线程（GS_VID_IO_MODE=reactor，Linux 默认）
// - detail::setPidfdDisabledForTesting：测试钩子
// 建议阅读顺序：process.cpp 的 spawnChild → runProcess → runProcessAsync。
#pragma once

#include <chrono>
#include <cstddef>
#include <stop_token>
#include <string>
#include <vector>

#include "coro_task.hpp"

namespace gs::vid {

class IoReactor;

// ProcessResult：exitCode = 正常退出码（-1 表示未正常退出或根本没启动）；termSignal = 被哪个信号杀死（0 表示不是）；
// timedOut / cancelled：是否因超时 / stop_token 取消而被我们主动终止；
// output：合并的 stdout+stderr（最多 maxOutputBytes 字节，超出部分读走丢弃）；启动失败时为 "pipe failed"/"fork failed"。
struct ProcessResult {
  int exitCode = -1;
  int termSignal = 0;
  bool timedOut = false;
  bool cancelled = false;
  std::string output;
};

// runProcess：argv[0] 为程序名（按 PATH 查找），其余为参数，每个元素原样作为一个参数传给程序；
// timeout：从启动开始计时的总时限；stopToken：外部取消；maxOutputBytes：输出截断上限。
// 运行线程：调用者线程（阻塞直到子进程被回收）。不抛异常（除内存分配失败）。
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
