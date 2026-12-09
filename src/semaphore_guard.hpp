// 可中断 RAII 信号量守卫（LEARNING §2）：
// 使用 C++20 std::counting_semaphore::try_acquire_for 短周期轮询配合 std::stop_token，
// 保证等待重度转码槽位（GS_VID_MAX_TRANSCODE）期间收到 SIGTERM/SIGINT 时能毫秒级退出而不死等，
// 离开作用域自动 release()，异常/早退零槽位泄漏。
//
// 【文件导读】
// 解决什么问题：软件转码（libx264）非常吃 CPU，需要限制同时转码的数量（GS_VID_MAX_TRANSCODE），
// 但等待名额时又不能对 SIGTERM 无动于衷。本文件提供「可被 stop_token 打断的获取」+「离开作用域自动归还」。
// 整体位置：worker.cpp 的转码慢通道调用 acquireSemaphoreInterruptible；下游是 std::counting_semaphore。
// 主要类型/函数：ScopedSemaphorePermit（RAII 许可证）、acquireSemaphoreInterruptible（轮询获取）。
// std::counting_semaphore<N>（首次出现）：计数信号量，acquire() 计数减一（为 0 时阻塞），release() 加一；
// try_acquire_for(d) 最多阻塞 d 时长，拿到返回 true。模板参数 LeastMaxValue 是计数上限的下界，供实现选择底层类型。
#pragma once

#include <chrono>
#include <semaphore>
#include <stop_token>

namespace gs::vid {

template <std::ptrdiff_t LeastMaxValue>
// ScopedSemaphorePermit：一个已获取的信号量名额（或空）。
// 所有权：独占（禁拷贝、可移动）；析构或 release() 时归还名额，移动后源对象变空，保证名额只归还一次。
// 不拥有信号量本身：信号量必须活得比许可证久（worker 中信号量是 run() 的局部变量，覆盖全部任务）。
// 线程安全：单个许可证不应被多线程同时操作；信号量本身线程安全。
class ScopedSemaphorePermit {
 public:
  ScopedSemaphorePermit() noexcept = default;
  explicit ScopedSemaphorePermit(std::counting_semaphore<LeastMaxValue>& sem) noexcept : sem_{&sem} {}

  ~ScopedSemaphorePermit() { release(); }

  ScopedSemaphorePermit(const ScopedSemaphorePermit&) = delete;
  ScopedSemaphorePermit& operator=(const ScopedSemaphorePermit&) = delete;

  ScopedSemaphorePermit(ScopedSemaphorePermit&& other) noexcept : sem_{other.sem_} { other.sem_ = nullptr; }
  ScopedSemaphorePermit& operator=(ScopedSemaphorePermit&& other) noexcept {
    if (this != &other) {
      release();
      sem_ = other.sem_;
      other.sem_ = nullptr;
    }
    return *this;
  }

  // acquired / operator bool：是否真的持有名额（获取被打断时返回空许可证）。
  [[nodiscard]] bool acquired() const noexcept { return sem_ != nullptr; }
  [[nodiscard]] explicit operator bool() const noexcept { return acquired(); }

  // release：提前归还名额（例如转码结束后立即释放，不必等到函数返回）。重复调用无副作用。
  void release() noexcept {
    if (sem_) {
      sem_->release();
      sem_ = nullptr;
    }
  }

 private:
  std::counting_semaphore<LeastMaxValue>* sem_ = nullptr;
};

template <std::ptrdiff_t LeastMaxValue>
// acquireSemaphoreInterruptible：循环以 pollSlice（默认 50ms）为周期 try_acquire_for，每轮检查 stopToken。
// 返回持有名额的许可证；若期间收到停止请求则返回空许可证。
// 拿到名额后若发现恰好已请求停止，立刻归还并返回空，避免停机期间还开始新的转码。
// 运行线程：调用方线程（会阻塞最多一个 pollSlice 的粒度）。
[[nodiscard]] ScopedSemaphorePermit<LeastMaxValue> acquireSemaphoreInterruptible(
    std::counting_semaphore<LeastMaxValue>& sem,
    std::stop_token stopToken,
    std::chrono::milliseconds pollSlice = std::chrono::milliseconds{50}) {
  while (!stopToken.stop_requested()) {
    if (sem.try_acquire_for(pollSlice)) {
      if (stopToken.stop_requested()) {
        sem.release();
        return {};
      }
      return ScopedSemaphorePermit<LeastMaxValue>{sem};
    }
  }
  return {};
}

}  // namespace gs::vid
