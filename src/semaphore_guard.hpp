// 可中断 RAII 信号量守卫（LEARNING §2）：
// 使用 C++20 std::counting_semaphore::try_acquire_for 短周期轮询配合 std::stop_token，
// 保证等待重度转码槽位（GS_VID_MAX_TRANSCODE）期间收到 SIGTERM/SIGINT 时能毫秒级退出而不死等，
// 离开作用域自动 release()，异常/早退零槽位泄漏。
#pragma once

#include <chrono>
#include <semaphore>
#include <stop_token>

namespace gs::vid {

template <std::ptrdiff_t LeastMaxValue>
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

  [[nodiscard]] bool acquired() const noexcept { return sem_ != nullptr; }
  [[nodiscard]] explicit operator bool() const noexcept { return acquired(); }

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
