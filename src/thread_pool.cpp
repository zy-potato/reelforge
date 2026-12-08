#include "thread_pool.hpp"

#include <algorithm>

namespace gs::vid {

ThreadPool::ThreadPool(std::size_t numThreads, std::size_t maxQueueSize)
    : numThreads_{std::max<std::size_t>(1, numThreads)},
      maxQueueSize_{maxQueueSize == 0 ? std::max<std::size_t>(16, numThreads_ * 16) : maxQueueSize} {
  workers_.reserve(numThreads_);
  for (std::size_t i = 0; i < numThreads_; ++i) {
    workers_.emplace_back([this](std::stop_token st) { workerLoop(st); });
  }
}

ThreadPool::~ThreadPool() { shutdown(); }

bool ThreadPool::post(std::function<void()> task, std::stop_token callerStop) {
  if (!task) return false;
  std::unique_lock lock{mu_};
  // 使用 condition_variable_any::wait 绑定调用方 stop_token，确保停机或取消时阻塞生产者能即时脱困
  notFullCv_.wait(lock, callerStop, [this] { return stopping_ || queue_.size() < maxQueueSize_; });
  if (stopping_ || callerStop.stop_requested()) {
    // 若因调用方取消而放弃入队且队列仍有空位，接力唤醒其他可能阻塞在 notFullCv_ 的生产者，防丢失唤醒
    const bool relayWake = !stopping_ && callerStop.stop_requested() && queue_.size() < maxQueueSize_;
    lock.unlock();
    if (relayWake) notFullCv_.notify_one();
    return false;
  }
  queue_.push_back(std::move(task));
  lock.unlock();
  notEmptyCv_.notify_one();
  return true;
}

bool ThreadPool::tryPost(std::function<void()> task) {
  if (!task) return false;
  std::unique_lock lock{mu_};
  if (stopping_ || queue_.size() >= maxQueueSize_) return false;
  queue_.push_back(std::move(task));
  lock.unlock();
  notEmptyCv_.notify_one();
  return true;
}

void ThreadPool::shutdown() noexcept {
  // 用独立 shutdownMu_ 串行化并发 shutdown() 调用：既消除对 workers_ 的数据竞争，
  // 又确保所有并发调用者在全部工作线程真正 join 完成后才返回。
  std::lock_guard shutdownLock{shutdownMu_};
  {
    std::lock_guard lock{mu_};
    if (!stopping_) {
      stopping_ = true;
    }
  }
  notEmptyCv_.notify_all();
  notFullCv_.notify_all();
  // 依次汇合全部工作线程（每条线程排空队列后自行退出），严禁 detach 或悬空引用
  for (auto& w : workers_) {
    if (w.joinable()) w.join();
  }
  workers_.clear();
}

std::size_t ThreadPool::pendingCount() const {
  std::lock_guard lock{mu_};
  return queue_.size();
}

bool ThreadPool::isStopping() const noexcept {
  std::lock_guard lock{mu_};
  return stopping_;
}

void ThreadPool::workerLoop(std::stop_token st) {
  for (;;) {
    std::function<void()> task;
    {
      std::unique_lock lock{mu_};
      // 只要队列非空就优先消费完已入队任务，实现优雅排空；队列空且已停机才退出
      notEmptyCv_.wait(lock, st, [this] { return stopping_ || !queue_.empty(); });
      if (queue_.empty()) {
        if (stopping_ || st.stop_requested()) return;
        continue;
      }
      task = std::move(queue_.front());
      queue_.pop_front();
    }
    notFullCv_.notify_one();
    try {
      task();
    } catch (...) {
      // 裸 post() 任务的未捕获异常在工作线程边界吸收，防止触发 std::terminate；
      // submit() 任务已由 std::packaged_task 捕获异常并透传给调用方 future。
    }
  }
}

}  // namespace gs::vid
