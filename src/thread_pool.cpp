// 【文件导读】ThreadPool 的实现（整体设计与标准库设施解释见 thread_pool.hpp）。
// 阅读顺序：构造 → post / tryPost（生产者）→ workerLoop（消费者）→ shutdown（停机排空）。
#include "thread_pool.hpp"

#include <algorithm>

namespace gs::vid {

// 构造（调用者线程）：确定线程数与队列上限，逐个创建 jthread；lambda 接收 jthread 传入的 stop_token 并进入 workerLoop。
ThreadPool::ThreadPool(std::size_t numThreads, std::size_t maxQueueSize)
    : numThreads_{std::max<std::size_t>(1, numThreads)},
      maxQueueSize_{maxQueueSize == 0 ? std::max<std::size_t>(16, numThreads_ * 16) : maxQueueSize} {
  workers_.reserve(numThreads_);
  for (std::size_t i = 0; i < numThreads_; ++i) {
    workers_.emplace_back([this](std::stop_token st) { workerLoop(st); });
  }
}

// 析构：确保停机与 join；之后成员按声明逆序销毁（workers_ 最先，已为空）。
ThreadPool::~ThreadPool() { shutdown(); }

// post：阻塞式投递，运行在调用者线程。返回 true = 已入队；false = 停机中或 callerStop 已触发（任务未入队，调用方自行处理）。
// ① 空任务直接拒绝；② 持锁等待「停机 或 队列有空位」（callerStop 触发也会返回）；
// ③ 停机/被取消 → 返回 false（必要时接力唤醒其他生产者）；④ 入队，解锁后唤醒一个消费者。
// 先解锁再 notify：被唤醒的线程不必立刻又阻塞在锁上。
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

// tryPost：非阻塞投递，队列满或停机时立即返回 false。IoReactor::dispatch 优先用它，避免 Reactor 线程被阻塞。
bool ThreadPool::tryPost(std::function<void()> task) {
  if (!task) return false;
  std::unique_lock lock{mu_};
  if (stopping_ || queue_.size() >= maxQueueSize_) return false;
  queue_.push_back(std::move(task));
  lock.unlock();
  notEmptyCv_.notify_one();
  return true;
}

// shutdown：可重复、可并发调用。
// ① 持 shutdownMu_ 串行化；② 置 stopping_（之后 post/tryPost 都返回 false）；③ 唤醒所有消费者与生产者；
// ④ join 全部线程：工作线程会先把队列里剩下的任务执行完才退出（优雅排空），所以 shutdown 可能阻塞较久。
// 注意：不能在工作线程内部调用 shutdown（会 join 自己导致异常/死锁）。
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

// pendingCount / isStopping：持锁读取的诊断接口。
std::size_t ThreadPool::pendingCount() const {
  std::lock_guard lock{mu_};
  return queue_.size();
}

bool ThreadPool::isStopping() const noexcept {
  std::lock_guard lock{mu_};
  return stopping_;
}

// workerLoop：工作线程主循环。
// ① 持锁等待「停机 或 队列非空」（jthread 被 request_stop 也会返回）；
// ② 队列为空：已停机/被要求停止则退出线程，否则（虚假唤醒）继续等待；
// ③ 取出队首任务，解锁后通知一个可能阻塞的生产者（队列出现空位）；
// ④ 在锁外执行任务，吞掉任务抛出的异常（线程边界上不能让异常逃逸，否则 std::terminate）。
// 停机时只要队列非空就继续执行，直到排空才退出。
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
