// 手写 C++20 有界线程池（LEARNING §2）：
// 1. std::jthread + std::stop_token + std::condition_variable_any 实现可中断阻塞等待与自动汇合，严禁 detach；
// 2. 有界任务队列（maxQueueSize）提供双重背压：tryPost 非阻塞拒绝、post 阻塞等待直至有空位或停机/取消，
//    防止上游突发流量无限制撑爆容器内存；
// 3. shutdown() 默认优雅排空已入队任务后再退出工作线程，析构严格按声明逆序先 join 线程再销毁同步原语，零悬空引用。
#pragma once

#include <condition_variable>
#include <cstddef>
#include <deque>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <stop_token>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

namespace gs::vid {

class ThreadPool {
 public:
  explicit ThreadPool(std::size_t numThreads, std::size_t maxQueueSize = 0);
  ~ThreadPool();

  ThreadPool(const ThreadPool&) = delete;
  ThreadPool& operator=(const ThreadPool&) = delete;
  ThreadPool(ThreadPool&&) = delete;
  ThreadPool& operator=(ThreadPool&&) = delete;

  // 阻塞式背压投递：队列满时挂起在 notFullCv_，直至出现空位、线程池关闭或 callerStop 触发；
  // 返回 false 表示拒绝接收（停机中或调用方已取消），绝不静默丢任务或无限堆积内存。
  [[nodiscard]] bool post(std::function<void()> task, std::stop_token callerStop = {});

  // 非阻塞式投递：队列满或停机中立即返回 false，便于调用方走快速失败/降级分支。
  [[nodiscard]] bool tryPost(std::function<void()> task);

  // 带返回值与异常传播的任务提交：底层使用 std::packaged_task，将工作线程异常安全转发至 std::future。
  template <class F>
  [[nodiscard]] auto submit(F&& fn, std::stop_token callerStop = {}) -> std::future<std::invoke_result_t<F>> {
    using R = std::invoke_result_t<F>;
    auto pkg = std::make_shared<std::packaged_task<R()>>(std::forward<F>(fn));
    std::future<R> fut = pkg->get_future();
    const bool accepted = post([p = std::move(pkg)]() mutable { (*p)(); }, callerStop);
    if (!accepted) {
      throw std::runtime_error("ThreadPool rejected task: shutting down or cancelled");
    }
    return fut;
  }

  // 优雅停机：停止接收新任务，唤醒所有阻塞生产者并返回 false，等待已入队和在途任务排空后汇合全部工作线程。
  void shutdown() noexcept;

  [[nodiscard]] std::size_t threadCount() const noexcept { return numThreads_; }
  [[nodiscard]] std::size_t maxQueueSize() const noexcept { return maxQueueSize_; }
  [[nodiscard]] std::size_t pendingCount() const;
  [[nodiscard]] bool isStopping() const noexcept;

 private:
  void workerLoop(std::stop_token st);

  std::size_t numThreads_;
  std::size_t maxQueueSize_;
  mutable std::mutex mu_;
  std::mutex shutdownMu_;
  std::condition_variable_any notEmptyCv_;
  std::condition_variable_any notFullCv_;
  std::deque<std::function<void()>> queue_;
  bool stopping_ = false;
  // workers_ 声明在最后，保证析构时先汇合全部 std::jthread，再销毁互斥锁、条件变量与队列
  std::vector<std::jthread> workers_;
};

}  // namespace gs::vid
