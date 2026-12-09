// 手写 C++20 有界线程池（LEARNING §2）：
// 1. std::jthread + std::stop_token + std::condition_variable_any 实现可中断阻塞等待与自动汇合，严禁 detach；
// 2. 有界任务队列（maxQueueSize）提供双重背压：tryPost 非阻塞拒绝、post 阻塞等待直至有空位或停机/取消，
//    防止上游突发流量无限制撑爆容器内存；
// 3. shutdown() 默认优雅排空已入队任务后再退出工作线程，析构严格按声明逆序先 join 线程再销毁同步原语，零悬空引用。
//
// 【文件导读】
// 解决什么问题：worker 需要固定数量的工作线程来跑重活（下载、隐私审计、上传、恢复协程），并且在上游突发时不能无限排队。
// 整体位置：上游是 coro_task.hpp 的 scheduleOn / io_reactor.cpp 的 dispatch / worker.cpp 主循环（都调用 post/tryPost）；
// 下游只有标准库线程与同步原语。
// 主要成员：构造/析构，post（阻塞背压投递）、tryPost（非阻塞投递）、submit（带 future 返回值）、shutdown（优雅停机），
// pendingCount / isStopping（诊断），workerLoop（工作线程主循环，见 thread_pool.cpp）。
// 建议阅读顺序：本头文件成员说明 → thread_pool.cpp 的 post → workerLoop → shutdown。
// 本文件第一次出现的标准库设施：
// - std::jthread（C++20）：析构时自动 request_stop() + join() 的线程；构造时若可调用对象第一个参数是 std::stop_token，
//   就把线程内部 stop_source 的 token 传进去，用于「请求线程停下」的协作式取消。
// - std::stop_token / std::stop_source：前者是只读的「是否已请求停止」观察端，后者是发出请求的一端（request_stop）。
// - std::condition_variable_any：可配合任意锁使用的条件变量；C++20 新增 wait(lock, stop_token, pred) 重载，
//   在 pred 为真或 stop_token 被请求停止时返回，避免线程在停机时永远睡在条件变量上。
// - std::packaged_task + std::future：把一个函数包装成「执行后把返回值/异常存进共享状态」的任务，future.get() 取出结果或重抛异常。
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

// ThreadPool：固定大小、有界队列的线程池。
// 所有权：worker.cpp 在 run() 中创建（栈对象），析构时 shutdown 并 join 全部线程；不可拷贝、不可移动（线程捕获了 this）。
// 线程安全：所有公开方法都可被多线程并发调用。mu_ 保护 queue_ 与 stopping_；shutdownMu_ 串行化 shutdown 调用并保护 workers_ 的遍历。
class ThreadPool {
 public:
  // 构造：numThreads 至少为 1；maxQueueSize 为 0 时取 max(16, 线程数 × 16)。构造函数内立即启动全部工作线程。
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
  // submit：投递并返回 std::future。任务被包在 shared_ptr<packaged_task> 里，因为 std::function 要求可拷贝，而 packaged_task 只可移动。
  // 被拒绝（停机/取消）时抛 runtime_error。返回的 future 在任务执行后可取值；任务抛异常时 future.get() 重抛。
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
  // workerLoop：每个工作线程执行的循环，st 来自 jthread。
  void workerLoop(std::stop_token st);

  // numThreads_/maxQueueSize_：构造后不再改变；mu_：保护队列与 stopping_；shutdownMu_：串行化 shutdown；
  // notEmptyCv_：队列「变非空/停机」时通知消费者；notFullCv_：队列「出现空位/停机」时通知阻塞的生产者；
  // queue_：待执行任务（FIFO）；stopping_：是否已开始停机（之后拒绝新任务）。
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
