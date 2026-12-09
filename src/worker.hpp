// 【文件导读】Worker 对外只暴露两个入口，供 main.cpp 调用：
// - VideoWorker::run：长期运行的消费主循环（实现与整体数据流见 worker.cpp 文件导读）；
// - runWorkerHealthcheck：容器健康检查子命令，检查心跳键是否新鲜。
#pragma once

#include <stop_token>

#include "config.hpp"

namespace gs::vid {

// VideoWorker：持有一份配置副本；run() 内部创建全部并发基础设施（线程池、Reactor、结果发送器等），
// 它们的生命周期都限定在 run() 调用期间。main.cpp 在主线程构造并调用 run()。
class VideoWorker {
 public:
  explicit VideoWorker(WorkerConfig cfg);

  // run：阻塞直到 stopToken 被请求停止（SIGTERM/SIGINT），然后优雅停机（等在途任务结束、冲刷结果）并返回 0。
  int run(std::stop_token stopToken);

 private:
  WorkerConfig cfg_;
};

// runWorkerHealthcheck：读取 Redis 心跳键，30 秒内有刷新返回 0（健康），否则或出错返回 1。
[[nodiscard]] int runWorkerHealthcheck(const WorkerConfig& cfg);

}  // namespace gs::vid
