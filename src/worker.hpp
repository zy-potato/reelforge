#pragma once

#include <stop_token>

#include "config.hpp"

namespace gs::vid {

class VideoWorker {
 public:
  explicit VideoWorker(WorkerConfig cfg);

  int run(std::stop_token stopToken);

 private:
  WorkerConfig cfg_;
};

[[nodiscard]] int runWorkerHealthcheck(const WorkerConfig& cfg);

}  // namespace gs::vid
