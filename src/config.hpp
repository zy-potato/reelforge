#pragma once

#include <cstdint>
#include <string>

namespace gs::vid {

struct WorkerConfig {
  std::string redisUrl = "redis://redis:6379/0";
  std::string streamPrefix = "gs:vid";
  std::string groupName = "vid-workers";
  std::string consumerName = "worker-1";
  std::string s3Endpoint = "http://rustfs:9000";
  std::string s3Bucket = "gs-media";
  std::string s3Region = "us-east-1";
  std::string s3AccessKey = "gravityslice";
  std::string s3SecretKey = "gravityslice123";
  // V1.3-2：本机 RustFS/R2 用 path-style (true)；阿里云 OSS / 腾讯云 COS 用 virtual-hosted style (false)
  bool s3ForcePathStyle = true;
  std::string workDir = "/tmp/gs-vid";
  int ffmpegThreads = 1;
  std::int64_t maxBytes = 50LL * 1024 * 1024;
  std::int64_t maxDurationMs = 61'000;
  int timeoutSec = 120;
};

[[nodiscard]] WorkerConfig loadConfigFromEnv();
[[nodiscard]] std::string heartbeatKey(const WorkerConfig& cfg);
[[nodiscard]] std::string jobsStream(const WorkerConfig& cfg);
[[nodiscard]] std::string resultsStream(const WorkerConfig& cfg);

}  // namespace gs::vid
