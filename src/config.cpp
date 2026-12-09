#include "config.hpp"

#include <unistd.h>

#include <cstdlib>
#include <string_view>

namespace gs::vid {
namespace {

std::string envStr(const char* name, std::string_view fallback) {
  const char* raw = std::getenv(name);
  if (!raw || raw[0] == '\0') return std::string{fallback};
  return std::string{raw};
}

std::int64_t envI64(const char* name, std::int64_t fallback, std::int64_t minVal, std::int64_t maxVal) {
  const char* raw = std::getenv(name);
  if (!raw || raw[0] == '\0') return fallback;
  char* end = nullptr;
  const long long parsed = std::strtoll(raw, &end, 10);
  if (end == raw || *end != '\0') return fallback;
  if (parsed < minVal || parsed > maxVal) return fallback;
  return static_cast<std::int64_t>(parsed);
}

std::string stripTrailingSlashes(std::string s) {
  while (!s.empty() && s.back() == '/') s.pop_back();
  return s;
}

bool envBool(const char* name, bool fallback) {
  const char* raw = std::getenv(name);
  if (!raw || raw[0] == '\0') return fallback;
  std::string_view v{raw};
  if (v == "false" || v == "FALSE" || v == "0" || v == "no" || v == "NO") return false;
  if (v == "true" || v == "TRUE" || v == "1" || v == "yes" || v == "YES") return true;
  return fallback;
}

}  // namespace

IoMode parseIoMode(const char* raw) noexcept {
  if (!raw || raw[0] == '\0') return kDefaultIoMode;
  const std::string_view v{raw};
  if (v == "blocking") return IoMode::Blocking;
  if (v == "reactor") return kDefaultIoMode == IoMode::Reactor ? IoMode::Reactor : IoMode::Blocking;
  return kDefaultIoMode;
}

WorkerConfig loadConfigFromEnv() {
  WorkerConfig cfg;
  cfg.redisUrl = envStr("GS_VID_REDIS_URL", cfg.redisUrl);
  cfg.streamPrefix = envStr("GS_VID_STREAM_PREFIX", cfg.streamPrefix);
  cfg.groupName = envStr("GS_VID_GROUP", cfg.groupName);

  char hostBuf[128]{};
  std::string defaultConsumer = "worker-1";
  if (::gethostname(hostBuf, sizeof(hostBuf) - 1) == 0 && hostBuf[0] != '\0') {
    defaultConsumer = std::string{"worker-"} + hostBuf;
  }
  cfg.consumerName = envStr("GS_VID_CONSUMER", defaultConsumer);

  cfg.s3Endpoint = stripTrailingSlashes(envStr("GS_VID_S3_ENDPOINT", cfg.s3Endpoint));
  cfg.s3Bucket = envStr("GS_VID_S3_BUCKET", cfg.s3Bucket);
  cfg.s3Region = envStr("GS_VID_S3_REGION", cfg.s3Region);
  cfg.s3AccessKey = envStr("GS_VID_S3_ACCESS_KEY", cfg.s3AccessKey);
  cfg.s3SecretKey = envStr("GS_VID_S3_SECRET_KEY", cfg.s3SecretKey);
  cfg.s3ForcePathStyle = envBool("GS_VID_S3_FORCE_PATH_STYLE", true);
  cfg.workDir = envStr("GS_VID_WORK_DIR", cfg.workDir);
  cfg.workerThreads = static_cast<int>(envI64("GS_VID_WORKERS", 2, 1, 8));
  cfg.maxTranscode = static_cast<int>(envI64("GS_VID_MAX_TRANSCODE", 1, 1, 4));
  cfg.ffmpegThreads = static_cast<int>(envI64("GS_VID_FFMPEG_THREADS", 2, 1, 16));
  cfg.maxBytes = envI64("GS_VID_MAX_BYTES", 1024LL * 1024 * 1024, 1024, 2000LL * 1024 * 1024);
  cfg.maxDurationMs = envI64("GS_VID_MAX_DURATION_MS", 3'601'000, 1000, 7'201'000);
  cfg.timeoutSec = static_cast<int>(envI64("GS_VID_TIMEOUT_SEC", 1800, 10, 7200));
  cfg.ioMode = parseIoMode(std::getenv("GS_VID_IO_MODE"));
  return cfg;
}

std::string heartbeatKey(const WorkerConfig& cfg) { return cfg.streamPrefix + ":worker:hb"; }
std::string jobsStream(const WorkerConfig& cfg) { return cfg.streamPrefix + ":jobs"; }
std::string resultsStream(const WorkerConfig& cfg) { return cfg.streamPrefix + ":results"; }

}  // namespace gs::vid
