// 【文件导读】config.hpp 的实现：从环境变量构造 WorkerConfig。所有解析都「宁可回退默认值也不抛异常」，
// 保证配置写错时 Worker 仍以安全默认值启动。
#include "config.hpp"

#include <unistd.h>

#include <cstdlib>
#include <string_view>

namespace gs::vid {
namespace {

// envStr：读字符串环境变量；未设置或为空串时返回 fallback。std::getenv 返回的指针由运行库持有，这里立即拷贝成 std::string。
std::string envStr(const char* name, std::string_view fallback) {
  const char* raw = std::getenv(name);
  if (!raw || raw[0] == '\0') return std::string{fallback};
  return std::string{raw};
}

// envI64：读整数环境变量。strtoll 把 end 指向第一个未解析字符：end==raw 表示一个数字都没有，*end!='\0' 表示有多余字符；
// 两种情况以及超出 [minVal, maxVal] 都返回 fallback。
std::int64_t envI64(const char* name, std::int64_t fallback, std::int64_t minVal, std::int64_t maxVal) {
  const char* raw = std::getenv(name);
  if (!raw || raw[0] == '\0') return fallback;
  char* end = nullptr;
  const long long parsed = std::strtoll(raw, &end, 10);
  if (end == raw || *end != '\0') return fallback;
  if (parsed < minVal || parsed > maxVal) return fallback;
  return static_cast<std::int64_t>(parsed);
}

// stripTrailingSlashes：去掉 endpoint 末尾的 '/'，避免拼 URL 时出现 "//"。
std::string stripTrailingSlashes(std::string s) {
  while (!s.empty() && s.back() == '/') s.pop_back();
  return s;
}

// envBool：只识别 true/false/1/0/yes/no（含全大写），其他值回退 fallback。
bool envBool(const char* name, bool fallback) {
  const char* raw = std::getenv(name);
  if (!raw || raw[0] == '\0') return fallback;
  std::string_view v{raw};
  if (v == "false" || v == "FALSE" || v == "0" || v == "no" || v == "NO") return false;
  if (v == "true" || v == "TRUE" || v == "1" || v == "yes" || v == "YES") return true;
  return fallback;
}

}  // namespace

// parseIoMode：空/非法 → 平台默认；"blocking" → Blocking；"reactor" → 仅 Linux 上为 Reactor，其他平台仍为 Blocking。
IoMode parseIoMode(const char* raw) noexcept {
  if (!raw || raw[0] == '\0') return kDefaultIoMode;
  const std::string_view v{raw};
  if (v == "blocking") return IoMode::Blocking;
  if (v == "reactor") return kDefaultIoMode == IoMode::Reactor ? IoMode::Reactor : IoMode::Blocking;
  return kDefaultIoMode;
}

// loadConfigFromEnv：逐项覆盖默认值。consumerName 默认 "worker-<主机名>"（容器内主机名即容器 ID，天然唯一）；
// 各数值范围：WORKERS 1..8、MAX_TRANSCODE 1..4、FFMPEG_THREADS 1..16、MAX_BYTES 1KiB..2000MiB、
// MAX_DURATION_MS 1s..7201s、TIMEOUT_SEC 10..7200。
// gethostname 不保证结尾有 '\0'，所以缓冲区先清零并只让它写 size-1 字节。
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

// Redis 键名派生函数（与后端约定，修改需同步后端）。
std::string heartbeatKey(const WorkerConfig& cfg) { return cfg.streamPrefix + ":worker:hb"; }
std::string jobsStream(const WorkerConfig& cfg) { return cfg.streamPrefix + ":jobs"; }
std::string resultsStream(const WorkerConfig& cfg) { return cfg.streamPrefix + ":results"; }

}  // namespace gs::vid
