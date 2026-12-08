#include <cstdio>
#include <cstdlib>

#include "config.hpp"

#define CHECK(expr)                                                          \
  do {                                                                       \
    if (!(expr)) {                                                           \
      std::fprintf(stderr, "CHECK failed: %s (%s:%d)\n", #expr, __FILE__, __LINE__); \
      return 1;                                                              \
    }                                                                        \
  } while (false)

int main() {
  ::setenv("GS_VID_STREAM_PREFIX", "gs:vid:unit", 1);
  ::setenv("GS_VID_WORKERS", "4", 1);
  ::setenv("GS_VID_MAX_TRANSCODE", "2", 1);
  ::setenv("GS_VID_FFMPEG_THREADS", "99", 1);
  ::setenv("GS_VID_S3_ENDPOINT", "http://rustfs:9000///", 1);
  ::setenv("GS_VID_S3_FORCE_PATH_STYLE", "false", 1);

  const auto cfg = gs::vid::loadConfigFromEnv();
  CHECK(cfg.streamPrefix == "gs:vid:unit");
  CHECK(cfg.workerThreads == 4);
  CHECK(cfg.maxTranscode == 2);
  // 超出 1..16 合法区间的环境变量回退默认值 2
  CHECK(cfg.ffmpegThreads == 2);

  // 超界值自动回退安全默认值（GS_VID_WORKERS=99 -> 2，GS_VID_MAX_TRANSCODE=0 -> 1）
  ::setenv("GS_VID_WORKERS", "99", 1);
  ::setenv("GS_VID_MAX_TRANSCODE", "0", 1);
  const auto clamped = gs::vid::loadConfigFromEnv();
  CHECK(clamped.workerThreads == 2);
  CHECK(clamped.maxTranscode == 1);
  CHECK(cfg.maxDurationMs == 3'601'000);
  CHECK(cfg.maxBytes == 1024LL * 1024 * 1024);
  CHECK(cfg.timeoutSec == 1800);
  CHECK(cfg.s3Endpoint == "http://rustfs:9000");
  CHECK(cfg.s3ForcePathStyle == false);
  CHECK(gs::vid::heartbeatKey(cfg) == "gs:vid:unit:worker:hb");
  CHECK(gs::vid::jobsStream(cfg) == "gs:vid:unit:jobs");
  CHECK(gs::vid::resultsStream(cfg) == "gs:vid:unit:results");
  return 0;
}
