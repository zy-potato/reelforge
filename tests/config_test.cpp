// 【测试导读】config_test：环境变量解析 loadConfigFromEnv / parseIoMode 与键名派生（src/config.cpp）。
// 覆盖：合法值生效、越界值回退默认、endpoint 末尾斜杠去除、布尔解析、Redis 键名、GS_VID_IO_MODE 各种取值（含平台差异）。
// 怎么跑：本机 cmake -S server/video-worker -B build -DGS_BUILD_WORKER=OFF && cmake --build build && ctest --test-dir build -R config_test。
// 注意：测试会修改本进程环境变量（setenv），各断言之间有先后依赖，按顺序阅读。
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

  // VW-1：GS_VID_IO_MODE 默认值（未设置）、合法值、非法值与大小写敏感
  // cfg 是在未设置 GS_VID_IO_MODE 时加载的，因此应为平台默认值；大小写敏感（"BLOCKING" 视为非法，回退默认）。
  using gs::vid::IoMode;
  CHECK(cfg.ioMode == gs::vid::kDefaultIoMode);
#ifdef __linux__
  CHECK(gs::vid::kDefaultIoMode == IoMode::Reactor);
  CHECK(gs::vid::parseIoMode("reactor") == IoMode::Reactor);
#else
  CHECK(gs::vid::kDefaultIoMode == IoMode::Blocking);
  CHECK(gs::vid::parseIoMode("reactor") == IoMode::Blocking);  // 非 Linux 强制 blocking
#endif
  CHECK(gs::vid::parseIoMode("blocking") == IoMode::Blocking);
  CHECK(gs::vid::parseIoMode(nullptr) == gs::vid::kDefaultIoMode);
  CHECK(gs::vid::parseIoMode("") == gs::vid::kDefaultIoMode);
  CHECK(gs::vid::parseIoMode("epoll") == gs::vid::kDefaultIoMode);
  CHECK(gs::vid::parseIoMode("BLOCKING") == gs::vid::kDefaultIoMode);
  CHECK(gs::vid::ioModeName(IoMode::Reactor) == "reactor");
  CHECK(gs::vid::ioModeName(IoMode::Blocking) == "blocking");

  ::setenv("GS_VID_IO_MODE", "blocking", 1);
  CHECK(gs::vid::loadConfigFromEnv().ioMode == IoMode::Blocking);
  ::setenv("GS_VID_IO_MODE", "nonsense", 1);
  CHECK(gs::vid::loadConfigFromEnv().ioMode == gs::vid::kDefaultIoMode);
  ::unsetenv("GS_VID_IO_MODE");
  return 0;
}
