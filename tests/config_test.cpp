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
  ::setenv("GS_VID_FFMPEG_THREADS", "99", 1);
  ::setenv("GS_VID_S3_ENDPOINT", "http://rustfs:9000///", 1);
  ::setenv("GS_VID_S3_FORCE_PATH_STYLE", "false", 1);

  const auto cfg = gs::vid::loadConfigFromEnv();
  CHECK(cfg.streamPrefix == "gs:vid:unit");
  CHECK(cfg.ffmpegThreads == 1);
  CHECK(cfg.s3Endpoint == "http://rustfs:9000");
  CHECK(cfg.s3ForcePathStyle == false);
  CHECK(gs::vid::heartbeatKey(cfg) == "gs:vid:unit:worker:hb");
  CHECK(gs::vid::jobsStream(cfg) == "gs:vid:unit:jobs");
  CHECK(gs::vid::resultsStream(cfg) == "gs:vid:unit:results");
  return 0;
}
