#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <string>

#include "ffmpeg_cmd.hpp"

#define CHECK(expr)                                                          \
  do {                                                                       \
    if (!(expr)) {                                                           \
      std::fprintf(stderr, "CHECK failed: %s (%s:%d)\n", #expr, __FILE__, __LINE__); \
      return 1;                                                              \
    }                                                                        \
  } while (false)

int main() {
  CHECK(!gs::vid::isSafeFsPath("-evil.mp4"));
  CHECK(!gs::vid::isSafeFsPath("/tmp/a\nb.mp4"));
  CHECK(gs::vid::buildTranscodeArgs("-evil.mp4", "/tmp/out.mp4", 1, 61000).empty());

  const auto args = gs::vid::buildTranscodeArgs("/tmp/in.mp4", "/tmp/out.mp4", 1, 61000);
  CHECK(!args.empty());
  CHECK(std::find(args.begin(), args.end(), "-map_metadata") != args.end());
  CHECK(std::find(args.begin(), args.end(), "-map_chapters") != args.end());
  CHECK(std::find(args.begin(), args.end(), "libx264") != args.end());
  CHECK(std::find(args.begin(), args.end(), "+faststart") != args.end());

  const auto ok = gs::vid::parseFfprobeJson(
      R"({"streams":[{"width":1280,"height":720,"duration":"12.345"}],"format":{"duration":"12.345"}})",
      61000);
  CHECK(ok.has_value());
  CHECK(ok->width == 1280);
  CHECK(ok->height == 720);
  CHECK(ok->durationMs == 12345);

  const auto tooLong = gs::vid::parseFfprobeJson(
      R"({"streams":[{"width":1280,"height":720,"duration":"62.0"}]})", 61000);
  CHECK(!tooLong.has_value());

  // 无容器时长的 JSON（MediaRecorder WebM）：默认拒绝，原片探测显式放行且 durationMs=0
  const auto unknownDefault = gs::vid::parseFfprobeJson(
      R"({"streams":[{"width":360,"height":640}]})", 61000);
  CHECK(!unknownDefault.has_value());
  const auto unknownAllowed = gs::vid::parseFfprobeJson(
      R"({"streams":[{"width":360,"height":640}]})", 61000, true);
  CHECK(unknownAllowed.has_value());
  CHECK(unknownAllowed->width == 360);
  CHECK(unknownAllowed->durationMs == 0);
  return 0;
}
