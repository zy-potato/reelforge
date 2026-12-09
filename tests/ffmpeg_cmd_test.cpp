// 【测试导读】ffmpeg_cmd_test：ffprobe JSON 解析与 ffmpeg 参数构造（src/ffmpeg_cmd.cpp）。
// 覆盖：路径安全校验；转码/重封装参数包含全部隐私剥离选项；快速通道判定（H.264 1080p 可、HEVC/10-bit/4K 不可）；
// 非 AAC 音频转码；跳过封面图轨与旋转换算；超长/超大浮点/音视频时长不一致拒收；无时长 WebM 的放行规则。
// 怎么跑：本机 cmake -S server/video-worker -B build -DGS_BUILD_WORKER=OFF && cmake --build build && ctest --test-dir build -R ffmpeg_cmd_test。
// 注意：下面的 R"(...)" 是 C++ 原始字符串字面量，里面的内容原样作为 JSON 文本，不能在其中插入注释。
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
  constexpr std::int64_t kMax60Min = 3'601'000;
  CHECK(!gs::vid::isSafeFsPath("-evil.mp4"));
  CHECK(!gs::vid::isSafeFsPath("/tmp/a\nb.mp4"));
  CHECK(gs::vid::buildTranscodeArgs("-evil.mp4", "/tmp/out.mp4", 2, kMax60Min).empty());

  const auto args = gs::vid::buildTranscodeArgs("/tmp/in.mkv", "/tmp/out.mp4", 2, kMax60Min, 0, 1);
  CHECK(!args.empty());
  CHECK(std::find(args.begin(), args.end(), "-map_metadata") != args.end());
  CHECK(std::find(args.begin(), args.end(), "-map_metadata:s") != args.end());
  CHECK(std::find(args.begin(), args.end(), "-map_chapters") != args.end());
  CHECK(std::find(args.begin(), args.end(), "-dn") != args.end());
  CHECK(std::find(args.begin(), args.end(), "-sn") != args.end());
  CHECK(std::find(args.begin(), args.end(), "libx264") != args.end());
  CHECK(std::find(args.begin(), args.end(), "superfast") != args.end());
  CHECK(std::find(args.begin(), args.end(), "+faststart") != args.end());
  CHECK(std::find(args.begin(), args.end(), "-fps_mode") != args.end());

  // 1. 常规 60 分钟以内 H.264/AAC 可走快速重封装通道
  const auto ok = gs::vid::parseFfprobeJson(
      R"({"streams":[
        {"index":0,"codec_type":"video","codec_name":"h264","pix_fmt":"yuv420p","width":1920,"height":1080,"duration":"2400.5"},
        {"index":1,"codec_type":"audio","codec_name":"aac","duration":"2400.5"}
      ],"format":{"duration":"2400.5"}})",
      kMax60Min);
  CHECK(ok.has_value());
  CHECK(ok->width == 1920);
  CHECK(ok->height == 1080);
  CHECK(ok->durationMs == 2'400'500);
  CHECK(gs::vid::canFastRemuxVideo(*ok));
  CHECK(gs::vid::canFastRemuxAudio(*ok));

  const auto remuxArgs = gs::vid::buildRemuxArgs("/tmp/in.mov", "/tmp/out.mp4", *ok, kMax60Min);
  CHECK(!remuxArgs.empty());
  CHECK(std::find(remuxArgs.begin(), remuxArgs.end(), "-c:v") != remuxArgs.end());
  CHECK(std::find(remuxArgs.begin(), remuxArgs.end(), "copy") != remuxArgs.end());
  CHECK(std::find(remuxArgs.begin(), remuxArgs.end(), "-dn") != remuxArgs.end());
  CHECK(std::find(remuxArgs.begin(), remuxArgs.end(), "-map_metadata") != remuxArgs.end());
  CHECK(std::find(remuxArgs.begin(), remuxArgs.end(), "-map_metadata:s") != remuxArgs.end());
  CHECK(std::find(remuxArgs.begin(), remuxArgs.end(), "filter_units=remove_types=6") != remuxArgs.end());

  // 2. H.264 视频 + 非 AAC 音频（如 MKV Opus）走视频 copy + 音频转 AAC
  const auto h264Opus = gs::vid::parseFfprobeJson(
      R"({"streams":[
        {"index":0,"codec_type":"video","codec_name":"h264","pix_fmt":"yuv420p","width":1280,"height":720,"duration":"30.0"},
        {"index":1,"codec_type":"audio","codec_name":"opus"}
      ]})",
      kMax60Min);
  CHECK(h264Opus.has_value());
  CHECK(gs::vid::canFastRemuxVideo(*h264Opus));
  CHECK(!gs::vid::canFastRemuxAudio(*h264Opus));
  const auto hybridArgs = gs::vid::buildRemuxArgs("/tmp/in.mkv", "/tmp/out.mp4", *h264Opus, kMax60Min);
  CHECK(std::find(hybridArgs.begin(), hybridArgs.end(), "aac") != hybridArgs.end());

  // 3. HEVC / 10-bit HDR / 4K 不可直接 remux，必须走转码
  const auto hevc = gs::vid::parseFfprobeJson(
      R"({"streams":[{"index":0,"codec_type":"video","codec_name":"hevc","pix_fmt":"yuv420p10le","width":1080,"height":1920,"duration":"15.0"}]})",
      kMax60Min);
  CHECK(hevc.has_value());
  CHECK(!gs::vid::canFastRemuxVideo(*hevc));

  const auto uhd = gs::vid::parseFfprobeJson(
      R"({"streams":[{"index":0,"codec_type":"video","codec_name":"h264","pix_fmt":"yuv420p","width":3840,"height":2160,"duration":"15.0"}]})",
      kMax60Min);
  CHECK(uhd.has_value());
  CHECK(!gs::vid::canFastRemuxVideo(*uhd));

  // 4. 跳过 attached_pic 封面图轨道并按 Display Matrix rotation=-90 交换展示宽高
  // 第 0 路是 500x500 的封面图（attached_pic=1），应被跳过；第 1 路 1920x1080 带 -90° 旋转，展示宽高应互换为 1080x1920。
  const auto rotWithPic = gs::vid::parseFfprobeJson(
      R"({"streams":[
        {"index":0,"codec_type":"video","codec_name":"mjpeg","width":500,"height":500,"disposition":{"attached_pic":1}},
        {"index":1,"codec_type":"video","codec_name":"h264","pix_fmt":"yuv420p","width":1920,"height":1080,"duration":"10.0","side_data_list":[{"rotation":-90}]}
      ]})",
      kMax60Min);
  CHECK(rotWithPic.has_value());
  CHECK(rotWithPic->videoStreamIndex == 1);
  CHECK(rotWithPic->width == 1080);
  CHECK(rotWithPic->height == 1920);
  CHECK(rotWithPic->rotation == 270);

  // 5. 超过 60 分钟（3601s）、超大浮点 "1e300"（防 llround UB）与 5s 视频轨+2h 容器总时长均拒收
  const auto tooLong = gs::vid::parseFfprobeJson(
      R"({"streams":[{"width":1280,"height":720,"duration":"3602.0"}]})", kMax60Min);
  CHECK(!tooLong.has_value());
  const auto hugeFloat = gs::vid::parseFfprobeJson(
      R"({"streams":[{"width":1280,"height":720,"duration":"1e300","side_data_list":[{"rotation":1e300}]}]})",
      kMax60Min);
  CHECK(!hugeFloat.has_value());
  const auto mismatchFormatDur = gs::vid::parseFfprobeJson(
      R"({"streams":[{"codec_type":"video","width":1280,"height":720,"duration":"5.0"}],"format":{"duration":"7200.0"}})",
      kMax60Min);
  CHECK(!mismatchFormatDur.has_value());

  // 6. 无容器时长的 JSON（MediaRecorder WebM）：默认拒绝，原片探测显式放行且 durationMs=0、不走 remux
  const auto unknownDefault = gs::vid::parseFfprobeJson(
      R"({"streams":[{"width":360,"height":640}]})", kMax60Min);
  CHECK(!unknownDefault.has_value());
  const auto unknownAllowed = gs::vid::parseFfprobeJson(
      R"({"streams":[{"codec_type":"video","codec_name":"h264","pix_fmt":"yuv420p","width":360,"height":640}]})",
      kMax60Min, true);
  CHECK(unknownAllowed.has_value());
  CHECK(unknownAllowed->width == 360);
  CHECK(unknownAllowed->durationMs == 0);
  CHECK(!gs::vid::canFastRemuxVideo(*unknownAllowed));
  return 0;
}
