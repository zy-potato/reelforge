// 【文件导读】ffmpeg_cmd.hpp 的实现（职责见头文件导读）。
// 阅读顺序：isSafeFsPath → buildFfprobeArgs → parseFfprobeJson（含 extractRotation）→ canFastRemux* → buildRemuxArgs
// → buildTranscodeArgs → buildPosterArgs。
// JSON 解析使用 nlohmann::json：json::parse(text, nullptr, false) 第三个参数 false 表示解析失败不抛异常，
// 而是返回一个 is_discarded() 为 true 的值；obj.value("key", 默认值) 在键不存在时返回默认值。
// 注意 value() 在键存在但类型不匹配时会抛 type_error；本文件不捕获，异常会逃出 handleJobCoro，
// 被 spawnTask 视为「未完成」（不 ACK），之后经 XAUTOCLAIM 重试，超过 3 次按毒丸丢弃。
#include "ffmpeg_cmd.hpp"

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <nlohmann/json.hpp>

namespace gs::vid {
namespace {

// 常量：kMaxVideoSide 宽高上限（防止超大分辨率耗尽内存）；kMaxFastRemuxSide 快速通道的最大边长；
// kMinDurationMs 最短有效时长 100ms。
constexpr int kMaxVideoSide = 8192;
// 快速重封装上限放宽到 1080p（1920px），4K/超高码率素材仍走 720p 转码兼顾播放流畅度
constexpr int kMaxFastRemuxSide = 1920;
constexpr std::int64_t kMinDurationMs = 100;

// normalizedThreads：把 ffmpeg 线程数夹在 1..16。
int normalizedThreads(int threads) noexcept {
  return std::clamp(threads, 1, 16);
}

// formatSeconds：毫秒 → "秒.毫秒" 字符串（如 1500 → "1.500"），用于 -t 与 -ss 参数；负数按 0。
std::string formatSeconds(std::int64_t ms) {
  const double sec = static_cast<double>(std::max<std::int64_t>(0, ms)) / 1000.0;
  char buf[32];
  std::snprintf(buf, sizeof(buf), "%.3f", sec);
  return std::string{buf};
}

// normalizeRotation：把任意角度归一到 [0, 360)，例如 -90 → 270。
int normalizeRotation(int deg) noexcept {
  int r = deg % 360;
  if (r < 0) r += 360;
  return r;
}

// extractRotation：读取视频流的旋转角。手机竖拍视频的像素通常是横向存储，另用旋转信息告诉播放器转 90°。
// 优先读 side_data_list 中的 Display Matrix rotation（新版 ffprobe），其次读旧式 tags.rotate；都没有返回 0。
// parseDeg 接受数字或纯数字字符串，拒绝非有限值和绝对值过大的值。
int extractRotation(const nlohmann::json& stream) {
  auto parseDeg = [](const nlohmann::json& rot) -> std::optional<int> {
    double v = 0.0;
    if (rot.is_number()) {
      v = rot.get<double>();
    } else if (rot.is_string()) {
      char* end = nullptr;
      v = std::strtod(rot.get_ref<const std::string&>().c_str(), &end);
      if (!end || *end != '\0') return std::nullopt;
    } else {
      return std::nullopt;
    }
    // 防极大浮点（如 1e300）传入 llround/static_cast<int> 触发 UB
    if (!std::isfinite(v) || std::abs(v) > 36000.0) return std::nullopt;
    return normalizeRotation(static_cast<int>(std::llround(v)));
  };
  if (stream.contains("side_data_list") && stream["side_data_list"].is_array()) {
    for (const auto& sd : stream["side_data_list"]) {
      if (!sd.is_object() || !sd.contains("rotation")) continue;
      if (const auto deg = parseDeg(sd["rotation"]); deg.has_value()) return *deg;
    }
  }
  if (stream.contains("tags") && stream["tags"].is_object() && stream["tags"].contains("rotate")) {
    if (const auto deg = parseDeg(stream["tags"]["rotate"]); deg.has_value()) return *deg;
  }
  return 0;
}

// isAttachedPic：判断流是否为「附带封面图」（如 MP3/MP4 内嵌专辑封面），这类流 codec_type 也是 video，但不是真正的视频。
bool isAttachedPic(const nlohmann::json& stream) {
  if (!stream.contains("disposition") || !stream["disposition"].is_object()) return false;
  return stream["disposition"].value("attached_pic", 0) != 0;
}

}  // namespace

bool isSafeFsPath(std::string_view p) noexcept {
  if (p.empty() || p.front() == '-') return false;
  for (unsigned char c : p) {
    if (c < 0x20 || c == 0x7f) return false;
  }
  return true;
}

// 参数说明：-v error 只输出错误；-show_entries 指定要输出的字段（流的基本信息、封面标记、旋转、容器时长）；-of json 以 JSON 输出到 stdout。
std::vector<std::string> buildFfprobeArgs(std::string_view inputPath) {
  if (!isSafeFsPath(inputPath)) return {};
  // 单次 ffprobe 探测所有视频/音频流信息、编码、像素格式、封面图标记与旋转矩阵，省去多次子进程开销
  return {
      "ffprobe",
      "-v",
      "error",
      "-show_entries",
      "stream=index,codec_type,codec_name,pix_fmt,width,height,duration"
      ":stream_disposition=attached_pic"
      ":stream_side_data=rotation"
      ":stream_tags=rotate"
      ":format=duration",
      "-of",
      "json",
      std::string{inputPath},
  };
}

// parseFfprobeJson：
// ① 解析 JSON，要求顶层是对象且 streams 为非空数组；
// ② 找第一条真正的视频流（跳过封面图）与第一条音频流；
// ③ 校验原始宽高并按旋转角换算展示宽高；
// ④ 视频流时长与容器时长取较大者；
// ⑤ 时长未知时：原片探测放行（durationMs=0），成品探测拒绝；
// ⑥ 时长已知时：先做浮点上界检查防溢出，再转毫秒并校验 [100ms, maxDurationMs]。
std::optional<ProbeInfo> parseFfprobeJson(std::string_view jsonText,
                                          std::int64_t maxDurationMs,
                                          bool allowUnknownDuration) {
  const auto parsed = nlohmann::json::parse(jsonText, nullptr, false);
  if (parsed.is_discarded() || !parsed.is_object()) return std::nullopt;
  if (!parsed.contains("streams") || !parsed["streams"].is_array() || parsed["streams"].empty()) {
    return std::nullopt;
  }

  const nlohmann::json* videoStream = nullptr;
  const nlohmann::json* audioStream = nullptr;
  for (const auto& s : parsed["streams"]) {
    if (!s.is_object()) continue;
    const std::string codecType = s.value("codec_type", std::string{});
    if (!videoStream) {
      // 兼容缺省 codec_type 的精简测试 JSON；真实 ffprobe 输出显式跳过 attached_pic 封面图轨道
      if ((codecType.empty() || codecType == "video") && !isAttachedPic(s)) {
        videoStream = &s;
        continue;
      }
    }
    if (!audioStream && codecType == "audio") {
      audioStream = &s;
    }
  }
  if (!videoStream) return std::nullopt;

  const int rawW = videoStream->value("width", 0);
  const int rawH = videoStream->value("height", 0);
  if (rawW < 1 || rawH < 1 || rawW > kMaxVideoSide || rawH > kMaxVideoSide) return std::nullopt;

  const int rotation = extractRotation(*videoStream);
  const bool swapped = (rotation == 90 || rotation == 270);
  const int displayW = swapped ? rawH : rawW;
  const int displayH = swapped ? rawW : rawH;

  // parseDuration：读取对象的 duration 字段（ffprobe 输出为字符串，也兼容数字）；缺失或非法返回 -1。
  auto parseDuration = [](const nlohmann::json& obj) -> double {
    if (!obj.is_object() || !obj.contains("duration")) return -1.0;
    const auto& d = obj["duration"];
    if (d.is_number()) return d.get<double>();
    if (d.is_string()) {
      const auto& s = d.get_ref<const std::string&>();
      char* end = nullptr;
      const double v = std::strtod(s.c_str(), &end);
      if (end != s.c_str() && *end == '\0') return v;
    }
    return -1.0;
  };

  // 同时校验视频流时长与容器总时长并取较大值，防止「5 秒视频轨 + 2 小时音轨」绕过时长上限
  const double videoDurSec = parseDuration(*videoStream);
  const double formatDurSec = parsed.contains("format") ? parseDuration(parsed["format"]) : -1.0;
  double durSec = -1.0;
  if (std::isfinite(videoDurSec) && videoDurSec > 0.0) durSec = videoDurSec;
  if (std::isfinite(formatDurSec) && formatDurSec > 0.0) {
    durSec = (durSec > 0.0) ? std::max(durSec, formatDurSec) : formatDurSec;
  }

  ProbeInfo info;
  info.width = displayW;
  info.height = displayH;
  info.videoStreamIndex = videoStream->value("index", 0);
  info.videoCodec = videoStream->value("codec_name", std::string{});
  info.pixFmt = videoStream->value("pix_fmt", std::string{});
  info.rotation = rotation;
  if (audioStream) {
    info.audioStreamIndex = audioStream->value("index", -1);
    info.audioCodec = audioStream->value("codec_name", std::string{});
  }

  if (!std::isfinite(durSec) || durSec <= 0.0) {
    // MediaRecorder 风格的 WebM 没有 container duration（ffprobe 只回宽高）。
    // 原片探测放行并记 durationMs=0，由转码后的成品时长做「-t 截断」兜底校验；
    // 成品探测必须拿到真实时长，否则视为封装异常。
    if (!allowUnknownDuration) return std::nullopt;
    info.durationMs = 0;
    return info;
  }

  // 上界守卫：避免恶意超大浮点（如 "1e300"）乘 1000 溢出 +inf 传入 std::llround 触发 UB
  if (durSec > static_cast<double>(maxDurationMs) / 1000.0 + 1.0) return std::nullopt;
  const auto durMs = static_cast<std::int64_t>(std::llround(durSec * 1000.0));
  if (durMs < kMinDurationMs || durMs > maxDurationMs) return std::nullopt;
  info.durationMs = durMs;
  return info;
}

bool canFastRemuxVideo(const ProbeInfo& info) noexcept {
  // 仅当原片已是浏览器全端（Windows/macOS/iOS/Android）原生硬解的 H.264 8-bit yuv420p、
  // 分辨率不超过 1080p 且时长明确时走快速重封装；其余（HEVC/VP9/AV1/MPEG4/WMV/10-bit/4K/未知时长）走转码
  return info.videoCodec == "h264" && info.pixFmt == "yuv420p" && info.width > 0 && info.height > 0 &&
         info.width <= kMaxFastRemuxSide && info.height <= kMaxFastRemuxSide && info.durationMs >= kMinDurationMs;
}

// canFastRemuxAudio：无音轨或音轨已是 AAC 时可直接复制音频。
bool canFastRemuxAudio(const ProbeInfo& info) noexcept {
  return info.audioStreamIndex < 0 || info.audioCodec == "aac";
}

// buildRemuxArgs：快速通道参数。视频轨 -c:v copy 不重新编码（只改封装、去 SEI），因此速度极快。
// 常用参数：-y 覆盖输出；-nostdin 不读 stdin；-i 输入；-map 0:<idx> 只选指定流；-t 输出时长上限；
// -movflags +faststart 把 moov 索引放到文件头，便于浏览器边下边播。
std::vector<std::string> buildRemuxArgs(std::string_view inputPath,
                                        std::string_view outputPath,
                                        const ProbeInfo& info,
                                        std::int64_t maxDurationMs) {
  if (!isSafeFsPath(inputPath) || !isSafeFsPath(outputPath)) return {};
  const std::string maxSecStr = formatSeconds(maxDurationMs);
  std::vector<std::string> args = {
      "ffmpeg",
      "-y",
      "-nostdin",
      "-hide_banner",
      "-loglevel",
      "error",
      "-i",
      std::string{inputPath},
      "-map",
      "0:" + std::to_string(std::max(0, info.videoStreamIndex)),
  };
  if (info.audioStreamIndex >= 0) {
    args.push_back("-map");
    args.push_back("0:" + std::to_string(info.audioStreamIndex));
  }
  // 隐私防线（code-video-upgrade H-1）：
  // 1. 严禁拷贝数据轨（GPS/tmcd）与字幕轨，强制抹除全局与流级元数据（-map_metadata -1 -map_metadata:s -1）及章节；
  // 2. 通过 -bsf:v filter_units=remove_types=6 在零重编码前提下剥离全部 H.264 SEI（NAL type 6），
  //    彻底消除无人机/行车记录仪/运动相机藏在 mdat 码流 SEI 中的 GPS/设备遥测信息，再重排 moov 到文件头。
  args.insert(args.end(), {
                              "-dn",
                              "-sn",
                              "-map_metadata",
                              "-1",
                              "-map_metadata:s",
                              "-1",
                              "-map_chapters",
                              "-1",
                              "-fflags",
                              "+bitexact",
                              "-c:v",
                              "copy",
                              "-bsf:v",
                              "filter_units=remove_types=6",
                          });
  if (info.audioStreamIndex >= 0) {
    if (canFastRemuxAudio(info)) {
      args.insert(args.end(), {"-c:a", "copy"});
    } else {
      // 视频轨已是 H.264 时仅把非 AAC 音轨（如 MKV/AVI/MOV 内的 PCM/Opus/AC3/MP3）转 AAC，仍提速 20 倍以上
      args.insert(args.end(), {"-c:a", "aac", "-b:a", "96k", "-ac", "2", "-ar", "44100", "-flags:a", "+bitexact"});
    }
  } else {
    args.push_back("-an");
  }
  args.insert(args.end(), {
                              "-max_muxing_queue_size",
                              "1024",
                              "-movflags",
                              "+faststart",
                              "-t",
                              maxSecStr,
                              std::string{outputPath},
                          });
  return args;
}

// buildTranscodeArgs：完整转码参数。视频用 libx264 重新编码为 H.264 yuv420p，长边不超过 720（保持比例、尺寸为偶数），
// 音频统一转 AAC 96kbps 双声道 44.1kHz。-err_detect ignore_err 让解码器尽量容忍轻微损坏的码流。
// videoStreamIndex < 0 时用 "0:V:0"（第一条非封面视频流）；audioStreamIndex < 0 时用 "0:a:0?"（末尾 ? 表示没有音轨也不报错）。
std::vector<std::string> buildTranscodeArgs(std::string_view inputPath,
                                            std::string_view outputPath,
                                            int threads,
                                            std::int64_t maxDurationMs,
                                            int videoStreamIndex,
                                            int audioStreamIndex) {
  if (!isSafeFsPath(inputPath) || !isSafeFsPath(outputPath)) return {};
  const std::string threadStr = std::to_string(normalizedThreads(threads));
  const std::string maxSecStr = formatSeconds(maxDurationMs);
  const std::string videoMap = videoStreamIndex >= 0 ? ("0:" + std::to_string(videoStreamIndex)) : "0:V:0";

  std::vector<std::string> args = {
      "ffmpeg",
      "-y",
      "-nostdin",
      "-hide_banner",
      "-loglevel",
      "error",
      "-err_detect",
      "ignore_err",
      "-i",
      std::string{inputPath},
      "-map",
      videoMap,
  };
  if (audioStreamIndex >= 0) {
    args.push_back("-map");
    args.push_back("0:" + std::to_string(audioStreamIndex));
  } else {
    args.push_back("-map");
    args.push_back("0:a:0?");
  }
  args.insert(args.end(), {
                              // 严禁拷贝数据/字幕轨，强制抹除全局与流级元数据及章节并启用 bitexact，杜绝 GPS/编码器/handler_name 标签残留
                              "-dn",
                              "-sn",
                              "-map_metadata",
                              "-1",
                              "-map_metadata:s",
                              "-1",
                              "-map_chapters",
                              "-1",
                              "-fflags",
                              "+bitexact",
                              "-flags:v",
                              "+bitexact",
                              "-flags:a",
                              "+bitexact",
                              // 手机/电脑录屏常为变帧率（VFR），显式 passthrough/vfr 防止 CFR 复制海量重复帧导致超时
                              "-fps_mode",
                              "vfr",
                              "-vf",
                              "scale='min(720,iw)':'min(720,ih)':force_original_aspect_ratio=decrease:force_divisible_by=2",
                              "-c:v",
                              "libx264",
                              // superfast 相比 veryfast 提速约 2–2.5 倍，配合 crf 25 在 720p 下兼顾画质与体积
                              "-preset",
                              "superfast",
                              "-crf",
                              "25",
                              "-pix_fmt",
                              "yuv420p",
                              "-threads",
                              threadStr,
                              "-c:a",
                              "aac",
                              "-b:a",
                              "96k",
                              "-ac",
                              "2",
                              "-ar",
                              "44100",
                              "-max_muxing_queue_size",
                              "1024",
                              "-movflags",
                              "+faststart",
                              "-t",
                              maxSecStr,
                              std::string{outputPath},
                          });
  return args;
}

// buildPosterArgs：-ss 放在 -i 之前表示输入端快速定位；-frames:v 1 只输出一帧；-q:v 4 为 JPEG 质量（数值越小质量越高）；
// scale='min(720,iw)':-2 宽度不超过 720，高度按比例且为偶数。
std::vector<std::string> buildPosterArgs(std::string_view inputPath,
                                         std::string_view outputPath,
                                         std::int64_t posterMs) {
  if (!isSafeFsPath(inputPath) || !isSafeFsPath(outputPath)) return {};
  return {
      "ffmpeg",
      "-y",
      "-nostdin",
      "-hide_banner",
      "-loglevel",
      "error",
      "-ss",
      formatSeconds(posterMs),
      "-i",
      std::string{inputPath},
      "-frames:v",
      "1",
      "-map_metadata",
      "-1",
      "-vf",
      "scale='min(720,iw)':-2",
      "-q:v",
      "4",
      std::string{outputPath},
  };
}

}  // namespace gs::vid
