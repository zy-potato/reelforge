#include "ffmpeg_cmd.hpp"

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <nlohmann/json.hpp>

namespace gs::vid {
namespace {

constexpr int kMaxVideoSide = 8192;
constexpr std::int64_t kMinDurationMs = 100;

int normalizedThreads(int threads) noexcept {
  return std::clamp(threads, 1, 4);
}

std::string formatSeconds(std::int64_t ms) {
  const double sec = static_cast<double>(std::max<std::int64_t>(0, ms)) / 1000.0;
  char buf[32];
  std::snprintf(buf, sizeof(buf), "%.3f", sec);
  return std::string{buf};
}

}  // namespace

bool isSafeFsPath(std::string_view p) noexcept {
  if (p.empty() || p.front() == '-') return false;
  for (unsigned char c : p) {
    if (c < 0x20 || c == 0x7f) return false;
  }
  return true;
}

std::vector<std::string> buildFfprobeArgs(std::string_view inputPath) {
  if (!isSafeFsPath(inputPath)) return {};
  return {
      "ffprobe",
      "-v",
      "error",
      "-select_streams",
      "v:0",
      "-show_entries",
      "stream=width,height,duration:format=duration",
      "-of",
      "json",
      std::string{inputPath},
  };
}

std::optional<ProbeInfo> parseFfprobeJson(std::string_view jsonText,
                                          std::int64_t maxDurationMs,
                                          bool allowUnknownDuration) {
  const auto parsed = nlohmann::json::parse(jsonText, nullptr, false);
  if (parsed.is_discarded() || !parsed.is_object()) return std::nullopt;
  if (!parsed.contains("streams") || !parsed["streams"].is_array() || parsed["streams"].empty()) {
    return std::nullopt;
  }

  const auto& stream = parsed["streams"][0];
  if (!stream.is_object()) return std::nullopt;

  const int w = stream.value("width", 0);
  const int h = stream.value("height", 0);
  if (w < 1 || h < 1 || w > kMaxVideoSide || h > kMaxVideoSide) return std::nullopt;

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

  double durSec = parseDuration(stream);
  if (!(durSec > 0.0) && parsed.contains("format")) {
    durSec = parseDuration(parsed["format"]);
  }
  if (!std::isfinite(durSec) || durSec <= 0.0) {
    // MediaRecorder 风格的 WebM 没有 container duration（ffprobe 只回宽高）。
    // 原片探测放行并记 durationMs=0，由转码后的成品时长做「-t 截断」兜底校验；
    // 成品探测必须拿到真实时长，否则视为封装异常。
    if (!allowUnknownDuration) return std::nullopt;
    return ProbeInfo{.width = w, .height = h, .durationMs = 0};
  }

  const auto durMs = static_cast<std::int64_t>(std::llround(durSec * 1000.0));
  if (durMs < kMinDurationMs || durMs > maxDurationMs) return std::nullopt;

  return ProbeInfo{.width = w, .height = h, .durationMs = durMs};
}

std::vector<std::string> buildTranscodeArgs(std::string_view inputPath,
                                            std::string_view outputPath,
                                            int threads,
                                            std::int64_t maxDurationMs) {
  if (!isSafeFsPath(inputPath) || !isSafeFsPath(outputPath)) return {};
  const std::string threadStr = std::to_string(normalizedThreads(threads));
  const std::string maxSecStr = formatSeconds(maxDurationMs);
  return {
      "ffmpeg",
      "-y",
      "-nostdin",
      "-hide_banner",
      "-loglevel",
      "error",
      "-i",
      std::string{inputPath},
      "-map",
      "0:v:0",
      "-map",
      "0:a:0?",
      // 强制抹除全局元数据、章节、流标签并启用 bitexact，防止 GPS/编码器标签进入成品 MP4
      "-map_metadata",
      "-1",
      "-map_chapters",
      "-1",
      "-fflags",
      "+bitexact",
      "-flags:v",
      "+bitexact",
      "-flags:a",
      "+bitexact",
      "-vf",
      "scale='min(720,iw)':'min(720,ih)':force_original_aspect_ratio=decrease:force_divisible_by=2",
      "-c:v",
      "libx264",
      "-preset",
      "veryfast",
      "-crf",
      "24",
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
      "-movflags",
      "+faststart",
      "-t",
      maxSecStr,
      std::string{outputPath},
  };
}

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
