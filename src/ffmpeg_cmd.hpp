#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace gs::vid {

struct ProbeInfo {
  // 展示宽高（已根据 Display Matrix / rotate 标签按 ±90° 纠正）
  int width = 0;
  int height = 0;
  std::int64_t durationMs = 0;
  int videoStreamIndex = 0;
  // -1 表示原片无音轨
  int audioStreamIndex = -1;
  std::string videoCodec;
  std::string pixFmt;
  std::string audioCodec;
  // 归一化后的旋转角（0 / 90 / 180 / 270）
  int rotation = 0;
};

[[nodiscard]] bool isSafeFsPath(std::string_view p) noexcept;

[[nodiscard]] std::vector<std::string> buildFfprobeArgs(std::string_view inputPath);

// allowUnknownDuration=true 仅用于原片探测：MediaRecorder 生成的 WebM 常没有容器时长，
// 此时放行并把 durationMs 记 0；成品探测必须传 false，确保拿到真实时长。
[[nodiscard]] std::optional<ProbeInfo> parseFfprobeJson(std::string_view jsonText,
                                                        std::int64_t maxDurationMs,
                                                        bool allowUnknownDuration = false);

// 智能快速通道判定：原片已是浏览器全端兼容的 H.264 yuv420p 且分辨率 <= 1080p、时长明确时，
// 可直接 -c:v copy 零重编码重封装 + 剥离元数据，将解析/处理耗时从数十秒降至毫秒级。
[[nodiscard]] bool canFastRemuxVideo(const ProbeInfo& info) noexcept;
[[nodiscard]] bool canFastRemuxAudio(const ProbeInfo& info) noexcept;

// 快速重封装参数（零重编码视频轨 + 按需复制或转码 AAC 音频 + 剥离全部元数据与数据/字幕轨）
[[nodiscard]] std::vector<std::string> buildRemuxArgs(std::string_view inputPath,
                                                      std::string_view outputPath,
                                                      const ProbeInfo& info,
                                                      std::int64_t maxDurationMs);

// 兼容转码参数（覆盖 Windows AVI/WMV/MKV/FLV/TS、macOS/iOS HEVC/ProRes/HDR、Android 3GP/VP9/AV1 等全格式）
[[nodiscard]] std::vector<std::string> buildTranscodeArgs(std::string_view inputPath,
                                                          std::string_view outputPath,
                                                          int threads,
                                                          std::int64_t maxDurationMs,
                                                          int videoStreamIndex = -1,
                                                          int audioStreamIndex = -1);

[[nodiscard]] std::vector<std::string> buildPosterArgs(std::string_view inputPath,
                                                       std::string_view outputPath,
                                                       std::int64_t posterMs);

}  // namespace gs::vid
