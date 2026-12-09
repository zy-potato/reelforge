// 【文件导读】
// 解决什么问题：把「要对视频做什么」翻译成 ffprobe/ffmpeg 的 argv 参数数组，并把 ffprobe 的 JSON 输出解析成结构体。
// 全部是纯函数（无 I/O、无全局状态），因此可以在 tests/ffmpeg_cmd_test.cpp 里直接单测。
// 整体位置：worker.cpp 的 handleJobCoro 调用这些函数生成参数，再交给 process.cpp 执行。
// 主要类型/函数：ProbeInfo（探测结果）、isSafeFsPath（路径安全校验）、buildFfprobeArgs、parseFfprobeJson、
// canFastRemuxVideo / canFastRemuxAudio（能否走零重编码快速通道）、buildRemuxArgs、buildTranscodeArgs、buildPosterArgs。
// 约定：任一路径不安全时 build* 返回空 vector，runProcess 对空 argv 直接返回失败结果（exitCode=-1）。
#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace gs::vid {

// ProbeInfo：parseFfprobeJson 的输出。videoStreamIndex/audioStreamIndex 是 ffprobe 报告的全局流下标，用于 -map 0:<index>；
// videoCodec/pixFmt/audioCodec 是编码名与像素格式（判断能否快速重封装）；durationMs 为 0 表示原片时长未知。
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

// isSafeFsPath：路径非空、不以 '-' 开头（防止被 ffmpeg 当成选项解析）、不含控制字符。
[[nodiscard]] bool isSafeFsPath(std::string_view p) noexcept;

// buildFfprobeArgs：生成一次性输出全部流信息（JSON）的 ffprobe 参数。
[[nodiscard]] std::vector<std::string> buildFfprobeArgs(std::string_view inputPath);

// allowUnknownDuration=true 仅用于原片探测：MediaRecorder 生成的 WebM 常没有容器时长，
// 此时放行并把 durationMs 记 0；成品探测必须传 false，确保拿到真实时长。
// parseFfprobeJson：解析失败、无视频流、宽高越界（>8192）、时长越界都返回 nullopt。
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

// buildPosterArgs：在 posterMs 时刻截一帧 JPEG（宽度不超过 720，去除元数据）。
[[nodiscard]] std::vector<std::string> buildPosterArgs(std::string_view inputPath,
                                                       std::string_view outputPath,
                                                       std::int64_t posterMs);

}  // namespace gs::vid
