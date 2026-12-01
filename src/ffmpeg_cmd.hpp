#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace gs::vid {

struct ProbeInfo {
  int width = 0;
  int height = 0;
  std::int64_t durationMs = 0;
};

[[nodiscard]] bool isSafeFsPath(std::string_view p) noexcept;

[[nodiscard]] std::vector<std::string> buildFfprobeArgs(std::string_view inputPath);

// allowUnknownDuration=true 仅用于原片探测：MediaRecorder 生成的 WebM 常没有容器时长，
// 此时放行并把 durationMs 记 0；成品探测必须传 false，确保拿到真实时长。
[[nodiscard]] std::optional<ProbeInfo> parseFfprobeJson(std::string_view jsonText,
                                                        std::int64_t maxDurationMs,
                                                        bool allowUnknownDuration = false);

[[nodiscard]] std::vector<std::string> buildTranscodeArgs(std::string_view inputPath,
                                                          std::string_view outputPath,
                                                          int threads,
                                                          std::int64_t maxDurationMs);

[[nodiscard]] std::vector<std::string> buildPosterArgs(std::string_view inputPath,
                                                       std::string_view outputPath,
                                                       std::int64_t posterMs);

}  // namespace gs::vid
