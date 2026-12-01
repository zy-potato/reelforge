// 零拷贝 ISO-BMFF (MP4) 隐私元数据二次扫描器（LEARNING §2）：
// 即使 ffmpeg 已传 -map_metadata -1 -map_chapters -1，仍以 std::span<const std::byte>
// 对输出 MP4 容器盒（box/atom）递归复检，严禁残留 udta / meta / ©xyz / loci / gps 等位置容器。
#pragma once

#include <cstddef>
#include <span>
#include <string>
#include <vector>

namespace gs::vid {

struct Mp4PrivacyScan {
  bool validContainer = false;
  std::vector<std::string> forbiddenAtoms;
  [[nodiscard]] bool clean() const noexcept { return validContainer && forbiddenAtoms.empty(); }
};

[[nodiscard]] Mp4PrivacyScan scanMp4Privacy(std::span<const std::byte> data);

/**
 * 原地中和 ffmpeg/libavformat 封装可能残留的 udta/meta/©xyz/loci/gps 等盒子：
 * 将 FourCC 改写为 free 并将载荷清零，总长度不变，确保 moov 内 stco/co64 偏移零偏差。
 */
bool neutralizeMp4Metadata(std::span<std::byte> data) noexcept;

}  // namespace gs::vid
