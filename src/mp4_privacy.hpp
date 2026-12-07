// 零拷贝 / 流式 ISO-BMFF (MP4) 隐私元数据二次扫描器（LEARNING §2）：
// 1. 内存版（std::span）供单测与小样本零拷贝审计；
// 2. 文件流式版（POSIX pread/pwrite + RAII UniqueFd）跳过 mdat 像素载荷，仅读取 8/16B 盒头并原地清零元数据盒，
//    将 60 分钟（~1 GiB）视频审计内存从 O(FileSize) 降至 O(1)（64 KiB），耗时 < 2ms 且杜绝 512 MiB 容器 OOM；
// 3. 同步审计 trak/mdia/hdlr 仅允许 vide/soun 轨，防止快速重封装（-c:v copy）漏放 GPS/字幕/时间码元数据轨。
#pragma once

#include <cstddef>
#include <filesystem>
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

/**
 * 流式文件版隐私扫描：按盒头步进跳过 mdat，O(1) 内存审计 1 GiB+ 长视频。
 */
[[nodiscard]] Mp4PrivacyScan scanMp4PrivacyFile(const std::filesystem::path& path);

/**
 * 流式文件版原地中和：通过 pwrite 将违禁元数据盒改写为等长 free 并按 64 KiB 块清零载荷，不加载 mdat。
 * 返回值：ok=false 表示文件 I/O 失败；changed 表示是否改写过字节。
 */
struct NeutralizeFileResult {
  bool ok = false;
  bool changed = false;
};
[[nodiscard]] NeutralizeFileResult neutralizeMp4MetadataFile(const std::filesystem::path& path) noexcept;

}  // namespace gs::vid
