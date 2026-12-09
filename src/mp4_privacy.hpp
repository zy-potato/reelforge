// 零拷贝 / 流式 ISO-BMFF (MP4) 隐私元数据二次扫描器（LEARNING §2）：
// 1. 内存版（std::span）供单测与小样本零拷贝审计；
// 2. 文件流式版（POSIX pread/pwrite + RAII UniqueFd）跳过 mdat 像素载荷，仅读取 8/16B 盒头并原地清零元数据盒，
//    将 60 分钟（~1 GiB）视频审计内存从 O(FileSize) 降至 O(1)（64 KiB），耗时 < 2ms 且杜绝 512 MiB 容器 OOM；
// 3. 同步审计 trak/mdia/hdlr 仅允许 vide/soun 轨，防止快速重封装（-c:v copy）漏放 GPS/字幕/时间码元数据轨。
//
// 【文件导读】
// 解决什么问题：ffmpeg 输出的 MP4 仍可能带着拍摄位置（GPS）等隐私元数据（尤其是快速通道零重编码时）。
// 本模块在上传前对成品做「原地中和」与「二次复检」：把可清除的元数据盒改写为等长的 free 盒并清零，
// 再扫描一遍确认已无违禁盒、且只有音视频轨；复检不通过的视频拒绝发布。
// 整体位置：worker.cpp 的 handleJobCoro 在快速重封装后、完整转码后各调用一次 neutralizeMp4MetadataFile + scanMp4PrivacyFile；
// 内存版函数供 tests/mp4_privacy_test.cpp 单测。
// 主要类型/函数：Mp4PrivacyScan（扫描结果）、scanMp4Privacy / neutralizeMp4Metadata（内存版）、
// scanMp4PrivacyFile / neutralizeMp4MetadataFile（文件流式版）、NeutralizeFileResult。
// ISO-BMFF（MP4 容器格式）基础（首次出现）：文件由一个个「盒子（box，也叫 atom）」首尾相接组成。
// 每个盒子头部为 4 字节大端 size（含头部的总长度）+ 4 字节类型 FourCC（如 'moov'、'mdat'）；
// size==1 表示紧随其后还有 8 字节的 64 位真实长度（大文件用），size==0 表示一直延伸到文件末尾。
// 容器盒（moov/trak/mdia...）的载荷就是更多子盒，形成一棵树；mdat 存放音视频压缩数据，通常占文件绝大部分。
// moov 里的 stco/co64 记录的是 mdat 中各数据块的绝对文件偏移，所以清理元数据时绝不能改变任何盒子的长度，
// 否则偏移全部错位、视频无法播放——这就是「改写为等长 free 盒」而不是「删除盒子」的原因。
#pragma once

#include <cstddef>
#include <filesystem>
#include <span>
#include <string>
#include <vector>

namespace gs::vid {

// Mp4PrivacyScan：validContainer = 结构完整且同时含顶层 ftyp 与 moov；forbiddenAtoms = 命中的违禁盒标签
// （如 "udta"、"(c)xyz"、"hdlr:gpmd"）；clean() 两者同时满足才算通过。
struct Mp4PrivacyScan {
  bool validContainer = false;
  std::vector<std::string> forbiddenAtoms;
  [[nodiscard]] bool clean() const noexcept { return validContainer && forbiddenAtoms.empty(); }
};

// scanMp4Privacy：内存版扫描（整个文件已在内存中）。std::span（C++20）是「指针 + 长度」的非拥有视图，零拷贝传递一段连续内存。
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
