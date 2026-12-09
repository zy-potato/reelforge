// 【文件导读】MP4 隐私扫描与中和的实现（ISO-BMFF 结构与整体用途见 mp4_privacy.hpp 导读）。
// 内部函数清单：
// - readU32Be / readU64Be / fourccEquals / fourccLabel：字节读取与 FourCC 工具
// - isForbiddenAtom / isUnneutralizableAtom / isPaddingAtom / isContainerAtom / isAllowedHandlerType：盒子分类
// - ScanState：扫描过程中的累积状态
// - scanBoxes / neutralizeBoxes：内存版递归遍历
// - preadExact / pwriteExact / zeroFileRange / scrubNonZeroRange：文件定位读写工具
// - scanBoxesFile / neutralizeBoxesFile：文件流式版递归遍历（只读盒头，按 size 跳过载荷）
// 公开函数：scanMp4Privacy、neutralizeMp4Metadata、scanMp4PrivacyFile、neutralizeMp4MetadataFile（在文件末尾）。
// 建议阅读顺序：scanBoxes（理解遍历框架）→ neutralizeBoxes → scanBoxesFile / neutralizeBoxesFile（同一框架的文件版）→ 公开函数。
// pread/pwrite（首次出现）：在指定文件偏移处读/写，不移动文件的当前读写位置，适合「跳着读写」；
// 可能只读/写了一部分（返回实际字节数），所以需要循环直到完成（见 preadExact / pwriteExact）。
#include "mp4_privacy.hpp"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdint>
#include <string_view>

#include "raii.hpp"

namespace gs::vid {
namespace {

// 防御性上限：嵌套深度 16、盒子总数 10 万，防止恶意文件造成深递归栈溢出或长时间遍历；清零时每次写 64 KiB。
constexpr int kMaxBoxDepth = 16;
constexpr std::size_t kMaxBoxCount = 100'000;
constexpr std::size_t kZeroChunkBytes = 64 * 1024;

// readU32Be / readU64Be：按大端序（高字节在前，MP4 规定的字节序）读取 32/64 位无符号整数。调用方保证 span 至少 4/8 字节。
std::uint32_t readU32Be(std::span<const std::byte> s) noexcept {
  return (static_cast<std::uint32_t>(std::to_integer<std::uint8_t>(s[0])) << 24) |
         (static_cast<std::uint32_t>(std::to_integer<std::uint8_t>(s[1])) << 16) |
         (static_cast<std::uint32_t>(std::to_integer<std::uint8_t>(s[2])) << 8) |
         static_cast<std::uint32_t>(std::to_integer<std::uint8_t>(s[3]));
}

std::uint64_t readU64Be(std::span<const std::byte> s) noexcept {
  return (static_cast<std::uint64_t>(readU32Be(s)) << 32) | readU32Be(s.subspan(4));
}

// fourccEquals：比较 4 字节盒子类型。
bool fourccEquals(std::span<const std::byte> type, std::array<std::uint8_t, 4> expected) noexcept {
  return std::to_integer<std::uint8_t>(type[0]) == expected[0] &&
         std::to_integer<std::uint8_t>(type[1]) == expected[1] &&
         std::to_integer<std::uint8_t>(type[2]) == expected[2] &&
         std::to_integer<std::uint8_t>(type[3]) == expected[3];
}

// fourccLabel：把 FourCC 转成可读标签用于结果/日志，0xA9（©）显示为 "(c)"，其他不可打印字节显示为 "?"。
std::string fourccLabel(std::span<const std::byte> type) {
  std::string out;
  out.reserve(6);
  for (std::size_t i = 0; i < 4; ++i) {
    const auto b = std::to_integer<std::uint8_t>(type[i]);
    if (b >= 0x20 && b <= 0x7e) {
      out.push_back(static_cast<char>(b));
    } else {
      out += (b == 0xa9 ? "(c)" : "?");
    }
  }
  return out;
}

// 契约 §1.1 + DATA §28.2 严禁残留的隐私/扩展元数据原子：
//   udta / meta：QuickTime & ISO 用户数据字典（含 com.apple.quicktime.location.ISO6709）
//   ©xyz / loci / gps / gpso：ISO 6709 / 3GPP / 行车记录仪 GPS 坐标原子
//   uuid / XMP_：16 字节用户扩展 UUID 盒（常用于相机 XMP / 球景位置标签）
//   cmov：压缩 moov 无法被零拷贝扫描器静态审计，一律拒收
// isForbiddenAtom：是否为违禁的隐私元数据盒（清单见上方注释）。
bool isForbiddenAtom(std::span<const std::byte> type) noexcept {
  static constexpr std::array<std::array<std::uint8_t, 4>, 9> kForbidden = {{
      {'u', 'd', 't', 'a'},
      {'m', 'e', 't', 'a'},
      {'u', 'u', 'i', 'd'},
      {'X', 'M', 'P', '_'},
      {0xa9, 'x', 'y', 'z'},
      {'l', 'o', 'c', 'i'},
      {'g', 'p', 's', ' '},
      {'g', 'p', 's', 'o'},
      {'c', 'm', 'o', 'v'},
  }};
  for (const auto& candidate : kForbidden) {
    if (fourccEquals(type, candidate)) return true;
  }
  return false;
}

// isUnneutralizableAtom：违禁但「改名清零也不够」的盒子，中和时刻意保留，让复检必然失败、拒收该视频。
bool isUnneutralizableAtom(std::span<const std::byte> type) noexcept {
  // cmov（压缩头）与 gps /gpso（行车记录仪 mdat 内轨迹偏移索引）即使抹掉盒子头也无法清掉 mdat 坐标，保留原标签让复检直接拦截
  return fourccEquals(type, {'c', 'm', 'o', 'v'}) || fourccEquals(type, {'g', 'p', 's', ' '}) ||
         fourccEquals(type, {'g', 'p', 's', 'o'});
}

// isPaddingAtom：占位盒 free/skip/wide（内容无意义，但可能残留旧数据）。
bool isPaddingAtom(std::span<const std::byte> type) noexcept {
  return fourccEquals(type, {'f', 'r', 'e', 'e'}) || fourccEquals(type, {'s', 'k', 'i', 'p'}) ||
         fourccEquals(type, {'w', 'i', 'd', 'e'});
}

// 递归下钻的全部 ISO-BMFF 容器盒（与前端 src/lib/videoMetadata.ts BOX_CONTAINERS 对齐）
// isContainerAtom：需要递归进入的容器盒。不在清单中的盒子（含 mdat）一律作为叶子跳过。
bool isContainerAtom(std::span<const std::byte> type) noexcept {
  static constexpr std::array<std::array<std::uint8_t, 4>, 9> kContainers = {{
      {'m', 'o', 'o', 'v'},
      {'t', 'r', 'a', 'k'},
      {'m', 'd', 'i', 'a'},
      {'m', 'i', 'n', 'f'},
      {'s', 't', 'b', 'l'},
      {'e', 'd', 't', 's'},
      {'m', 'o', 'o', 'f'},
      {'t', 'r', 'a', 'f'},
      {'m', 'v', 'e', 'x'},
  }};
  for (const auto& candidate : kContainers) {
    if (fourccEquals(type, candidate)) return true;
  }
  return false;
}

// isAllowedHandlerType：轨道类型只允许 vide（视频）与 soun（音频）。
bool isAllowedHandlerType(std::span<const std::byte> hdlrType) noexcept {
  return fourccEquals(hdlrType, {'v', 'i', 'd', 'e'}) || fourccEquals(hdlrType, {'s', 'o', 'u', 'n'});
}

// ScanState：一次扫描的累积结果。boxCount 已遍历盒子数；malformed 结构畸形；seenFtyp/seenMoov 顶层是否出现；hits 命中的违禁项。
struct ScanState {
  std::size_t boxCount = 0;
  bool malformed = false;
  bool seenFtyp = false;
  bool seenMoov = false;
  std::vector<std::string> hits;
};

// scanBoxes：遍历 span 中首尾相接的一层盒子，遇到容器盒递归。depth 当前深度；inMdia 当前层是否为 mdia 的直接子层。
// 每个盒子的处理步骤：
// ① 剩余不足 8 字节或盒子总数超限 → 畸形；
// ② 读 size 与 type；size==1 读 64 位扩展长度；size==0 仅允许出现在顶层；
// ③ 校验 headerSize ≤ boxSize ≤ 剩余长度，否则畸形；
// ④ 顶层记录 ftyp/moov；
// ⑤ 分类处理：违禁盒记入 hits（不再深入）；mdia 内的 hdlr 读取 handler_type
//    （hdlr 载荷布局：version/flags 4 字节 + pre_defined 4 字节 + handler_type 4 字节）；容器盒递归；
// ⑥ offset 前进 boxLen 到下一个盒子。
void scanBoxes(std::span<const std::byte> span, int depth, bool inMdia, ScanState& st) {
  if (depth > kMaxBoxDepth) {
    st.malformed = true;
    return;
  }
  std::size_t offset = 0;
  while (offset < span.size()) {
    if (span.size() - offset < 8 || ++st.boxCount > kMaxBoxCount) {
      st.malformed = true;
      return;
    }
    const auto header = span.subspan(offset, 8);
    const std::uint32_t size32 = readU32Be(header);
    const auto type = header.subspan(4, 4);

    std::size_t headerSize = 8;
    std::uint64_t boxSize = size32;
    if (size32 == 1) {
      if (span.size() - offset < 16) {
        st.malformed = true;
        return;
      }
      boxSize = readU64Be(span.subspan(offset + 8, 8));
      headerSize = 16;
    } else if (size32 == 0) {
      // ISO 14496-12：size==0（延伸至文件末尾）仅在顶层盒合法；子盒出现 size==0 属畸形截断
      if (depth != 0) {
        st.malformed = true;
        return;
      }
      boxSize = span.size() - offset;
    }

    // 用减法做边界判断（boxSize > span.size() - offset），彻底杜绝 64 位无符号加法回绕漏洞
    if (boxSize < headerSize || boxSize > span.size() - offset) {
      st.malformed = true;
      return;
    }
    const auto boxLen = static_cast<std::size_t>(boxSize);

    if (depth == 0) {
      if (fourccEquals(type, {'f', 't', 'y', 'p'})) st.seenFtyp = true;
      if (fourccEquals(type, {'m', 'o', 'o', 'v'})) st.seenMoov = true;
    }

    if (isForbiddenAtom(type)) {
      st.hits.push_back(fourccLabel(type));
    } else if (inMdia && fourccEquals(type, {'h', 'd', 'l', 'r'})) {
      // 校验 mdia/hdlr 仅允许 vide/soun 音视频轨；拒绝 gpmd/tmcd/meta/text 等隐藏数据轨
      const std::size_t payloadLen = boxLen - headerSize;
      if (payloadLen < 12) {
        st.malformed = true;
        return;
      }
      const auto handlerType = span.subspan(offset + headerSize + 8, 4);
      if (!isAllowedHandlerType(handlerType)) {
        st.hits.push_back("hdlr:" + fourccLabel(handlerType));
      }
    } else if (isContainerAtom(type)) {
      const bool childIsMdia = fourccEquals(type, {'m', 'd', 'i', 'a'});
      scanBoxes(span.subspan(offset + headerSize, boxLen - headerSize), depth + 1, childIsMdia, st);
      if (st.malformed) return;
    }

    offset += boxLen;
  }
}

// neutralizeBoxes：遍历框架同 scanBoxes，但遇到异常结构只是停止（break），不报错——是否合格交给随后的复检判断。
// 返回是否改写过字节。处理：可中和的违禁盒 → 类型改为 free 并清零载荷；占位盒 → 载荷非零则清零；容器盒 → 递归。
bool neutralizeBoxes(std::span<std::byte> span, int depth, std::size_t& boxCount) noexcept {
  if (depth > kMaxBoxDepth) return false;
  bool changed = false;
  std::size_t offset = 0;
  while (offset < span.size()) {
    if (span.size() - offset < 8 || ++boxCount > kMaxBoxCount) break;
    const auto header = span.subspan(offset, 8);
    const std::uint32_t size32 = readU32Be(header);
    const auto type = header.subspan(4, 4);

    std::size_t headerSize = 8;
    std::uint64_t boxSize = size32;
    if (size32 == 1) {
      if (span.size() - offset < 16) break;
      boxSize = readU64Be(span.subspan(offset + 8, 8));
      headerSize = 16;
    } else if (size32 == 0) {
      if (depth != 0) break;
      boxSize = span.size() - offset;
    }

    if (boxSize < headerSize || boxSize > span.size() - offset) break;
    const auto boxLen = static_cast<std::size_t>(boxSize);

    if (isForbiddenAtom(type) && !isUnneutralizableAtom(type)) {
      span[offset + 4] = std::byte{'f'};
      span[offset + 5] = std::byte{'r'};
      span[offset + 6] = std::byte{'e'};
      span[offset + 7] = std::byte{'e'};
      std::fill_n(span.data() + offset + headerSize, boxLen - headerSize, std::byte{0});
      changed = true;
    } else if (isPaddingAtom(type)) {
      // 清零已有 free/skip/wide 占位盒载荷，避免工具在占位区内遗留旧路径或标签残片
      const auto payload = span.subspan(offset + headerSize, boxLen - headerSize);
      const bool nonZero = std::any_of(payload.begin(), payload.end(), [](std::byte b) { return b != std::byte{0}; });
      if (nonZero) {
        std::fill(payload.begin(), payload.end(), std::byte{0});
        changed = true;
      }
    } else if (isContainerAtom(type)) {
      if (neutralizeBoxes(span.subspan(offset + headerSize, boxLen - headerSize), depth + 1, boxCount)) {
        changed = true;
      }
    }

    offset += boxLen;
  }
  return changed;
}

// ---------------------------------------------------------------- POSIX pread/pwrite 流式文件审计

// preadExact：从 offset 处读满 buf；遇到 EOF（pread 返回 0）或错误返回 false，EINTR 重试。
bool preadExact(int fd, std::uint64_t offset, std::span<std::byte> buf) noexcept {
  std::size_t done = 0;
  while (done < buf.size()) {
    const ssize_t n = ::pread(fd, buf.data() + done, buf.size() - done, static_cast<off_t>(offset + done));
    if (n > 0) {
      done += static_cast<std::size_t>(n);
    } else if (n < 0 && errno == EINTR) {
      continue;
    } else {
      return false;
    }
  }
  return true;
}

// pwriteExact：把 buf 全部写到 offset 处；出错返回 false，EINTR 重试。
bool pwriteExact(int fd, std::uint64_t offset, std::span<const std::byte> buf) noexcept {
  std::size_t done = 0;
  while (done < buf.size()) {
    const ssize_t n = ::pwrite(fd, buf.data() + done, buf.size() - done, static_cast<off_t>(offset + done));
    if (n > 0) {
      done += static_cast<std::size_t>(n);
    } else if (n < 0 && errno == EINTR) {
      continue;
    } else {
      return false;
    }
  }
  return true;
}

// zeroFileRange：从 offset 起写 len 个 0，每次最多 64 KiB（静态全零数组，不占栈）。
bool zeroFileRange(int fd, std::uint64_t offset, std::uint64_t len) noexcept {
  static constexpr std::array<std::byte, kZeroChunkBytes> kZeros{};
  std::uint64_t pos = offset;
  std::uint64_t left = len;
  while (left > 0) {
    const std::size_t step = static_cast<std::size_t>(std::min<std::uint64_t>(left, kZeros.size()));
    if (!pwriteExact(fd, pos, std::span<const std::byte>{kZeros.data(), step})) return false;
    pos += step;
    left -= step;
  }
  return true;
}

// scrubNonZeroRange：分块读出，只有含非零字节的块才写回 0（避免无谓写盘）；有写入则把 changed 置 true。
bool scrubNonZeroRange(int fd, std::uint64_t offset, std::uint64_t len, bool& changed) noexcept {
  std::array<std::byte, kZeroChunkBytes> buf{};
  static constexpr std::array<std::byte, kZeroChunkBytes> kZeros{};
  std::uint64_t pos = offset;
  std::uint64_t left = len;
  while (left > 0) {
    const std::size_t step = static_cast<std::size_t>(std::min<std::uint64_t>(left, buf.size()));
    if (!preadExact(fd, pos, std::span<std::byte>{buf.data(), step})) return false;
    const bool nonZero = std::any_of(buf.begin(), buf.begin() + static_cast<std::ptrdiff_t>(step),
                                     [](std::byte b) { return b != std::byte{0}; });
    if (nonZero) {
      if (!pwriteExact(fd, pos, std::span<const std::byte>{kZeros.data(), step})) return false;
      changed = true;
    }
    pos += step;
    left -= step;
  }
  return true;
}

// scanBoxesFile：scanBoxes 的文件版，遍历 [start, end) 区间。每个盒子只 pread 8 或 16 字节的盒头，
// 载荷（如几百 MB 的 mdat）按 size 直接跳过，内存占用恒定。步骤与 scanBoxes 的 ①–⑥ 一一对应。
void scanBoxesFile(int fd, std::uint64_t start, std::uint64_t end, int depth, bool inMdia, ScanState& st) {
  if (depth > kMaxBoxDepth) {
    st.malformed = true;
    return;
  }
  std::uint64_t offset = start;
  std::array<std::byte, 16> hdr{};
  while (offset < end) {
    if (end - offset < 8 || ++st.boxCount > kMaxBoxCount) {
      st.malformed = true;
      return;
    }
    if (!preadExact(fd, offset, std::span<std::byte>{hdr.data(), 8})) {
      st.malformed = true;
      return;
    }
    const std::uint32_t size32 = readU32Be(std::span<const std::byte>{hdr.data(), 4});
    const auto type = std::span<const std::byte>{hdr.data() + 4, 4};

    std::uint64_t headerSize = 8;
    std::uint64_t boxSize = size32;
    if (size32 == 1) {
      if (end - offset < 16 || !preadExact(fd, offset + 8, std::span<std::byte>{hdr.data() + 8, 8})) {
        st.malformed = true;
        return;
      }
      boxSize = readU64Be(std::span<const std::byte>{hdr.data() + 8, 8});
      headerSize = 16;
    } else if (size32 == 0) {
      if (depth != 0) {
        st.malformed = true;
        return;
      }
      boxSize = end - offset;
    }

    if (boxSize < headerSize || boxSize > end - offset) {
      st.malformed = true;
      return;
    }

    if (depth == 0) {
      if (fourccEquals(type, {'f', 't', 'y', 'p'})) st.seenFtyp = true;
      if (fourccEquals(type, {'m', 'o', 'o', 'v'})) st.seenMoov = true;
    }

    if (isForbiddenAtom(type)) {
      st.hits.push_back(fourccLabel(type));
    } else if (inMdia && fourccEquals(type, {'h', 'd', 'l', 'r'})) {
      const std::uint64_t payloadLen = boxSize - headerSize;
      if (payloadLen < 12) {
        st.malformed = true;
        return;
      }
      std::array<std::byte, 4> handlerType{};
      if (!preadExact(fd, offset + headerSize + 8, handlerType)) {
        st.malformed = true;
        return;
      }
      if (!isAllowedHandlerType(handlerType)) {
        st.hits.push_back("hdlr:" + fourccLabel(handlerType));
      }
    } else if (isContainerAtom(type)) {
      const bool childIsMdia = fourccEquals(type, {'m', 'd', 'i', 'a'});
      scanBoxesFile(fd, offset + headerSize, offset + boxSize, depth + 1, childIsMdia, st);
      if (st.malformed) return;
    }
    // 非容器盒（尤其是占文件 99.9% 的 mdat）直接步进跳过，零字节拷贝、O(1) 内存

    offset += boxSize;
  }
}

// neutralizeBoxesFile：neutralizeBoxes 的文件版。返回 false 只表示文件读写失败；结构异常只是停止遍历并返回 true。
// 可中和的违禁盒：pwrite 改写 4 字节类型为 free + 分块清零载荷；占位盒：仅清零非零块；容器盒：递归。
bool neutralizeBoxesFile(int fd,
                         std::uint64_t start,
                         std::uint64_t end,
                         int depth,
                         std::size_t& boxCount,
                         bool& changed) noexcept {
  if (depth > kMaxBoxDepth) return true;
  std::uint64_t offset = start;
  std::array<std::byte, 16> hdr{};
  static constexpr std::array<std::byte, 4> kFreeTag = {
      std::byte{'f'}, std::byte{'r'}, std::byte{'e'}, std::byte{'e'}};

  while (offset < end) {
    if (end - offset < 8 || ++boxCount > kMaxBoxCount) break;
    if (!preadExact(fd, offset, std::span<std::byte>{hdr.data(), 8})) return false;
    const std::uint32_t size32 = readU32Be(std::span<const std::byte>{hdr.data(), 4});
    const auto type = std::span<const std::byte>{hdr.data() + 4, 4};

    std::uint64_t headerSize = 8;
    std::uint64_t boxSize = size32;
    if (size32 == 1) {
      if (end - offset < 16) break;
      if (!preadExact(fd, offset + 8, std::span<std::byte>{hdr.data() + 8, 8})) return false;
      boxSize = readU64Be(std::span<const std::byte>{hdr.data() + 8, 8});
      headerSize = 16;
    } else if (size32 == 0) {
      if (depth != 0) break;
      boxSize = end - offset;
    }

    if (boxSize < headerSize || boxSize > end - offset) break;

    if (isForbiddenAtom(type) && !isUnneutralizableAtom(type)) {
      if (!pwriteExact(fd, offset + 4, kFreeTag)) return false;
      if (boxSize > headerSize && !zeroFileRange(fd, offset + headerSize, boxSize - headerSize)) return false;
      changed = true;
    } else if (isPaddingAtom(type)) {
      if (boxSize > headerSize && !scrubNonZeroRange(fd, offset + headerSize, boxSize - headerSize, changed)) {
        return false;
      }
    } else if (isContainerAtom(type)) {
      if (!neutralizeBoxesFile(fd, offset + headerSize, offset + boxSize, depth + 1, boxCount, changed)) return false;
    }

    offset += boxSize;
  }
  return true;
}

}  // namespace

// scanMp4Privacy：内存版入口。小于 16 字节直接判无效。
Mp4PrivacyScan scanMp4Privacy(std::span<const std::byte> data) {
  Mp4PrivacyScan out;
  if (data.size() < 16) return out;
  ScanState st;
  scanBoxes(data, 0, false, st);
  out.forbiddenAtoms = std::move(st.hits);
  out.validContainer = !st.malformed && st.seenFtyp && st.seenMoov;
  return out;
}

// neutralizeMp4Metadata：内存版原地中和，返回是否有改写。
bool neutralizeMp4Metadata(std::span<std::byte> data) noexcept {
  if (data.size() < 16) return false;
  std::size_t boxCount = 0;
  return neutralizeBoxes(data, 0, boxCount);
}

// scanMp4PrivacyFile：只读打开文件 → fstat 取文件大小 → 从顶层遍历。打开失败或文件过小返回无效结果（clean()==false）。
Mp4PrivacyScan scanMp4PrivacyFile(const std::filesystem::path& path) {
  Mp4PrivacyScan out;
  UniqueFd fd{::open(path.c_str(), O_RDONLY | O_CLOEXEC)};
  if (!fd) return out;
  struct stat stBuf {};
  if (::fstat(fd.get(), &stBuf) != 0 || stBuf.st_size < 16) return out;
  ScanState st;
  scanBoxesFile(fd.get(), 0, static_cast<std::uint64_t>(stBuf.st_size), 0, false, st);
  out.forbiddenAtoms = std::move(st.hits);
  out.validContainer = !st.malformed && st.seenFtyp && st.seenMoov;
  return out;
}

// neutralizeMp4MetadataFile：读写打开文件后原地中和。ok=false 表示打开/读写失败；changed 表示是否改写过字节。
NeutralizeFileResult neutralizeMp4MetadataFile(const std::filesystem::path& path) noexcept {
  NeutralizeFileResult res;
  UniqueFd fd{::open(path.c_str(), O_RDWR | O_CLOEXEC)};
  if (!fd) return res;
  struct stat stBuf {};
  if (::fstat(fd.get(), &stBuf) != 0 || stBuf.st_size < 16) return res;
  std::size_t boxCount = 0;
  bool changed = false;
  if (!neutralizeBoxesFile(fd.get(), 0, static_cast<std::uint64_t>(stBuf.st_size), 0, boxCount, changed)) {
    return res;
  }
  res.ok = true;
  res.changed = changed;
  return res;
}

}  // namespace gs::vid
