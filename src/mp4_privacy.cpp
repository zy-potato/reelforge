#include "mp4_privacy.hpp"

#include <algorithm>
#include <array>
#include <cstdint>
#include <string_view>

namespace gs::vid {
namespace {

constexpr int kMaxBoxDepth = 16;
constexpr std::size_t kMaxBoxCount = 100'000;

std::uint32_t readU32Be(std::span<const std::byte> s) noexcept {
  return (static_cast<std::uint32_t>(std::to_integer<std::uint8_t>(s[0])) << 24) |
         (static_cast<std::uint32_t>(std::to_integer<std::uint8_t>(s[1])) << 16) |
         (static_cast<std::uint32_t>(std::to_integer<std::uint8_t>(s[2])) << 8) |
         static_cast<std::uint32_t>(std::to_integer<std::uint8_t>(s[3]));
}

std::uint64_t readU64Be(std::span<const std::byte> s) noexcept {
  return (static_cast<std::uint64_t>(readU32Be(s)) << 32) | readU32Be(s.subspan(4));
}

bool fourccEquals(std::span<const std::byte> type, std::array<std::uint8_t, 4> expected) noexcept {
  return std::to_integer<std::uint8_t>(type[0]) == expected[0] &&
         std::to_integer<std::uint8_t>(type[1]) == expected[1] &&
         std::to_integer<std::uint8_t>(type[2]) == expected[2] &&
         std::to_integer<std::uint8_t>(type[3]) == expected[3];
}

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

bool isUnneutralizableAtom(std::span<const std::byte> type) noexcept {
  // cmov（压缩头）与 gps （mdat 内轨迹索引）即使抹掉盒子头也无法保证干净或可播，保留原标签让复检直接拦截
  return fourccEquals(type, {'c', 'm', 'o', 'v'}) || fourccEquals(type, {'g', 'p', 's', ' '});
}

bool isPaddingAtom(std::span<const std::byte> type) noexcept {
  return fourccEquals(type, {'f', 'r', 'e', 'e'}) || fourccEquals(type, {'s', 'k', 'i', 'p'}) ||
         fourccEquals(type, {'w', 'i', 'd', 'e'});
}

// 递归下钻的全部 ISO-BMFF 容器盒（与前端 src/lib/videoMetadata.ts BOX_CONTAINERS 对齐）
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

struct ScanState {
  std::size_t boxCount = 0;
  bool malformed = false;
  bool seenFtyp = false;
  bool seenMoov = false;
  std::vector<std::string> hits;
};

void scanBoxes(std::span<const std::byte> span, int depth, ScanState& st) {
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
    } else if (isContainerAtom(type)) {
      scanBoxes(span.subspan(offset + headerSize, boxLen - headerSize), depth + 1, st);
      if (st.malformed) return;
    }

    offset += boxLen;
  }
}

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

}  // namespace

Mp4PrivacyScan scanMp4Privacy(std::span<const std::byte> data) {
  Mp4PrivacyScan out;
  if (data.size() < 16) return out;
  ScanState st;
  scanBoxes(data, 0, st);
  out.forbiddenAtoms = std::move(st.hits);
  out.validContainer = !st.malformed && st.seenFtyp && st.seenMoov;
  return out;
}

bool neutralizeMp4Metadata(std::span<std::byte> data) noexcept {
  if (data.size() < 16) return false;
  std::size_t boxCount = 0;
  return neutralizeBoxes(data, 0, boxCount);
}

}  // namespace gs::vid
