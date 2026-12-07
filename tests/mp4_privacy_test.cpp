#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <vector>

#include "mp4_privacy.hpp"

#define CHECK(expr)                                                          \
  do {                                                                       \
    if (!(expr)) {                                                           \
      std::fprintf(stderr, "CHECK failed: %s (%s:%d)\n", #expr, __FILE__, __LINE__); \
      return 1;                                                              \
    }                                                                        \
  } while (false)

namespace {

void pushU32(std::vector<std::byte>& out, std::uint32_t v) {
  out.push_back(static_cast<std::byte>((v >> 24) & 0xff));
  out.push_back(static_cast<std::byte>((v >> 16) & 0xff));
  out.push_back(static_cast<std::byte>((v >> 8) & 0xff));
  out.push_back(static_cast<std::byte>(v & 0xff));
}

void pushU64(std::vector<std::byte>& out, std::uint64_t v) {
  pushU32(out, static_cast<std::uint32_t>(v >> 32));
  pushU32(out, static_cast<std::uint32_t>(v & 0xffffffffu));
}

std::vector<std::byte> makeAtom(std::uint8_t a, std::uint8_t b, std::uint8_t c, std::uint8_t d,
                                const std::vector<std::byte>& payload) {
  std::vector<std::byte> box;
  pushU32(box, static_cast<std::uint32_t>(8 + payload.size()));
  box.push_back(static_cast<std::byte>(a));
  box.push_back(static_cast<std::byte>(b));
  box.push_back(static_cast<std::byte>(c));
  box.push_back(static_cast<std::byte>(d));
  box.insert(box.end(), payload.begin(), payload.end());
  return box;
}

std::vector<std::byte> makeHdlrPayload(char a, char b, char c, char d) {
  // FullBox(4) + pre_defined(4) + handler_type(4)
  return {std::byte{0}, std::byte{0}, std::byte{0}, std::byte{0},
          std::byte{0}, std::byte{0}, std::byte{0}, std::byte{0},
          std::byte{static_cast<unsigned char>(a)}, std::byte{static_cast<unsigned char>(b)},
          std::byte{static_cast<unsigned char>(c)}, std::byte{static_cast<unsigned char>(d)}};
}

}  // namespace

int main() {
  // 1. 干净 MP4 容器（含 vide 轨道）放行
  {
    const auto ftyp = makeAtom('f', 't', 'y', 'p', {std::byte{'i'}, std::byte{'s'}, std::byte{'o'}, std::byte{'m'}});
    const auto mvhd = makeAtom('m', 'v', 'h', 'd', {std::byte{0}, std::byte{0}, std::byte{0}, std::byte{0}});
    const auto hdlr = makeAtom('h', 'd', 'l', 'r', makeHdlrPayload('v', 'i', 'd', 'e'));
    const auto mdia = makeAtom('m', 'd', 'i', 'a', hdlr);
    const auto trak = makeAtom('t', 'r', 'a', 'k', mdia);
    std::vector<std::byte> moovPayload = mvhd;
    moovPayload.insert(moovPayload.end(), trak.begin(), trak.end());
    const auto moov = makeAtom('m', 'o', 'o', 'v', moovPayload);
    std::vector<std::byte> mp4 = ftyp;
    mp4.insert(mp4.end(), moov.begin(), moov.end());

    const auto scan = gs::vid::scanMp4Privacy(mp4);
    CHECK(scan.clean());
    CHECK(scan.forbiddenAtoms.empty());
  }

  // 2. udta/©xyz 与顶层 uuid 扩展盒拦截并可原地中和，且已有 free 盒残余非零字节被一并清零
  {
    const auto ftyp = makeAtom('f', 't', 'y', 'p', {std::byte{'i'}, std::byte{'s'}, std::byte{'o'}, std::byte{'m'}});
    const auto dirtyFree = makeAtom('f', 'r', 'e', 'e', {std::byte{'G'}, std::byte{'P'}, std::byte{'S'}});
    const auto uuid = makeAtom('u', 'u', 'i', 'd', std::vector<std::byte>(20, std::byte{0x42}));
    const auto xyz = makeAtom(0xa9, 'x', 'y', 'z', {std::byte{'+'}, std::byte{'3'}, std::byte{'1'}});
    const auto udta = makeAtom('u', 'd', 't', 'a', xyz);
    const auto moov = makeAtom('m', 'o', 'o', 'v', udta);
    std::vector<std::byte> mp4 = ftyp;
    mp4.insert(mp4.end(), dirtyFree.begin(), dirtyFree.end());
    mp4.insert(mp4.end(), uuid.begin(), uuid.end());
    mp4.insert(mp4.end(), moov.begin(), moov.end());

    const auto scan = gs::vid::scanMp4Privacy(mp4);
    CHECK(!scan.clean());
    CHECK(scan.forbiddenAtoms.size() == 2);

    CHECK(gs::vid::neutralizeMp4Metadata(mp4));
    const auto cleanScan = gs::vid::scanMp4Privacy(mp4);
    CHECK(cleanScan.clean());
    // 确认 free 载荷已被抹零
    CHECK(mp4[ftyp.size() + 8] == std::byte{0});
  }

  // 3. 截断尾部字节与 64 位长度整数溢出（size32=1, size64=UINT64_MAX）必须判定 malformed 拒收
  {
    const auto ftyp = makeAtom('f', 't', 'y', 'p', {std::byte{'i'}, std::byte{'s'}, std::byte{'o'}, std::byte{'m'}});
    const auto mvhd = makeAtom('m', 'v', 'h', 'd', {std::byte{0}, std::byte{0}, std::byte{0}, std::byte{0}});
    const auto moov = makeAtom('m', 'o', 'o', 'v', mvhd);
    std::vector<std::byte> truncated = ftyp;
    truncated.insert(truncated.end(), moov.begin(), moov.end());
    // 追加恶意 64-bit boxSize = 0xFFFFFFFFFFFFFFFF 企图触发 offset + boxSize 溢出
    pushU32(truncated, 1);
    truncated.push_back(std::byte{'u'});
    truncated.push_back(std::byte{'d'});
    truncated.push_back(std::byte{'t'});
    truncated.push_back(std::byte{'a'});
    pushU64(truncated, 0xffffffffffffffffULL);

    const auto scan = gs::vid::scanMp4Privacy(truncated);
    CHECK(!scan.validContainer);
    CHECK(!scan.clean());
  }

  // 4. cmov（压缩头）与 gpso（mdat 内 GPS 偏移索引）无法安全中和，即使调用 neutralize 仍须被 scan 拒收
  {
    const auto ftyp = makeAtom('f', 't', 'y', 'p', {std::byte{'i'}, std::byte{'s'}, std::byte{'o'}, std::byte{'m'}});
    const auto cmov = makeAtom('c', 'm', 'o', 'v', {std::byte{1}, std::byte{2}, std::byte{3}, std::byte{4}});
    const auto moov = makeAtom('m', 'o', 'o', 'v', cmov);
    std::vector<std::byte> mp4 = ftyp;
    mp4.insert(mp4.end(), moov.begin(), moov.end());

    (void)gs::vid::neutralizeMp4Metadata(mp4);
    const auto scan = gs::vid::scanMp4Privacy(mp4);
    CHECK(!scan.clean());
  }
  {
    const auto ftyp = makeAtom('f', 't', 'y', 'p', {std::byte{'i'}, std::byte{'s'}, std::byte{'o'}, std::byte{'m'}});
    const auto gpso = makeAtom('g', 'p', 's', 'o', {std::byte{1}, std::byte{2}, std::byte{3}, std::byte{4}});
    const auto moov = makeAtom('m', 'o', 'o', 'v', gpso);
    std::vector<std::byte> mp4 = ftyp;
    mp4.insert(mp4.end(), moov.begin(), moov.end());

    (void)gs::vid::neutralizeMp4Metadata(mp4);
    const auto scan = gs::vid::scanMp4Privacy(mp4);
    CHECK(!scan.clean());
  }

  // 5. 非音视频轨（如 GoPro/相机 gpmd GPS 元数据轨）必须被拒收
  {
    const auto ftyp = makeAtom('f', 't', 'y', 'p', {std::byte{'i'}, std::byte{'s'}, std::byte{'o'}, std::byte{'m'}});
    const auto hdlr = makeAtom('h', 'd', 'l', 'r', makeHdlrPayload('g', 'p', 'm', 'd'));
    const auto mdia = makeAtom('m', 'd', 'i', 'a', hdlr);
    const auto trak = makeAtom('t', 'r', 'a', 'k', mdia);
    const auto moov = makeAtom('m', 'o', 'o', 'v', trak);
    std::vector<std::byte> mp4 = ftyp;
    mp4.insert(mp4.end(), moov.begin(), moov.end());

    const auto scan = gs::vid::scanMp4Privacy(mp4);
    CHECK(!scan.clean());
    CHECK(scan.forbiddenAtoms.size() == 1);
  }

  // 6. 流式文件版 neutralizeMp4MetadataFile + scanMp4PrivacyFile：跳过 mdat、原地清零 udta/free
  {
    const auto ftyp = makeAtom('f', 't', 'y', 'p', {std::byte{'i'}, std::byte{'s'}, std::byte{'o'}, std::byte{'m'}});
    const auto dirtyFree = makeAtom('f', 'r', 'e', 'e', {std::byte{'L'}, std::byte{'O'}, std::byte{'C'}});
    const auto udta = makeAtom('u', 'd', 't', 'a', {std::byte{'+'}, std::byte{'3'}, std::byte{'1'}});
    const auto hdlr = makeAtom('h', 'd', 'l', 'r', makeHdlrPayload('v', 'i', 'd', 'e'));
    const auto trak = makeAtom('t', 'r', 'a', 'k', makeAtom('m', 'd', 'i', 'a', hdlr));
    std::vector<std::byte> moovPayload = trak;
    moovPayload.insert(moovPayload.end(), udta.begin(), udta.end());
    const auto moov = makeAtom('m', 'o', 'o', 'v', moovPayload);
    const auto mdat = makeAtom('m', 'd', 'a', 't', std::vector<std::byte>(128 * 1024, std::byte{0x5a}));

    std::vector<std::byte> mp4 = ftyp;
    mp4.insert(mp4.end(), dirtyFree.begin(), dirtyFree.end());
    mp4.insert(mp4.end(), moov.begin(), moov.end());
    mp4.insert(mp4.end(), mdat.begin(), mdat.end());

    const auto tmpPath = std::filesystem::temp_directory_path() / "gs_mp4_privacy_stream_test.mp4";
    {
      std::ofstream ofs(tmpPath, std::ios::binary | std::ios::trunc);
      ofs.write(reinterpret_cast<const char*>(mp4.data()), static_cast<std::streamsize>(mp4.size()));
    }
    CHECK(!gs::vid::scanMp4PrivacyFile(tmpPath).clean());
    const auto neut = gs::vid::neutralizeMp4MetadataFile(tmpPath);
    CHECK(neut.ok);
    CHECK(neut.changed);
    const auto after = gs::vid::scanMp4PrivacyFile(tmpPath);
    CHECK(after.clean());
    std::error_code ec;
    std::filesystem::remove(tmpPath, ec);
  }

  return 0;
}
