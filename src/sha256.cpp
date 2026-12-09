// 【文件导读】SHA-256 与 HMAC-SHA256 的实现（概念见 sha256.hpp 导读）。
// 阅读顺序：compress（单块压缩）→ Sha256Hasher::update（分块与缓冲）→ finalize（补位）→ hmacSha256。
#include "sha256.hpp"

#include <algorithm>
#include <bit>
#include <cstring>

namespace gs::vid {
namespace {

// kK：64 轮各自使用的轮常量（前 64 个素数立方根小数部分的前 32 位），由标准规定。
constexpr std::array<std::uint32_t, 64> kK = {
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2};

// compress：处理一个 64 字节块，更新状态 h。
// ① 把块按大端解析为 16 个 32 位字，并扩展为 64 个字的消息调度表 w；
// ② 用 8 个工作变量 a..h 做 64 轮混合（std::rotr 为循环右移，C++20 <bit>）；
// ③ 把结果加回状态。
void compress(std::array<std::uint32_t, 8>& h, std::span<const std::uint8_t, 64> block) noexcept {
  std::array<std::uint32_t, 64> w{};
  for (std::size_t i = 0; i < 16; ++i) {
    w[i] = (std::uint32_t{block[i * 4]} << 24) | (std::uint32_t{block[i * 4 + 1]} << 16) |
           (std::uint32_t{block[i * 4 + 2]} << 8) | std::uint32_t{block[i * 4 + 3]};
  }
  for (std::size_t i = 16; i < 64; ++i) {
    const auto s0 = std::rotr(w[i - 15], 7) ^ std::rotr(w[i - 15], 18) ^ (w[i - 15] >> 3);
    const auto s1 = std::rotr(w[i - 2], 17) ^ std::rotr(w[i - 2], 19) ^ (w[i - 2] >> 10);
    w[i] = w[i - 16] + s0 + w[i - 7] + s1;
  }
  auto [a, b, c, d, e, f, g, hh] = h;
  for (std::size_t i = 0; i < 64; ++i) {
    const auto s1 = std::rotr(e, 6) ^ std::rotr(e, 11) ^ std::rotr(e, 25);
    const auto ch = (e & f) ^ (~e & g);
    const auto t1 = hh + s1 + ch + kK[i] + w[i];
    const auto s0 = std::rotr(a, 2) ^ std::rotr(a, 13) ^ std::rotr(a, 22);
    const auto maj = (a & b) ^ (a & c) ^ (b & c);
    const auto t2 = s0 + maj;
    hh = g;
    g = f;
    f = e;
    e = d + t1;
    d = c;
    c = b;
    b = a;
    a = t1 + t2;
  }
  h[0] += a;
  h[1] += b;
  h[2] += c;
  h[3] += d;
  h[4] += e;
  h[5] += f;
  h[6] += g;
  h[7] += hh;
}

}  // namespace

// update：① 若缓冲区有残留，先补满 64 字节并压缩；② 直接对输入中完整的 64 字节块压缩（不拷贝）；③ 剩余不足一块的数据存入缓冲区。
void Sha256Hasher::update(std::span<const std::uint8_t> data) noexcept {
  totalBytes_ += data.size();
  std::size_t off = 0;

  if (bufLen_ > 0) {
    const std::size_t need = 64 - bufLen_;
    const std::size_t take = std::min(need, data.size());
    std::memcpy(buf_.data() + bufLen_, data.data(), take);
    bufLen_ += take;
    off += take;
    if (bufLen_ == 64) {
      compress(state_, std::span<const std::uint8_t, 64>{buf_.data(), 64});
      bufLen_ = 0;
    }
  }

  for (; off + 64 <= data.size(); off += 64) {
    compress(state_, data.subspan(off).first<64>());
  }

  const std::size_t rem = data.size() - off;
  if (rem > 0) {
    std::memcpy(buf_.data(), data.data() + off, rem);
    bufLen_ = rem;
  }
}

// finalize：在残留数据后追加 0x80，末尾 8 字节写入大端比特长度；残留 + 1 + 8 超过 64 字节时需要两个块。
// 最后把 8 个状态字按大端输出为 32 字节摘要。
Sha256Digest Sha256Hasher::finalize() noexcept {
  const std::uint64_t bitLen = totalBytes_ * 8;
  std::array<std::uint8_t, 128> tail{};
  if (bufLen_ > 0) std::memcpy(tail.data(), buf_.data(), bufLen_);
  tail[bufLen_] = 0x80;
  const std::size_t tailLen = (bufLen_ + 1 + 8 <= 64) ? 64 : 128;
  for (std::size_t i = 0; i < 8; ++i) {
    tail[tailLen - 1 - i] = static_cast<std::uint8_t>(bitLen >> (8 * i));
  }
  compress(state_, std::span<const std::uint8_t, 64>{tail.data(), 64});
  if (tailLen == 128) compress(state_, std::span<const std::uint8_t, 64>{tail.data() + 64, 64});

  Sha256Digest out{};
  for (std::size_t i = 0; i < 8; ++i) {
    out[i * 4] = static_cast<std::uint8_t>(state_[i] >> 24);
    out[i * 4 + 1] = static_cast<std::uint8_t>(state_[i] >> 16);
    out[i * 4 + 2] = static_cast<std::uint8_t>(state_[i] >> 8);
    out[i * 4 + 3] = static_cast<std::uint8_t>(state_[i]);
  }
  return out;
}

Sha256Digest sha256(std::span<const std::uint8_t> data) noexcept {
  Sha256Hasher h;
  h.update(data);
  return h.finalize();
}

// hmacSha256：按 RFC 2104 计算。密钥长于 64 字节先哈希为 32 字节，然后补零到 64 字节得到 kPad。
Sha256Digest hmacSha256(std::span<const std::uint8_t> key,
                        std::span<const std::uint8_t> data) noexcept {
  std::array<std::uint8_t, 64> kPad{};
  if (key.size() > 64) {
    const auto hashed = sha256(key);
    std::memcpy(kPad.data(), hashed.data(), 32);
  } else if (!key.empty()) {
    std::memcpy(kPad.data(), key.data(), key.size());
  }

  // 流式分块吸收 ipad 与消息体：零 std::vector 堆分配、零消息拷贝，严格满足 noexcept 契约
  std::array<std::uint8_t, 64> ipad{};
  for (std::size_t i = 0; i < 64; ++i) ipad[i] = kPad[i] ^ 0x36;
  Sha256Hasher inner;
  inner.update(ipad);
  inner.update(data);
  const auto innerHash = inner.finalize();

  std::array<std::uint8_t, 64> opad{};
  for (std::size_t i = 0; i < 64; ++i) opad[i] = kPad[i] ^ 0x5c;
  Sha256Hasher outer;
  outer.update(opad);
  outer.update(innerHash);
  return outer.finalize();
}

// toHex：每字节输出两个小写十六进制字符（SigV4 要求小写）。
std::string toHex(std::span<const std::uint8_t> bytes) {
  static constexpr char kHex[] = "0123456789abcdef";
  std::string out(bytes.size() * 2, '\0');
  for (std::size_t i = 0; i < bytes.size(); ++i) {
    out[i * 2] = kHex[bytes[i] >> 4];
    out[i * 2 + 1] = kHex[bytes[i] & 0x0f];
  }
  return out;
}

std::string sha256Hex(std::string_view data) {
  const auto digest = sha256({reinterpret_cast<const std::uint8_t*>(data.data()), data.size()});
  return toHex(digest);
}

}  // namespace gs::vid
