// 自包含流式 SHA-256 与零分配 HMAC-SHA256（FIPS 180-4 / RFC 2104）：
// 供 AWS SigV4 签名使用，全程栈上计算、零堆分配、真 noexcept，避免跨平台 OpenSSL 头文件耦合。
#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>

namespace gs::vid {

using Sha256Digest = std::array<std::uint8_t, 32>;

class Sha256Hasher {
 public:
  Sha256Hasher() noexcept = default;
  void update(std::span<const std::uint8_t> data) noexcept;
  [[nodiscard]] Sha256Digest finalize() noexcept;

 private:
  std::array<std::uint32_t, 8> state_{0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
                                      0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19};
  std::array<std::uint8_t, 64> buf_{};
  std::size_t bufLen_ = 0;
  std::uint64_t totalBytes_ = 0;
};

[[nodiscard]] Sha256Digest sha256(std::span<const std::uint8_t> data) noexcept;
[[nodiscard]] Sha256Digest hmacSha256(std::span<const std::uint8_t> key,
                                      std::span<const std::uint8_t> data) noexcept;
[[nodiscard]] std::string toHex(std::span<const std::uint8_t> bytes);
[[nodiscard]] std::string sha256Hex(std::string_view data);

}  // namespace gs::vid
