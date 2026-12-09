// 自包含流式 SHA-256 与零分配 HMAC-SHA256（FIPS 180-4 / RFC 2104）：
// 供 AWS SigV4 签名使用，全程栈上计算、零堆分配、真 noexcept，避免跨平台 OpenSSL 头文件耦合。
//
// 【文件导读】
// 主要类型/函数：Sha256Hasher（流式：多次 update 后 finalize）、sha256（一次性）、hmacSha256、toHex（小写十六进制）、sha256Hex。
// 上游：sigv4.cpp（规范请求哈希与 HMAC 密钥派生）；tests/sigv4_test.cpp 用标准测试向量校验。
// SHA-256 概念（首次出现）：把任意长度输入压缩为 32 字节摘要的哈希函数。输入按 64 字节分块，
// 每块经 64 轮运算更新 8 个 32 位状态字；最后补位（0x80 + 若干 0 + 64 位原始比特长度）凑满整块再处理。
// HMAC（首次出现）：带密钥的消息认证码，HMAC(K, m) = H((K' ⊕ opad) ‖ H((K' ⊕ ipad) ‖ m))，
// K' 为补零到 64 字节（过长则先哈希）的密钥，ipad = 0x36 重复、opad = 0x5c 重复。
#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>

namespace gs::vid {

using Sha256Digest = std::array<std::uint8_t, 32>;

// Sha256Hasher：流式哈希器，值语义、栈上分配。state_ 为 8 个状态字（初值是 FIPS 180-4 规定的常量）；
// buf_/bufLen_ 缓存不足 64 字节的尾部数据；totalBytes_ 累计输入长度（补位时需要）。
// 线程安全：单个对象不可并发使用；finalize 后不应再 update。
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
