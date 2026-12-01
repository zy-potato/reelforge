#include <cstdint>
#include <cstdio>
#include <span>
#include <string>
#include <string_view>

#include "sha256.hpp"
#include "sigv4.hpp"

#define CHECK(expr)                                                          \
  do {                                                                       \
    if (!(expr)) {                                                           \
      std::fprintf(stderr, "CHECK failed: %s (%s:%d)\n", #expr, __FILE__, __LINE__); \
      return 1;                                                              \
    }                                                                        \
  } while (false)

namespace {

std::span<const std::uint8_t> bytesOf(std::string_view s) {
  return {reinterpret_cast<const std::uint8_t*>(s.data()), s.size()};
}

}  // namespace

int main() {
  // FIPS 180-4 & 分块流式一致性验证
  CHECK(gs::vid::sha256Hex("abc") ==
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");

  {
    const std::string msg = "abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq";
    gs::vid::Sha256Hasher streamHasher;
    for (std::size_t i = 0; i < msg.size(); i += 7) {
      const std::size_t n = (i + 7 <= msg.size()) ? 7 : (msg.size() - i);
      streamHasher.update(bytesOf(std::string_view{msg}.substr(i, n)));
    }
    CHECK(gs::vid::toHex(streamHasher.finalize()) ==
          "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1");
  }

  // RFC 4231 Test Case 2（零分配 HMAC-SHA256 官方向量）
  {
    const auto mac = gs::vid::hmacSha256(bytesOf("Jefe"), bytesOf("what do ya want for nothing?"));
    CHECK(gs::vid::toHex(mac) == "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843");
  }

  // RFC 4231 Test Case 6（超长 >64B 密钥哈希折叠分支）
  {
    const std::string longKey(131, '\xaa');
    const auto mac =
        gs::vid::hmacSha256(bytesOf(longKey), bytesOf("Test Using Larger Than Block-Size Key - Hash Key First"));
    CHECK(gs::vid::toHex(mac) == "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54");
  }

  const auto signedHdrs = gs::vid::signAwsV4(gs::vid::SigV4Request{
      .method = "GET",
      .host = "rustfs:9000",
      .canonicalUri = "/gs-media/staging/videos/123.mp4",
      .region = "us-east-1",
      .accessKey = "gravityslice",
      .secretKey = "gravityslice123",
      .payloadSha256Hex = "UNSIGNED-PAYLOAD",
      .amzDate = "20261130T120000Z",
      .contentType = {},
  });

  CHECK(signedHdrs.authorization.find("Credential=gravityslice/20261130/us-east-1/s3/aws4_request") !=
        std::string::npos);
  CHECK(signedHdrs.authorization.find("SignedHeaders=host;x-amz-content-sha256;x-amz-date") !=
        std::string::npos);
  CHECK(signedHdrs.authorization.find("Signature=") != std::string::npos);
  CHECK(signedHdrs.headers.size() == 3);
  return 0;
}
