// 【测试导读】sigv4_test：SHA-256 / HMAC-SHA256 / SigV4 / S3 地址解析（src/sha256.cpp、src/sigv4.cpp）。
// 覆盖：SHA-256 标准向量（含 7 字节一块的流式喂入）、RFC 4231 HMAC 向量（含超长密钥分支）、SigV4 Authorization 头格式、
// path-style 与 virtual-hosted style 地址解析（默认端口剥离、大小写、路径前缀、空格与 + 的百分号编码）。
// 怎么跑：本机 cmake -S server/video-worker -B build -DGS_BUILD_WORKER=OFF && cmake --build build && ctest --test-dir build -R sigv4_test。
// 测试中的 accessKey/secretKey 均为本机开发用的假值，不是任何真实凭据。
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

  // SigV4：只断言格式（Credential 范围、SignedHeaders 列表、头数量），不比对具体签名值。
  // GET 无 content-type，因此 headers 为 x-amz-content-sha256、x-amz-date、Authorization 共 3 个。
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

  // V1.3-2：Path-Style（RustFS/R2）与 Virtual-Hosted Style（OSS/COS）目标地址与签名解析验证
  {
    const auto pathTarget =
        gs::vid::resolveS3ObjectTarget("http://rustfs:9000/", "gs-media", "staging/videos/a.mp4", true);
    CHECK(pathTarget.url == "http://rustfs:9000/gs-media/staging/videos/a.mp4");
    CHECK(pathTarget.host == "rustfs:9000");
    CHECK(pathTarget.canonicalUri == "/gs-media/staging/videos/a.mp4");

    const auto ossTarget = gs::vid::resolveS3ObjectTarget(
        "https://oss-cn-hongkong.aliyuncs.com/", "gs-media-prod", "/staging/videos/a.mp4", false);
    CHECK(ossTarget.url == "https://gs-media-prod.oss-cn-hongkong.aliyuncs.com/staging/videos/a.mp4");
    CHECK(ossTarget.host == "gs-media-prod.oss-cn-hongkong.aliyuncs.com");
    CHECK(ossTarget.canonicalUri == "/staging/videos/a.mp4");

    // 若 endpoint 已带桶前缀，不重复拼接
    const auto preTarget = gs::vid::resolveS3ObjectTarget(
        "https://gs-media-prod.oss-cn-hongkong.aliyuncs.com", "gs-media-prod", "videos/post/a.mp4", false);
    CHECK(preTarget.host == "gs-media-prod.oss-cn-hongkong.aliyuncs.com");
    CHECK(preTarget.canonicalUri == "/videos/post/a.mp4");

    // 显式默认端口 :443 / :80 必须剥离，path-prefix 与特殊字符 key 必须与 SigV4 编码一致
    const auto portTarget = gs::vid::resolveS3ObjectTarget(
        "HTTPS://OSS-CN-HONGKONG.ALIYUNCS.COM:443/", "gs-media", "videos/my clip+1.mp4", false);
    CHECK(portTarget.host == "gs-media.oss-cn-hongkong.aliyuncs.com");
    CHECK(portTarget.canonicalUri == "/videos/my clip+1.mp4");
    CHECK(portTarget.url == "https://gs-media.oss-cn-hongkong.aliyuncs.com/videos/my%20clip%2B1.mp4");

    const auto proxyTarget = gs::vid::resolveS3ObjectTarget(
        "http://proxy.internal:80/s3/", "gs-media", "staging/videos/a b.mp4", true);
    CHECK(proxyTarget.host == "proxy.internal");
    CHECK(proxyTarget.canonicalUri == "/s3/gs-media/staging/videos/a b.mp4");
    CHECK(proxyTarget.url == "http://proxy.internal/s3/gs-media/staging/videos/a%20b.mp4");

    const auto vhSigned = gs::vid::signAwsV4(gs::vid::SigV4Request{
        .method = "PUT",
        .host = ossTarget.host,
        .canonicalUri = ossTarget.canonicalUri,
        .region = "oss-cn-hongkong",
        .accessKey = "ak-test",
        .secretKey = "sk-test",
        .payloadSha256Hex = "UNSIGNED-PAYLOAD",
        .amzDate = "20261202T120000Z",
        .contentType = "video/mp4",
    });
    CHECK(vhSigned.authorization.find("Credential=ak-test/20261202/oss-cn-hongkong/s3/aws4_request") !=
          std::string::npos);
    CHECK(vhSigned.headers.size() == 4);
  }
  return 0;
}
