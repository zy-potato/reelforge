// 纯 C++20 AWS Signature V4 签名（path-style 访问容器内 RustFS/MinIO）。
#pragma once

#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace gs::vid {

struct SigV4Request {
  std::string_view method;
  std::string_view host;         // 如 rustfs:9000
  std::string_view canonicalUri; // 如 /gs-media/staging/videos/abc.mp4
  std::string_view region;
  std::string_view accessKey;
  std::string_view secretKey;
  std::string_view payloadSha256Hex; // UNSIGNED-PAYLOAD 或 64 位小写 hex
  std::string_view amzDate;          // YYYYMMDDTHHMMSSZ
  std::string_view contentType;      // PUT 可选
};

struct SignedHeaders {
  std::string authorization;
  std::string amzDate;
  std::string payloadSha256;
  std::vector<std::pair<std::string, std::string>> headers;
};

struct S3ObjectTarget {
  std::string url;
  std::string host;
  std::string canonicalUri;
};

// V1.3-2：统一解析 Path-Style（RustFS/R2）与 Virtual-Hosted Style（阿里云 OSS / 腾讯云 COS）
[[nodiscard]] S3ObjectTarget resolveS3ObjectTarget(std::string_view endpoint,
                                                   std::string_view bucket,
                                                   std::string_view key,
                                                   bool forcePathStyle);

[[nodiscard]] SignedHeaders signAwsV4(const SigV4Request& req);
[[nodiscard]] std::string formatAmzDateNow();

}  // namespace gs::vid
