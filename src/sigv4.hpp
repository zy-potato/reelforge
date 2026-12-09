// 纯 C++20 AWS Signature V4 签名（path-style 访问容器内 RustFS/MinIO/R2；V1.3-2 起也支持 OSS/COS 的 virtual-hosted style）。
//
// 【文件导读】
// 解决什么问题：S3 兼容存储要求每个请求都带 AWS Signature Version 4 签名，证明请求者持有密钥且请求未被篡改。
// 整体位置：s3_client.cpp 在每次请求前调用 resolveS3ObjectTarget + formatAmzDateNow + signAwsV4；下游 sha256.cpp 提供哈希与 HMAC。
// 主要类型/函数：SigV4Request（签名输入）、SignedHeaders（签名输出）、S3ObjectTarget（URL/Host/CanonicalURI）、
// resolveS3ObjectTarget、signAwsV4、formatAmzDateNow。
// SigV4 签名四步（首次出现，实现见 sigv4.cpp）：
// ① 规范请求 CanonicalRequest = 方法 \n URI \n 查询串 \n 规范头部（小写名:值\n...）\n 签名头名列表 \n 请求体哈希；
// ② 待签字符串 StringToSign = "AWS4-HMAC-SHA256" \n 时间 \n 范围(日期/区域/s3/aws4_request) \n SHA256(规范请求)；
// ③ 派生签名密钥：kDate = HMAC("AWS4"+密钥, 日期) → kRegion = HMAC(kDate, 区域) → kService = HMAC(kRegion, "s3")
//    → kSigning = HMAC(kService, "aws4_request")；
// ④ 签名 = hex(HMAC(kSigning, StringToSign))，放进 Authorization 头。服务端用同样的步骤重算并比对。
#pragma once

#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace gs::vid {

// SigV4Request：签名所需的全部输入，成员都是 string_view（不拥有字符串），调用方须保证在 signAwsV4 返回前有效。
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

// SignedHeaders：签名结果。headers 是需要附加到 HTTP 请求上的全部头（content-type 可选、x-amz-content-sha256、x-amz-date、Authorization）。
struct SignedHeaders {
  std::string authorization;
  std::string amzDate;
  std::string payloadSha256;
  std::vector<std::pair<std::string, std::string>> headers;
};

// S3ObjectTarget：url 实际请求地址（路径已百分号编码）；host 参与签名的 Host 值；canonicalUri 未编码的路径（签名时再编码）。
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

// signAwsV4：amzDate 长度不足 8 时返回空结果。formatAmzDateNow：当前 UTC 时间，格式 YYYYMMDDTHHMMSSZ。
[[nodiscard]] SignedHeaders signAwsV4(const SigV4Request& req);
[[nodiscard]] std::string formatAmzDateNow();

}  // namespace gs::vid
