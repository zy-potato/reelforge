// 【文件导读】SigV4 签名与 S3 地址解析的实现（签名四步见 sigv4.hpp 导读）。
// 函数清单：asBytes、encodeUriPath（内部工具）；formatAmzDateNow、resolveS3ObjectTarget、signAwsV4（公开）。
// 阅读顺序：resolveS3ObjectTarget → signAwsV4。
#include "sigv4.hpp"

#include <cctype>
#include <chrono>
#include <ctime>
#include <span>

#include "sha256.hpp"

namespace gs::vid {
namespace {

// asBytes：把字符串视图按字节重新解释为 uint8_t 视图（不拷贝），供哈希函数使用。
std::span<const std::uint8_t> asBytes(std::string_view s) noexcept {
  return {reinterpret_cast<const std::uint8_t*>(s.data()), s.size()};
}

// encodeUriPath：按 RFC 3986 百分号编码 URI 路径：字母数字与 -_.~ 以及路径分隔符 / 原样保留，其余字节编码为 %XX（大写十六进制）。
// S3 的 CanonicalURI 只编码一次，与实际请求 URL 中的路径必须逐字节一致，否则签名校验失败。
std::string encodeUriPath(std::string_view raw) {
  static constexpr char kHex[] = "0123456789ABCDEF";
  std::string out;
  out.reserve(raw.size());
  for (unsigned char c : raw) {
    const bool unreserved = (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') ||
                            c == '-' || c == '_' || c == '.' || c == '~' || c == '/';
    if (unreserved) {
      out.push_back(static_cast<char>(c));
    } else {
      out.push_back('%');
      out.push_back(kHex[c >> 4]);
      out.push_back(kHex[c & 0x0f]);
    }
  }
  return out;
}

}  // namespace

// formatAmzDateNow：取当前 UTC 时间（gmtime_r 线程安全）并格式化。服务器会拒绝与其时钟相差过大（通常 15 分钟）的签名。
std::string formatAmzDateNow() {
  const auto secs = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
  std::tm tm{};
  gmtime_r(&secs, &tm);
  char buf[20];
  std::strftime(buf, sizeof(buf), "%Y%m%dT%H%M%SZ", &tm);
  return std::string{buf};
}

// 解析 S3 对象目标地址：
// - 规范化 scheme/host（小写并剥离默认端口 http:80 / https:443，确保与 libcurl 实际发出的 Host 头一致）；
// - forcePathStyle = true：保留 endpoint 路径前缀，canonicalUri = <basePath>/<bucket>/<key>；
// - forcePathStyle = false（OSS/COS Virtual-Hosted Style）：
//   Host = <bucket>.<host>（若已带桶前缀则不重复拼接），canonicalUri = /<key>；
// - target.url 路径段按 encodeUriPath 编码，与 signAwsV4 签名时的 CanonicalURI 字节级一致。
// 步骤：① 去掉 endpoint 末尾 / 与 key 开头 /；② 拆出 scheme、host、basePath；③ scheme/host 转小写并去掉默认端口；
// ④ 按 path-style 或 virtual-hosted style 拼出 host 与 canonicalUri，url 中的路径使用编码后的形式。
S3ObjectTarget resolveS3ObjectTarget(std::string_view endpoint,
                                     std::string_view bucket,
                                     std::string_view key,
                                     bool forcePathStyle) {
  while (!endpoint.empty() && endpoint.back() == '/') endpoint.remove_suffix(1);
  while (!key.empty() && key.front() == '/') key.remove_prefix(1);

  std::string scheme = "http";
  std::string_view rest = endpoint;
  if (const auto pos = endpoint.find("://"); pos != std::string_view::npos) {
    scheme.assign(endpoint.substr(0, pos));
    for (char& c : scheme) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    rest = endpoint.substr(pos + 3);
  }
  const auto slash = rest.find('/');
  const std::string_view rawHost = (slash == std::string_view::npos) ? rest : rest.substr(0, slash);
  std::string_view basePath = (slash == std::string_view::npos) ? std::string_view{} : rest.substr(slash);
  while (!basePath.empty() && basePath.back() == '/') basePath.remove_suffix(1);

  std::string hostPart{rawHost};
  for (char& c : hostPart) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  if (scheme == "http" && hostPart.ends_with(":80")) {
    hostPart.resize(hostPart.size() - 3);
  } else if (scheme == "https" && hostPart.ends_with(":443")) {
    hostPart.resize(hostPart.size() - 4);
  }

  if (forcePathStyle) {
    const std::string canonicalUri =
        std::string{basePath} + "/" + std::string{bucket} + "/" + std::string{key};
    return S3ObjectTarget{
        .url = scheme + "://" + hostPart + encodeUriPath(canonicalUri),
        .host = hostPart,
        .canonicalUri = canonicalUri,
    };
  }

  const std::string prefix = std::string{bucket} + ".";
  const std::string vhHost = hostPart.starts_with(prefix) ? hostPart : (prefix + hostPart);
  const std::string canonicalUri = "/" + std::string{key};
  return S3ObjectTarget{
      .url = scheme + "://" + vhHost + encodeUriPath(canonicalUri),
      .host = vhHost,
      .canonicalUri = canonicalUri,
  };
}

// signAwsV4 步骤：
// ① 组装规范头部（按名字字母序：content-type（可选）、host、x-amz-content-sha256、x-amz-date）及签名头名列表；
// ② 组装规范请求（本项目无查询串，所以 URI 之后是空行）；
// ③ 组装待签字符串；④ 链式 HMAC 派生签名密钥；⑤ 计算签名并拼出 Authorization 头。
// host 头不放进 outHeaders：libcurl 会根据 URL 自动发送同样的 Host 值。
SignedHeaders signAwsV4(const SigV4Request& req) {
  if (req.amzDate.size() < 8) return {};
  const std::string_view dateStamp = req.amzDate.substr(0, 8);
  const std::string uri = encodeUriPath(req.canonicalUri);

  std::string canonicalHeaders;
  std::string signedHeaderNames;
  std::vector<std::pair<std::string, std::string>> outHeaders;

  if (!req.contentType.empty()) {
    canonicalHeaders = "content-type:" + std::string{req.contentType} + "\n";
    signedHeaderNames = "content-type;";
    outHeaders.emplace_back("content-type", std::string{req.contentType});
  }
  canonicalHeaders += "host:" + std::string{req.host} + "\n";
  canonicalHeaders += "x-amz-content-sha256:" + std::string{req.payloadSha256Hex} + "\n";
  canonicalHeaders += "x-amz-date:" + std::string{req.amzDate} + "\n";
  signedHeaderNames += "host;x-amz-content-sha256;x-amz-date";

  outHeaders.emplace_back("x-amz-content-sha256", std::string{req.payloadSha256Hex});
  outHeaders.emplace_back("x-amz-date", std::string{req.amzDate});

  std::string canonicalRequest;
  canonicalRequest.reserve(256);
  canonicalRequest += req.method;
  canonicalRequest += '\n';
  canonicalRequest += uri;
  canonicalRequest += "\n\n";
  canonicalRequest += canonicalHeaders;
  canonicalRequest += '\n';
  canonicalRequest += signedHeaderNames;
  canonicalRequest += '\n';
  canonicalRequest += req.payloadSha256Hex;

  const std::string scope =
      std::string{dateStamp} + "/" + std::string{req.region} + "/s3/aws4_request";
  const std::string stringToSign = "AWS4-HMAC-SHA256\n" + std::string{req.amzDate} + "\n" + scope + "\n" +
                                   sha256Hex(canonicalRequest);

  const std::string initialKey = "AWS4" + std::string{req.secretKey};
  const auto kDate = hmacSha256(asBytes(initialKey), asBytes(dateStamp));
  const auto kRegion = hmacSha256(kDate, asBytes(req.region));
  const auto kService = hmacSha256(kRegion, asBytes("s3"));
  const auto kSigning = hmacSha256(kService, asBytes("aws4_request"));
  const auto signature = toHex(hmacSha256(kSigning, asBytes(stringToSign)));

  const std::string auth = "AWS4-HMAC-SHA256 Credential=" + std::string{req.accessKey} + "/" + scope +
                           ", SignedHeaders=" + signedHeaderNames + ", Signature=" + signature;
  outHeaders.emplace_back("Authorization", auth);

  return SignedHeaders{
      .authorization = auth,
      .amzDate = std::string{req.amzDate},
      .payloadSha256 = std::string{req.payloadSha256Hex},
      .headers = std::move(outHeaders),
  };
}

}  // namespace gs::vid
