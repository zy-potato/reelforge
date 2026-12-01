#include "sigv4.hpp"

#include <chrono>
#include <ctime>
#include <span>

#include "sha256.hpp"

namespace gs::vid {
namespace {

std::span<const std::uint8_t> asBytes(std::string_view s) noexcept {
  return {reinterpret_cast<const std::uint8_t*>(s.data()), s.size()};
}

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

std::string formatAmzDateNow() {
  const auto secs = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
  std::tm tm{};
  gmtime_r(&secs, &tm);
  char buf[20];
  std::strftime(buf, sizeof(buf), "%Y%m%dT%H%M%SZ", &tm);
  return std::string{buf};
}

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
