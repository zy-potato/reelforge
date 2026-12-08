#include "s3_client.hpp"

#include <curl/curl.h>

#include <cstdio>
#include <memory>

#include "sigv4.hpp"

namespace gs::vid {
namespace {

struct CurlDeleter {
  void operator()(CURL* c) const noexcept {
    if (c) curl_easy_cleanup(c);
  }
};
struct SlistDeleter {
  void operator()(curl_slist* l) const noexcept {
    if (l) curl_slist_free_all(l);
  }
};
struct FileDeleter {
  void operator()(std::FILE* f) const noexcept {
    if (f) std::fclose(f);
  }
};

using UniqueCurl = std::unique_ptr<CURL, CurlDeleter>;
using UniqueSlist = std::unique_ptr<curl_slist, SlistDeleter>;
using UniqueFile = std::unique_ptr<std::FILE, FileDeleter>;

struct DownloadSink {
  std::FILE* fp = nullptr;
  std::int64_t received = 0;
  std::int64_t maxBytes = 0;
  bool overflow = false;
};

std::size_t writeFileCallback(char* ptr, std::size_t size, std::size_t nmemb, void* userdata) {
  auto* sink = static_cast<DownloadSink*>(userdata);
  const std::size_t bytes = size * nmemb;
  if (sink->received + static_cast<std::int64_t>(bytes) > sink->maxBytes) {
    sink->overflow = true;
    return 0;  // 返回不同于 bytes 的长度，触发 libcurl 立即中止传输
  }
  const std::size_t written = std::fwrite(ptr, 1, bytes, sink->fp);
  sink->received += static_cast<std::int64_t>(written);
  return written;
}

std::size_t readFileCallback(char* buffer, std::size_t size, std::size_t nitems, void* userdata) {
  auto* fp = static_cast<std::FILE*>(userdata);
  return std::fread(buffer, 1, size * nitems, fp);
}

// libcurl 进度回调：收到 stop_token 停机信号时立即返回非零中止大文件传输，防停机超 stop_grace_period
int curlStopProgressCallback(void* clientp, curl_off_t, curl_off_t, curl_off_t, curl_off_t) {
  const auto* st = static_cast<const std::stop_token*>(clientp);
  return (st && st->stop_requested()) ? 1 : 0;
}

// Linux 多线程 fork() 并发场景必须使用 O_CLOEXEC（"e" 标志），防临时文件 fd 被 ffmpeg 子进程意外继承
#ifdef __linux__
constexpr const char* kWriteBinaryMode = "wbe";
constexpr const char* kReadBinaryMode = "rbe";
#else
constexpr const char* kWriteBinaryMode = "wb";
constexpr const char* kReadBinaryMode = "rb";
#endif

curl_slist* appendSignedHeaders(const SignedHeaders& signedHdrs) {
  curl_slist* list = nullptr;
  for (const auto& [k, v] : signedHdrs.headers) {
    const std::string line = k + ": " + v;
    list = curl_slist_append(list, line.c_str());
  }
  return list;
}

}  // namespace

S3Client::S3Client(WorkerConfig cfg) : cfg_{std::move(cfg)} {}

S3TransferResult S3Client::downloadToFile(std::string_view key,
                                          const std::filesystem::path& dest,
                                          std::int64_t maxBytes,
                                          std::stop_token stopToken) const {
  S3TransferResult out;
  UniqueCurl curl{curl_easy_init()};
  if (!curl) {
    out.errorReason = "无法初始化网络客户端";
    return out;
  }

  UniqueFile fp{std::fopen(dest.c_str(), kWriteBinaryMode)};
  if (!fp) {
    out.errorReason = "无法创建临时视频文件";
    return out;
  }

  const auto target = resolveS3ObjectTarget(cfg_.s3Endpoint, cfg_.s3Bucket, key, cfg_.s3ForcePathStyle);
  const std::string amzDate = formatAmzDateNow();
  const auto signedHdrs = signAwsV4(SigV4Request{
      .method = "GET",
      .host = target.host,
      .canonicalUri = target.canonicalUri,
      .region = cfg_.s3Region,
      .accessKey = cfg_.s3AccessKey,
      .secretKey = cfg_.s3SecretKey,
      .payloadSha256Hex = "UNSIGNED-PAYLOAD",
      .amzDate = amzDate,
      .contentType = {},
  });
  UniqueSlist hdrs{appendSignedHeaders(signedHdrs)};

  DownloadSink sink{.fp = fp.get(), .received = 0, .maxBytes = maxBytes, .overflow = false};
  // 多线程进程必须开启 CURLOPT_NOSIGNAL，禁止 libcurl 使用 SIGALRM 超时中断其他线程（libcurl-thread(3)）
  curl_easy_setopt(curl.get(), CURLOPT_NOSIGNAL, 1L);
  curl_easy_setopt(curl.get(), CURLOPT_URL, target.url.c_str());
  curl_easy_setopt(curl.get(), CURLOPT_HTTPHEADER, hdrs.get());
  curl_easy_setopt(curl.get(), CURLOPT_WRITEFUNCTION, writeFileCallback);
  curl_easy_setopt(curl.get(), CURLOPT_WRITEDATA, &sink);
  curl_easy_setopt(curl.get(), CURLOPT_CONNECTTIMEOUT, 10L);
  // 60 分钟大视频（最高 1 GiB）传输允许最慢 10 分钟，同时设置低速熔断（<1KB/s 持续 30s 即中止），避免死连接长挂
  curl_easy_setopt(curl.get(), CURLOPT_TIMEOUT, 600L);
  curl_easy_setopt(curl.get(), CURLOPT_LOW_SPEED_LIMIT, 1024L);
  curl_easy_setopt(curl.get(), CURLOPT_LOW_SPEED_TIME, 30L);
  if (stopToken.stop_possible()) {
    curl_easy_setopt(curl.get(), CURLOPT_NOPROGRESS, 0L);
    curl_easy_setopt(curl.get(), CURLOPT_XFERINFOFUNCTION, curlStopProgressCallback);
    curl_easy_setopt(curl.get(), CURLOPT_XFERINFODATA, &stopToken);
  }

  const CURLcode rc = curl_easy_perform(curl.get());
  curl_easy_getinfo(curl.get(), CURLINFO_RESPONSE_CODE, &out.httpStatus);
  const bool flushFailed = (std::fflush(fp.get()) != 0 || std::ferror(fp.get()) != 0);
  fp.reset();

  if (sink.overflow) {
    out.errorReason = "视频文件超出大小上限";
    return out;
  }
  if (flushFailed) {
    out.errorReason = "临时磁盘写入失败，请稍后重试";
    return out;
  }
  if (rc != CURLE_OK || out.httpStatus < 200 || out.httpStatus >= 300) {
    out.errorReason = "下载待转码视频失败";
    return out;
  }

  out.ok = true;
  out.byteSize = sink.received;
  return out;
}

S3TransferResult S3Client::uploadFromFile(std::string_view key,
                                          const std::filesystem::path& src,
                                          std::string_view contentType,
                                          std::stop_token stopToken) const {
  S3TransferResult out;
  std::error_code ec;
  const auto fileSize = static_cast<std::int64_t>(std::filesystem::file_size(src, ec));
  if (ec || fileSize <= 0) {
    out.errorReason = "成品文件为空";
    return out;
  }

  UniqueCurl curl{curl_easy_init()};
  if (!curl) {
    out.errorReason = "无法初始化网络客户端";
    return out;
  }
  UniqueFile fp{std::fopen(src.c_str(), kReadBinaryMode)};
  if (!fp) {
    out.errorReason = "无法读取成品文件";
    return out;
  }

  const auto target = resolveS3ObjectTarget(cfg_.s3Endpoint, cfg_.s3Bucket, key, cfg_.s3ForcePathStyle);
  const std::string amzDate = formatAmzDateNow();
  const auto signedHdrs = signAwsV4(SigV4Request{
      .method = "PUT",
      .host = target.host,
      .canonicalUri = target.canonicalUri,
      .region = cfg_.s3Region,
      .accessKey = cfg_.s3AccessKey,
      .secretKey = cfg_.s3SecretKey,
      .payloadSha256Hex = "UNSIGNED-PAYLOAD",
      .amzDate = amzDate,
      .contentType = contentType,
  });
  UniqueSlist hdrs{appendSignedHeaders(signedHdrs)};

  curl_easy_setopt(curl.get(), CURLOPT_NOSIGNAL, 1L);
  curl_easy_setopt(curl.get(), CURLOPT_URL, target.url.c_str());
  curl_easy_setopt(curl.get(), CURLOPT_UPLOAD, 1L);
  curl_easy_setopt(curl.get(), CURLOPT_HTTPHEADER, hdrs.get());
  curl_easy_setopt(curl.get(), CURLOPT_READFUNCTION, readFileCallback);
  curl_easy_setopt(curl.get(), CURLOPT_READDATA, fp.get());
  curl_easy_setopt(curl.get(), CURLOPT_INFILESIZE_LARGE, static_cast<curl_off_t>(fileSize));
  curl_easy_setopt(curl.get(), CURLOPT_CONNECTTIMEOUT, 10L);
  // 60 分钟大视频（最高 1 GiB）传输允许最慢 10 分钟，同时设置低速熔断（<1KB/s 持续 30s 即中止），避免死连接长挂
  curl_easy_setopt(curl.get(), CURLOPT_TIMEOUT, 600L);
  curl_easy_setopt(curl.get(), CURLOPT_LOW_SPEED_LIMIT, 1024L);
  curl_easy_setopt(curl.get(), CURLOPT_LOW_SPEED_TIME, 30L);
  if (stopToken.stop_possible()) {
    curl_easy_setopt(curl.get(), CURLOPT_NOPROGRESS, 0L);
    curl_easy_setopt(curl.get(), CURLOPT_XFERINFOFUNCTION, curlStopProgressCallback);
    curl_easy_setopt(curl.get(), CURLOPT_XFERINFODATA, &stopToken);
  }

  const CURLcode rc = curl_easy_perform(curl.get());
  curl_easy_getinfo(curl.get(), CURLINFO_RESPONSE_CODE, &out.httpStatus);
  if (rc != CURLE_OK || out.httpStatus < 200 || out.httpStatus >= 300) {
    out.errorReason = "上传转码视频失败";
    return out;
  }
  out.ok = true;
  out.byteSize = fileSize;
  return out;
}

bool S3Client::deleteObject(std::string_view key) const {
  UniqueCurl curl{curl_easy_init()};
  if (!curl) return false;

  const auto target = resolveS3ObjectTarget(cfg_.s3Endpoint, cfg_.s3Bucket, key, cfg_.s3ForcePathStyle);
  const std::string amzDate = formatAmzDateNow();
  const auto signedHdrs = signAwsV4(SigV4Request{
      .method = "DELETE",
      .host = target.host,
      .canonicalUri = target.canonicalUri,
      .region = cfg_.s3Region,
      .accessKey = cfg_.s3AccessKey,
      .secretKey = cfg_.s3SecretKey,
      .payloadSha256Hex = "UNSIGNED-PAYLOAD",
      .amzDate = amzDate,
      .contentType = {},
  });
  UniqueSlist hdrs{appendSignedHeaders(signedHdrs)};

  curl_easy_setopt(curl.get(), CURLOPT_NOSIGNAL, 1L);
  curl_easy_setopt(curl.get(), CURLOPT_URL, target.url.c_str());
  curl_easy_setopt(curl.get(), CURLOPT_CUSTOMREQUEST, "DELETE");
  curl_easy_setopt(curl.get(), CURLOPT_HTTPHEADER, hdrs.get());
  curl_easy_setopt(curl.get(), CURLOPT_CONNECTTIMEOUT, 10L);
  curl_easy_setopt(curl.get(), CURLOPT_TIMEOUT, 20L);

  const CURLcode rc = curl_easy_perform(curl.get());
  long status = 0;
  curl_easy_getinfo(curl.get(), CURLINFO_RESPONSE_CODE, &status);
  return rc == CURLE_OK && ((status >= 200 && status < 300) || status == 404);
}

}  // namespace gs::vid
