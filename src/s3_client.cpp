// 【文件导读】S3Client 的实现（职责见 s3_client.hpp）。
// libcurl easy 接口（首次出现）：curl_easy_init 创建一个「easy 句柄」代表一次 HTTP 传输的全部设置；
// curl_easy_setopt 逐项设置（URL、请求头、回调、超时……）；curl_easy_perform 在当前线程同步执行整个请求，
// 期间通过回调函数交付/索取数据；curl_easy_getinfo 读取响应码等信息；curl_easy_cleanup 释放句柄。
// 同一个 easy 句柄不能被多个线程同时使用，这里每次调用新建一个，天然线程安全。
// 函数清单：CurlDeleter/SlistDeleter/FileDeleter（unique_ptr 删除器）、writeFileCallback（下载写盘）、readFileCallback（上传读盘）、
// curlStopProgressCallback（可取消）、appendSignedHeaders（签名头转 curl 头列表）、三个公开方法。
// 三个公开方法流程相同：① 创建句柄（与文件）→ ② 解析目标 URL/Host/CanonicalURI → ③ 生成 SigV4 签名头 →
// ④ 设置选项并 perform → ⑤ 根据 curl 返回码与 HTTP 状态码组装结果。
#include "s3_client.hpp"

#include <curl/curl.h>

#include <cstdio>
#include <memory>

#include "sigv4.hpp"

namespace gs::vid {
namespace {

// 三个删除器：让 std::unique_ptr 在离开作用域时自动调用对应的 C 语言释放函数（RAII 管理 C 资源）。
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

// DownloadSink：下载回调的上下文。fp 目标文件；received 已写入字节；maxBytes 上限；overflow 是否因超限而中止。
struct DownloadSink {
  std::FILE* fp = nullptr;
  std::int64_t received = 0;
  std::int64_t maxBytes = 0;
  bool overflow = false;
};

// writeFileCallback：libcurl 每收到一段响应体就调用一次（运行在 curl_easy_perform 所在线程）。
// 数据长度为 size*nmemb；返回实际处理的字节数，返回值不等于数据长度时 libcurl 以 CURLE_WRITE_ERROR 中止传输。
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

// readFileCallback：上传时 libcurl 需要数据就调用它，最多填 size*nitems 字节；返回 0 表示数据已读完。
std::size_t readFileCallback(char* buffer, std::size_t size, std::size_t nitems, void* userdata) {
  auto* fp = static_cast<std::FILE*>(userdata);
  return std::fread(buffer, 1, size * nitems, fp);
}

// libcurl 进度回调：收到 stop_token 停机信号时立即返回非零中止大文件传输，防停机超 stop_grace_period
// curlStopProgressCallback：libcurl 在传输过程中周期性调用（约每秒一次及每次收发数据时）；返回非 0 即以 CURLE_ABORTED_BY_CALLBACK 中止。
// clientp 指向调用方栈上的 stop_token，perform 返回前它一直有效。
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

// appendSignedHeaders：把签名产生的 (名, 值) 列表转成 libcurl 的 "Name: value" 字符串链表（curl_slist_append 会复制字符串）。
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

// downloadToFile：运行在调用者线程（handleJobCoro 所在的池线程），同步阻塞直到下载结束。
// 失败判定顺序：超出大小上限 → 本地写盘失败 → curl 出错或 HTTP 非 2xx（例如 404 对象不存在）。
// 注意非 2xx 时响应体（错误 XML）也会写进 dest，但随后返回失败，临时目录最终由 TempDir 清理。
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

  // 签名：GET 请求无请求体，payload 哈希用 UNSIGNED-PAYLOAD（S3 允许不对请求体做哈希）。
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

  // perform 返回后先读取 HTTP 状态码，再 fflush + 检查 ferror 确认文件完整写入，最后关闭文件。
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

// uploadFromFile：运行在调用者线程（uploadFileOnPool 切过去的池线程），同步阻塞。
// CURLOPT_UPLOAD 让 libcurl 发 PUT 请求并通过 readFileCallback 读取请求体；CURLOPT_INFILESIZE_LARGE 告诉它 Content-Length。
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

// deleteObject：DELETE 请求，总超时 20 秒，不支持取消（很快完成）。返回值语义见头文件。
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
