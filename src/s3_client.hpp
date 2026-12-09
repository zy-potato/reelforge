// 【文件导读】
// 解决什么问题：Worker 需要从 S3 兼容对象存储（本机 RustFS/MinIO，线上 OSS/COS/R2）下载原片、上传成品、删除对象。
// 没有引入庞大的 AWS SDK，而是用 libcurl 发 HTTP 请求 + 自己实现的 SigV4 签名（sigv4.cpp）。
// 整体位置：上游 worker.cpp（handleJobCoro 与毒丸处理）；下游 libcurl、sigv4.hpp。
// 主要类型：S3TransferResult（传输结果）、S3Client（downloadToFile / uploadFromFile / deleteObject）。
#pragma once

#include <cstdint>
#include <filesystem>
#include <stop_token>
#include <string>
#include <string_view>

#include "config.hpp"

namespace gs::vid {

// S3TransferResult：ok 是否成功；httpStatus HTTP 状态码（未收到响应时为 0）；byteSize 传输字节数；
// errorReason 给用户看的中文失败原因（不含任何密钥或 URL）。
struct S3TransferResult {
  bool ok = false;
  long httpStatus = 0;
  std::int64_t byteSize = 0;
  std::string errorReason;
};

// S3Client：无状态客户端，只保存配置副本。每次调用各自创建一个 curl easy 句柄，因此多个线程可以同时调用同一个
// S3Client 的 const 方法（worker 的两个并发上传就是这样）。所有方法都是同步阻塞的，运行在调用者（线程池）线程上。
class S3Client {
 public:
  explicit S3Client(WorkerConfig cfg);

  // downloadToFile：GET 对象并流式写入本地文件 dest，超过 maxBytes 立即中止；stopToken 触发时中止传输。
  [[nodiscard]] S3TransferResult downloadToFile(std::string_view key,
                                                  const std::filesystem::path& dest,
                                                  std::int64_t maxBytes,
                                                  std::stop_token stopToken = {}) const;

  // uploadFromFile：PUT 本地文件到对象键 key，Content-Type 参与签名。
  [[nodiscard]] S3TransferResult uploadFromFile(std::string_view key,
                                                  const std::filesystem::path& src,
                                                  std::string_view contentType,
                                                  std::stop_token stopToken = {}) const;

  // deleteObject：DELETE 对象；2xx 或 404（本来就不存在）都返回 true。
  bool deleteObject(std::string_view key) const;

 private:
  WorkerConfig cfg_;
};

}  // namespace gs::vid
