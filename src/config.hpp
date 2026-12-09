#pragma once

#include <cstdint>
#include <string>
#include <string_view>

namespace gs::vid {

// VW-1：子进程等待模式。reactor = co_await epoll IoReactor（挂起释放线程池线程）；
// blocking = 线程池线程内同步 runProcess（poll 轮询）。线上回滚只需 GS_VID_IO_MODE=blocking 重启，无需重编镜像。
enum class IoMode : std::uint8_t { Reactor, Blocking };

#ifdef __linux__
inline constexpr IoMode kDefaultIoMode = IoMode::Reactor;
#else
inline constexpr IoMode kDefaultIoMode = IoMode::Blocking;  // 非 Linux 无 epoll，强制 blocking
#endif

[[nodiscard]] constexpr std::string_view ioModeName(IoMode m) noexcept {
  return m == IoMode::Reactor ? "reactor" : "blocking";
}

struct WorkerConfig {
  std::string redisUrl = "redis://redis:6379/0";
  std::string streamPrefix = "gs:vid";
  std::string groupName = "vid-workers";
  std::string consumerName = "worker-1";
  std::string s3Endpoint = "http://rustfs:9000";
  std::string s3Bucket = "gs-media";
  std::string s3Region = "us-east-1";
  std::string s3AccessKey = "gravityslice";
  std::string s3SecretKey = "gravityslice123";
  // V1.3-2：本机 RustFS/R2 用 path-style (true)；阿里云 OSS / 腾讯云 COS 用 virtual-hosted style (false)
  bool s3ForcePathStyle = true;
  std::string workDir = "/tmp/gs-vid";
  // 工作线程池大小（GS_VID_WORKERS，默认 2，范围 1..8），同步决定主循环 in-flight 并发上限
  int workerThreads = 2;
  // 重度 CPU 软编（libx264）独立信号量上限（GS_VID_MAX_TRANSCODE，默认 1，范围 1..4），
  // 隔离快通道（Remux/S3/隐私扫描）与慢通道（软件转码），消除长视频阻塞短视频的队头阻塞
  int maxTranscode = 1;
  // 默认 2 线程兼顾 2C 服务器负载与转码提速；可通过 GS_VID_FFMPEG_THREADS 在 1..16 间调优
  int ffmpegThreads = 2;
  // 配合 60 分钟视频放宽默认体积上限至 1 GiB（仍受 PG media_videos.byte_size 32 位 int 上限约束）
  std::int64_t maxBytes = 1024LL * 1024 * 1024;
  // 60 分钟（3,600,000 ms）+ 1 秒拍摄容差，与前端/后端 POST_VIDEO_MAX_MS + POST_VIDEO_TOLERANCE_MS 一致
  std::int64_t maxDurationMs = 3'601'000;
  // 60 分钟非 H.264 视频可能需较长转码时间，默认 30 分钟超时（可通过 GS_VID_TIMEOUT_SEC 调整）
  int timeoutSec = 1800;
  // GS_VID_IO_MODE=reactor|blocking：Linux 默认 reactor，非 Linux 强制 blocking；非法值回退默认
  IoMode ioMode = kDefaultIoMode;
};

// 解析 GS_VID_IO_MODE 原始值（nullptr / 空串 / 非法值 → kDefaultIoMode；非 Linux 一律 Blocking）
[[nodiscard]] IoMode parseIoMode(const char* raw) noexcept;

[[nodiscard]] WorkerConfig loadConfigFromEnv();
[[nodiscard]] std::string heartbeatKey(const WorkerConfig& cfg);
[[nodiscard]] std::string jobsStream(const WorkerConfig& cfg);
[[nodiscard]] std::string resultsStream(const WorkerConfig& cfg);

}  // namespace gs::vid
