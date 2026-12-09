#include "worker.hpp"

#include <sw/redis++/redis++.h>

#include <algorithm>
#include <cctype>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <filesystem>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <semaphore>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "coro_task.hpp"
#include "ffmpeg_cmd.hpp"
#include "io_reactor.hpp"
#include "log.hpp"
#include "mp4_privacy.hpp"
#include "process.hpp"
#include "raii.hpp"
#include "s3_client.hpp"
#include "semaphore_guard.hpp"
#include "thread_pool.hpp"

namespace gs::vid {
namespace {

using namespace std::chrono_literals;

constexpr int kMaxJobAttempts = 3;
constexpr std::int64_t kHeartbeatTtlSec = 30;
constexpr std::int64_t kHeartbeatFreshMs = 30'000;
constexpr std::size_t kMaxLocalAttemptCache = 1024;
constexpr std::ptrdiff_t kMaxWorkerSlots = 8;
constexpr std::ptrdiff_t kMaxTranscodeSlots = 4;

using Attrs = std::unordered_map<std::string, std::string>;
using StreamEntry = std::pair<std::string, std::optional<Attrs>>;

std::int64_t nowEpochMs() noexcept {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

std::optional<std::int64_t> parseI64(std::string_view s) noexcept {
  if (s.empty()) return std::nullopt;
  std::int64_t out = 0;
  const auto [ptr, ec] = std::from_chars(s.data(), s.data() + s.size(), out);
  if (ec != std::errc{} || ptr != s.data() + s.size()) return std::nullopt;
  return out;
}

void interruptibleSleep(std::stop_token st, std::chrono::milliseconds d) {
  std::mutex m;
  std::condition_variable_any cv;
  std::unique_lock lock{m};
  cv.wait_for(lock, st, d, [] { return false; });
}

bool isHexDigit(char c) noexcept {
  return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
}

// 严格校验 media_id 为标准 UUID（防路径穿越写入任意 /tmp 子目录或污染 S3 对象键）
bool isUuidLike(std::string_view s) noexcept {
  if (s.size() != 36) return false;
  for (std::size_t i = 0; i < s.size(); ++i) {
    const bool dashSlot = (i == 8 || i == 13 || i == 18 || i == 23);
    if (dashSlot ? s[i] != '-' : !isHexDigit(s[i])) return false;
  }
  return true;
}

// 严格限制 Worker 只允许下载/清理 staging/ 前缀对象，严禁含 ".." 或控制字符
bool isSafeStagingKey(std::string_view key) noexcept {
  if (!key.starts_with("staging/") || key.size() <= 8 || key.size() > 256) return false;
  if (key.find("..") != std::string_view::npos || key.find('\\') != std::string_view::npos) return false;
  for (unsigned char c : key) {
    if (c <= 0x20 || c >= 0x7f) return false;
  }
  return true;
}

// 从 stagingKey 提取安全扩展名（仅保留 1..6 位字母数字），辅助 ffmpeg 识别少数无明显魔数的容器（如 MPEG-TS）
std::string safeExtFromKey(std::string_view key) {
  const auto dot = key.rfind('.');
  if (dot == std::string_view::npos || dot + 1 >= key.size()) return "bin";
  const auto ext = key.substr(dot + 1);
  if (ext.empty() || ext.size() > 6) return "bin";
  std::string out;
  out.reserve(ext.size());
  for (unsigned char c : ext) {
    if (!std::isalnum(c)) return "bin";
    out.push_back(static_cast<char>(std::tolower(c)));
  }
  return out;
}

sw::redis::Redis makeRedisClient(const std::string& url, std::chrono::milliseconds socketTimeout) {
  sw::redis::ConnectionOptions connOpts = sw::redis::Uri(url).connection_options();
  connOpts.connect_timeout = 2000ms;
  connOpts.socket_timeout = socketTimeout;
  connOpts.keep_alive = true;
  return sw::redis::Redis{connOpts};
}

void ensureGroup(sw::redis::Redis& redis, const std::string& stream, const std::string& group) {
  try {
    redis.xgroup_create(stream, group, "0", true);
  } catch (const sw::redis::ReplyError& e) {
    if (std::string_view{e.what()}.find("BUSYGROUP") == std::string_view::npos) throw;
  }
}

// 查询 Redis Stream PEL 中某条消息的持久化投递次数（times_delivered）：
// 即使毒丸视频导致 Worker 进程 OOM 重启，跨重启的累计重试次数也不会丢失，杜绝无限崩溃死循环
int queryDeliveryCount(sw::redis::Redis& redis,
                       const std::string& stream,
                       const std::string& group,
                       const std::string& msgId) noexcept {
  try {
    auto reply = redis.command("XPENDING", stream, group, msgId, msgId, "1");
    if (reply && reply->type == REDIS_REPLY_ARRAY && reply->elements >= 1) {
      const auto* entry = reply->element[0];
      if (entry && entry->type == REDIS_REPLY_ARRAY && entry->elements >= 4 && entry->element[3]) {
        const auto* cnt = entry->element[3];
        if (cnt->type == REDIS_REPLY_INTEGER) {
          return static_cast<int>(std::clamp<long long>(cnt->integer, 1LL, 1000LL));
        }
      }
    }
  } catch (...) {
  }
  return 1;
}

// ---------------------------------------------------------------- 连接隔离：单线程串行化 Redis 结果与 XACK 发送器
//
// 设计动机（LEARNING §2 · 线程安全与延迟隔离）：
// 1. hiredis / sw::redis::Redis 单连接实例不是线程安全的，严禁多个工作线程直接共享同一连接；
// 2. 若把结果回传塞回主消费循环，主循环阻塞在 XREADGROUP BLOCK 期间会拖慢秒级 Remux 的回执延迟；
// 3. 独立 RedisResultDispatcher 线程独占一条 Redis 写连接，按严格 FIFO 顺序串行执行 XADD results 与 XACK jobs，
//    既消除锁竞争与跨线程共享连接隐患，又保证「先落结果再 ACK、取消绝不 ACK」，且优雅停机时排空全部在途回执。
struct ResultPayload {
  std::string mediaId;
  std::string status;
  std::string objectKey;
  std::string posterKey;
  int width = 0;
  int height = 0;
  std::int64_t durationMs = 0;
  std::int64_t byteSize = 0;
  std::string errorCode;
  std::string errorReason;
};

class RedisResultDispatcher {
 public:
  explicit RedisResultDispatcher(const WorkerConfig& cfg)
      : redisUrl_{cfg.redisUrl},
        jobs_{jobsStream(cfg)},
        results_{resultsStream(cfg)},
        group_{cfg.groupName},
        thread_{[this] { runLoop(); }} {}

  ~RedisResultDispatcher() { drainAndStop(); }

  RedisResultDispatcher(const RedisResultDispatcher&) = delete;
  RedisResultDispatcher& operator=(const RedisResultDispatcher&) = delete;

  void enqueueResult(ResultPayload payload) {
    {
      std::lock_guard lock{mu_};
      if (closing_) return;
      queue_.push_back(Command{.result = std::move(payload), .ackMsgId = {}});
    }
    cv_.notify_one();
  }

  void enqueueAck(std::string msgId) {
    if (msgId.empty()) return;
    {
      std::lock_guard lock{mu_};
      if (closing_) return;
      queue_.push_back(Command{.result = std::nullopt, .ackMsgId = std::move(msgId)});
    }
    cv_.notify_one();
  }

  void enqueueResultAndAck(ResultPayload payload, std::string msgId) {
    {
      std::lock_guard lock{mu_};
      if (closing_) return;
      queue_.push_back(Command{.result = std::move(payload), .ackMsgId = std::move(msgId)});
    }
    cv_.notify_one();
  }

  // 优雅停机：所有工作协程已结束入队后再调用，排空队列中全部结果与 XACK 后退出写线程
  void drainAndStop() noexcept {
    {
      std::lock_guard lock{mu_};
      closing_ = true;
    }
    cv_.notify_all();
    if (thread_.joinable()) thread_.join();
  }

 private:
  struct Command {
    std::optional<ResultPayload> result;
    std::string ackMsgId;
    bool resultSent = false;
  };

  void executeOne(sw::redis::Redis& redis, Command& cmd) {
    // 严格先 XADD 再 XACK：
    // 1. XADD 失败时抛出异常，绝不执行 XACK（消息保留在 PEL 等待 XAUTOCLAIM 恢复，不会永久卡在 processing）；
    // 2. XADD 成功后标记 resultSent=true，若随后 XACK 瞬断重试，仅补发 XACK 而不重复写入结果流。
    if (cmd.result && !cmd.resultSent) {
      const auto& r = *cmd.result;
      const std::vector<std::pair<std::string, std::string>> fields = {
          {"media_id", r.mediaId},
          {"status", r.status},
          {"object_key", r.objectKey},
          {"poster_key", r.posterKey},
          {"width", std::to_string(r.width)},
          {"height", std::to_string(r.height)},
          {"duration_ms", std::to_string(r.durationMs)},
          {"byte_size", std::to_string(r.byteSize)},
          {"error_code", r.errorCode},
          {"error_reason", r.errorReason},
      };
      redis.xadd(results_, "*", fields.begin(), fields.end());
      cmd.resultSent = true;
    }
    if (!cmd.ackMsgId.empty()) {
      redis.xack(jobs_, group_, cmd.ackMsgId);
    }
  }

  void runLoop() {
    std::optional<sw::redis::Redis> conn;
    for (;;) {
      Command cmd;
      {
        std::unique_lock lock{mu_};
        cv_.wait(lock, [this] { return closing_ || !queue_.empty(); });
        if (queue_.empty()) {
          if (closing_) return;
          continue;
        }
        cmd = std::move(queue_.front());
        queue_.pop_front();
      }

      // 单条回执最多短暂重试 3 次，避免停机期间 Redis 不可用导致进程卡死超 stop_grace_period
      for (int attempt = 0; attempt < 3; ++attempt) {
        try {
          if (!conn) conn.emplace(makeRedisClient(redisUrl_, 3000ms));
          executeOne(*conn, cmd);
          break;
        } catch (const sw::redis::Error&) {
          conn.reset();
          log::warn("result dispatcher error category=redis_write");
          std::this_thread::sleep_for(200ms);
        } catch (const std::exception&) {
          conn.reset();
          log::warn("result dispatcher error category=exception");
          std::this_thread::sleep_for(200ms);
        }
      }
    }
  }

  std::string redisUrl_;
  std::string jobs_;
  std::string results_;
  std::string group_;
  mutable std::mutex mu_;
  std::condition_variable cv_;
  std::deque<Command> queue_;
  bool closing_ = false;
  std::jthread thread_;
};

// 追踪当前所有在途协程的 msgId，防止极端短超时配置下 XAUTOCLAIM 重复拉取仍在执行的任务，
// 并在优雅停机阶段准确等待全部在途协程销毁后再关闭线程池与结果发送器。
class ActiveJobTracker {
 public:
  bool isActive(const std::string& msgId) const {
    std::lock_guard lock{mu_};
    return active_.contains(msgId);
  }

  bool tryRegister(const std::string& msgId) {
    std::lock_guard lock{mu_};
    return active_.insert(msgId).second;
  }

  void markDone(const std::string& msgId, bool completed) noexcept {
    {
      std::lock_guard lock{mu_};
      active_.erase(msgId);
      if (completed) {
        try {
          completed_.push_back(msgId);
        } catch (...) {
        }
      }
    }
    cv_.notify_all();
  }

  // 主消费线程周期性收割已完成 msgId，安全清理 localAttempts（避免工作线程直接写主线程 map）
  void drainCompleted(std::unordered_map<std::string, int>& localAttempts) {
    std::vector<std::string> doneIds;
    {
      std::lock_guard lock{mu_};
      doneIds.swap(completed_);
    }
    for (const auto& id : doneIds) {
      localAttempts.erase(id);
    }
  }

  void waitAllDone() {
    std::unique_lock lock{mu_};
    cv_.wait(lock, [this] { return active_.empty(); });
  }

 private:
  mutable std::mutex mu_;
  std::condition_variable cv_;
  std::unordered_set<std::string> active_;
  std::vector<std::string> completed_;
};

// 独立自由协程函数（遵循 C++ Core Guidelines CP.51，避免 lambda 协程闭包捕获悬空隐患）
Task<S3TransferResult> uploadFileOnPool(ThreadPool& pool,
                                        const S3Client& s3,
                                        std::string key,
                                        std::filesystem::path filePath,
                                        std::string contentType,
                                        std::stop_token stopToken) {
  co_await scheduleOn(pool, stopToken);
  co_return s3.uploadFromFile(key, filePath, contentType, stopToken);
}

// VW-1：子进程等待的唯一入口。reactor 非空时 co_await epoll 等待管道/pidfd，挂起期间释放线程池线程；
// 为空（GS_VID_IO_MODE=blocking 或 Reactor 初始化失败）时在当前池线程同步 runProcess，行为与 VW-1 前完全一致。
// 参数一律按值：惰性协程首次挂起后，调用方表达式里的临时量不再可靠（CP.53）。
Task<ProcessResult> runChild(IoReactor* reactor,
                             ThreadPool& pool,
                             std::vector<std::string> argv,
                             std::chrono::milliseconds timeout,
                             std::stop_token stopToken) {
  if (reactor != nullptr) {
    co_return co_await runProcessAsync(*reactor, pool, std::move(argv), timeout, std::move(stopToken));
  }
  co_return runProcess(argv, timeout, std::move(stopToken));
}

// ---------------------------------------------------------------- 无栈协程视频处理流水线

Task<bool> handleJobCoro(const WorkerConfig& cfg,
                         const S3Client& s3,
                         ThreadPool& pool,
                         IoReactor* reactor,
                         std::counting_semaphore<kMaxTranscodeSlots>& transcodeSem,
                         RedisResultDispatcher& dispatcher,
                         std::string msgId,
                         Attrs attrs,
                         std::stop_token stopToken) {
  // 切入工作线程池执行后续阻塞 I/O 与子进程调用，立即释放主消费循环线程
  try {
    co_await scheduleOn(pool, stopToken);
  } catch (...) {
    co_return false;
  }

  const auto itId = attrs.find("media_id");
  const auto itStage = attrs.find("staging_key");
  const auto itPurpose = attrs.find("purpose");
  if (itId == attrs.end() || itStage == attrs.end()) {
    dispatcher.enqueueAck(msgId);
    co_return true;
  }

  const std::string& mediaId = itId->second;
  const std::string& stagingKey = itStage->second;
  if (!isUuidLike(mediaId) || !isSafeStagingKey(stagingKey)) {
    log::warn("dropped malformed stream job category=invalid_envelope");
    dispatcher.enqueueAck(msgId);
    co_return true;
  }

  const std::string purpose = (itPurpose != attrs.end() && itPurpose->second == "chat") ? "chat" : "post";
  std::int64_t posterMs = 0;
  if (const auto itP = attrs.find("poster_ms"); itP != attrs.end()) {
    posterMs = std::max<std::int64_t>(0, parseI64(itP->second).value_or(0));
  }
  std::int64_t jobMaxBytes = cfg.maxBytes;
  if (const auto itMax = attrs.find("max_bytes"); itMax != attrs.end()) {
    if (const auto parsedMax = parseI64(itMax->second); parsedMax && *parsedMax > 0) {
      jobMaxBytes = std::min(cfg.maxBytes, *parsedMax);
    }
  }

  const std::string outPrefix = (purpose == "chat") ? "chat_videos/" : "videos/";
  const std::string objectKey = outPrefix + mediaId + ".mp4";
  const std::string posterKey = outPrefix + mediaId + "_poster.jpg";

  // 告知后端进入 processing（经独立写连接串行入队，绝不跨线程共享 Redis 连接）
  dispatcher.enqueueResult(ResultPayload{.mediaId = mediaId, .status = "processing"});

  const std::filesystem::path jobRoot = std::filesystem::path{cfg.workDir} / mediaId;
  TempDir tempDir{jobRoot};
  const std::filesystem::path rawPath = tempDir.path() / ("input." + safeExtFromKey(stagingKey));
  const std::filesystem::path outPath = tempDir.path() / "output.mp4";
  const std::filesystem::path posterPath = tempDir.path() / "poster.jpg";

  auto failJob = [&](const std::string& code, const std::string& reason) {
    // 终态结果与 XACK 绑定为同一 Command：若 XADD 失败则绝不执行 XACK，防任务永久滞留 processing
    dispatcher.enqueueResultAndAck(
        ResultPayload{.mediaId = mediaId, .status = "failed", .errorCode = code, .errorReason = reason}, msgId);
    (void)s3.deleteObject(stagingKey);
  };

  if (stopToken.stop_requested()) co_return false;

  // 1. 流式下载 staging 视频（硬上限 jobMaxBytes，不占用重度转码信号量，支持 stopToken 即时中断）
  const auto dl = s3.downloadToFile(stagingKey, rawPath, jobMaxBytes, stopToken);
  if (stopToken.stop_requested()) co_return false;
  if (!dl.ok) {
    failJob(dl.httpStatus == 404 ? "not_found" : "invalid_input",
            dl.errorReason.empty() ? "视频还没上传完，请重试" : dl.errorReason);
    co_return true;
  }

  // 2. 单次 ffprobe 探测原片全部音视频轨、编码、像素格式、旋转与时长
  const auto probeArgs = buildFfprobeArgs(rawPath.string());
  const auto probeRes = co_await runChild(reactor, pool, probeArgs, 30s, stopToken);
  if (probeRes.cancelled) co_return false;
  if (probeRes.timedOut || probeRes.exitCode != 0) {
    failJob("invalid_input", "视频无法识别或已损坏，换一段试试");
    co_return true;
  }
  const auto probeInfo = parseFfprobeJson(probeRes.output, cfg.maxDurationMs, true);
  if (!probeInfo) {
    failJob("invalid_input", "视频时长或尺寸超出限制（最长 60 分钟）");
    co_return true;
  }

  // 3. 快慢通道隔离两级流水线：
  //    - 快通道（Fast Remux）：零重编码，不占用 transcodeSem 信号量，即使有长视频正在软编也能秒级完成；
  //    - 慢通道（Transcode）：仅在真正调用 libx264 软编阶段占用 transcodeSem（GS_VID_MAX_TRANSCODE），
  //      严控 CPU 峰值同时不阻塞其他协程的 S3 传输、Remux 与流式 MP4 隐私审计。
  std::optional<ProbeInfo> outInfo;
  bool usedFastRemux = false;

  if (canFastRemuxVideo(*probeInfo)) {
    const auto remuxArgs = buildRemuxArgs(rawPath.string(), outPath.string(), *probeInfo, cfg.maxDurationMs);
    const int remuxTimeoutSec = std::min(cfg.timeoutSec, 300);
    const auto remuxRes = co_await runChild(reactor, pool, remuxArgs, std::chrono::seconds(remuxTimeoutSec), stopToken);
    if (remuxRes.cancelled) co_return false;
    if (!remuxRes.timedOut && remuxRes.exitCode == 0) {
      const auto remuxProbeRes = co_await runChild(reactor, pool, buildFfprobeArgs(outPath.string()), 20s, stopToken);
      if (remuxProbeRes.cancelled) co_return false;
      const auto remuxInfo = (!remuxProbeRes.timedOut && remuxProbeRes.exitCode == 0)
                                 ? parseFfprobeJson(remuxProbeRes.output, cfg.maxDurationMs)
                                 : std::nullopt;
      if (remuxInfo) {
        const auto neutRes = neutralizeMp4MetadataFile(outPath);
        const auto scan = neutRes.ok ? scanMp4PrivacyFile(outPath) : Mp4PrivacyScan{};
        if (neutRes.ok && scan.clean()) {
          outInfo = remuxInfo;
          usedFastRemux = true;
        }
      }
      if (!usedFastRemux) {
        std::error_code ec;
        std::filesystem::remove(outPath, ec);
        log::info("fast remux fallback to full transcode");
      }
    } else {
      std::error_code ec;
      std::filesystem::remove(outPath, ec);
      log::info("fast remux failed, falling back to full transcode");
    }
  }

  if (!usedFastRemux) {
    ProcessResult transRes;
    {
      // 仅在重度 libx264 转码期间持有转码信号量；支持 stopToken 可中断等待，离开作用域即刻归还槽位
      auto transcodePermit = acquireSemaphoreInterruptible(transcodeSem, stopToken, 50ms);
      if (!transcodePermit) co_return false;
      const auto transcodeArgs = buildTranscodeArgs(rawPath.string(), outPath.string(), cfg.ffmpegThreads,
                                                    cfg.maxDurationMs, probeInfo->videoStreamIndex,
                                                    probeInfo->audioStreamIndex);
      // 持有 transcodePermit 跨越挂起点：信号量（非互斥锁）允许在另一条池线程上归还
      transRes = co_await runChild(reactor, pool, transcodeArgs, std::chrono::seconds(cfg.timeoutSec), stopToken);
    }
    if (transRes.cancelled) co_return false;
    if (transRes.timedOut || transRes.exitCode != 0) {
      failJob("invalid_input", "视频处理超时或格式不支持，换一段再试");
      co_return true;
    }

    // 4. 探测成品 MP4 的真实输出宽高与时长（缩放后尺寸以成品为准）
    const auto outProbeRes = co_await runChild(reactor, pool, buildFfprobeArgs(outPath.string()), 20s, stopToken);
    if (outProbeRes.cancelled) co_return false;
    outInfo = (!outProbeRes.timedOut && outProbeRes.exitCode == 0)
                  ? parseFfprobeJson(outProbeRes.output, cfg.maxDurationMs)
                  : std::nullopt;
    if (!outInfo) {
      failJob("internal", "视频封装异常，请重试");
      co_return true;
    }
    if (probeInfo->durationMs == 0 && outInfo->durationMs >= cfg.maxDurationMs - 200) {
      failJob("invalid_input", "视频时长或尺寸超出限制（最长 60 分钟）");
      co_return true;
    }

    // 5. O(1) 内存流式原地中和残留元数据盒并执行 ISO-BMFF 复检（严防 512m 容器读入大视频 OOM）
    const auto neutRes = neutralizeMp4MetadataFile(outPath);
    if (!neutRes.ok) {
      failJob("internal", "清洗转码视频失败");
      co_return true;
    }
    const auto scan = scanMp4PrivacyFile(outPath);
    if (!scan.clean()) {
      log::warn("mp4 privacy scan rejected output");
      failJob("invalid_input", "视频包含无法清除的定位元数据，换一段再试");
      co_return true;
    }
  }

  // 6. 从已清洗的成品 MP4 抽封面帧（指定时刻失败自动回退 0ms）
  const std::int64_t safePosterMs =
      std::clamp<std::int64_t>(posterMs, 0, std::max<std::int64_t>(0, outInfo->durationMs - 100));
  auto posterRes = co_await runChild(reactor, pool, buildPosterArgs(outPath.string(), posterPath.string(), safePosterMs),
                                    20s, stopToken);
  if (posterRes.cancelled) co_return false;
  if ((posterRes.timedOut || posterRes.exitCode != 0) && safePosterMs > 0) {
    posterRes = co_await runChild(reactor, pool, buildPosterArgs(outPath.string(), posterPath.string(), 0), 20s, stopToken);
    if (posterRes.cancelled) co_return false;
  }
  if (posterRes.timedOut || posterRes.exitCode != 0) {
    failJob("internal", "视频封面截取失败，请重试");
    co_return true;
  }

  // 6.5 校验成品体积未超 PostgreSQL media_videos.byte_size (int32) 上限，防结果消费者入库 22003 死循环
  {
    std::error_code szEc;
    const auto outBytes = std::filesystem::file_size(outPath, szEc);
    if (szEc || outBytes == 0 ||
        outBytes > static_cast<std::uintmax_t>(std::numeric_limits<std::int32_t>::max())) {
      failJob("invalid_input", "转码后视频体积过大，请缩短时长或压缩后再试");
      co_return true;
    }
  }

  // 7. 协程 whenAll + scheduleOn(pool) 并发上传成品 MP4 与封面图：
  //    当前协程挂起释放所在工作线程，双子任务在线程池真正并行执行；
  //    即便 GS_VID_WORKERS=1 也会按序安全调度绝不死锁，任一侧失败时统一回滚已上传对象。
  S3TransferResult upVid;
  S3TransferResult upPoster;
  try {
    auto [vRes, pRes] = co_await whenAll(
        uploadFileOnPool(pool, s3, objectKey, outPath, "video/mp4", stopToken),
        uploadFileOnPool(pool, s3, posterKey, posterPath, "image/jpeg", stopToken));
    upVid = std::move(vRes);
    upPoster = std::move(pRes);
  } catch (...) {
    // 无论取消还是单侧异常，无条件清理双对象键（deleteObject 已将 404 视为成功），杜绝 S3 孤儿文件
    (void)s3.deleteObject(objectKey);
    (void)s3.deleteObject(posterKey);
    if (stopToken.stop_requested()) {
      co_return false;
    }
    failJob("internal", "上传转码结果失败，请重试");
    co_return true;
  }

  if (!upVid.ok || !upPoster.ok) {
    if (upVid.ok) (void)s3.deleteObject(objectKey);
    if (upPoster.ok) (void)s3.deleteObject(posterKey);
    if (stopToken.stop_requested()) co_return false;
    failJob("internal", "上传转码结果失败，请重试");
    co_return true;
  }

  (void)s3.deleteObject(stagingKey);
  // 终态 ready 与 XACK 原子绑定在同一 Command 中，确保「先落结果再 ACK」
  dispatcher.enqueueResultAndAck(
      ResultPayload{
          .mediaId = mediaId,
          .status = "ready",
          .objectKey = objectKey,
          .posterKey = posterKey,
          .width = outInfo->width,
          .height = outInfo->height,
          .durationMs = outInfo->durationMs,
          .byteSize = upVid.byteSize,
      },
      msgId);
  log::info(std::string{"video ready mode="} + (usedFastRemux ? "remux" : "transcode") +
            " duration_ms=" + std::to_string(outInfo->durationMs) + " bytes=" + std::to_string(upVid.byteSize));
  co_return true;
}

}  // namespace

VideoWorker::VideoWorker(WorkerConfig cfg) : cfg_{std::move(cfg)} {}

int VideoWorker::run(std::stop_token stopToken) {
  // 启动时清扫上次崩溃/SIGKILL 遗留在 workDir 的孤儿临时目录，避免大视频残留占满容器 /tmp
  {
    std::error_code sweepEc;
    if (std::filesystem::exists(cfg_.workDir, sweepEc)) {
      for (const auto& entry : std::filesystem::directory_iterator(cfg_.workDir, sweepEc)) {
        std::filesystem::remove_all(entry.path(), sweepEc);
      }
    }
  }

  const S3Client s3{cfg_};
  const std::string jobs = jobsStream(cfg_);
  const std::string hbKey = heartbeatKey(cfg_);
  const int workerSlots = std::clamp(cfg_.workerThreads, 1, static_cast<int>(kMaxWorkerSlots));
  const int transcodeSlots = std::clamp(cfg_.maxTranscode, 1, static_cast<int>(kMaxTranscodeSlots));
  // 悬挂任务接管阈值覆盖「下载 600s + remux 回退 300s + transcodeSem 排队倍率 × timeoutSec + 上传 600s」，
  // 防止 GS_VID_WORKERS > GS_VID_MAX_TRANSCODE 时排队等待转码信号量的慢任务被过早 XAUTOCLAIM。
  const long long transcodeQueueFactor = std::max(1, (workerSlots + transcodeSlots - 1) / transcodeSlots);
  const long long claimIdleMs = std::max<long long>(
      180'000, (static_cast<long long>(cfg_.timeoutSec) * transcodeQueueFactor + 1500LL) * 1000LL);

  // 核心并发基础设施（声明顺序严格对应析构逆序：reactorStopper 先停 Reactor，pool 再析构并 join 全部工作线程，
  // 随后才依次销毁被协程/回调引用的 reactor、tracker、信号量与 dispatcher，正常退出与异常栈展开均零 UAF）：
  //   1. dispatcher（独立 Redis 写连接）
  //   2. inFlightSem（控制最多拉取 workerSlots 个在途任务，防未开始任务滞留 PEL 或撑爆 /tmp）
  //   3. transcodeSem（独立限制重度 libx264 软编并发数；默认 2 workers + 1 transcode 保障 1 慢 + 1 快无阻塞并发）
  //   4. tracker（精准记录在途 msgId 与优雅停机汇合）
  //   5. reactor（VW-1 epoll IoReactor；声明在 pool 之前 ⇒ 析构在 pool 之后，
  //      保证线程池排空时仍在跑的协程 co_await 它不会 UAF；它恢复协程时又会回调 tracker/信号量，故声明在它们之后）
  //   6. pool（有界线程池，队列容量 = workerSlots * 16 确保内部 whenAll 子协程与 Reactor 投递永不阻塞死锁）
  //   7. reactorStopper（声明在 pool 之后 ⇒ 异常栈展开时最先执行：先以 Cancelled 把挂起协程投回仍存活的 pool，
  //      再由 pool 析构排空；若先析构 pool，Reactor 停机时手里的 ThreadPool* 就悬空了）
  RedisResultDispatcher dispatcher{cfg_};
  std::counting_semaphore<kMaxWorkerSlots> inFlightSem{workerSlots};
  std::counting_semaphore<kMaxTranscodeSlots> transcodeSem{transcodeSlots};
  ActiveJobTracker tracker;
  std::optional<IoReactor> reactor;
  if (cfg_.ioMode == IoMode::Reactor) {
    try {
      reactor.emplace();
    } catch (const std::exception&) {
      log::warn("io reactor init failed, fallback io_mode=blocking");
    }
  }
  ThreadPool pool{static_cast<std::size_t>(workerSlots), static_cast<std::size_t>(workerSlots) * 16};
  struct ReactorStopper {
    std::optional<IoReactor>& r;
    ~ReactorStopper() {
      if (r) r->stop();
    }
  } reactorStopper{reactor};
  IoReactor* const reactorPtr = reactor ? &*reactor : nullptr;

  log::info(std::string{"video worker concurrency ready io_mode="} +
            std::string{ioModeName(reactorPtr ? IoMode::Reactor : IoMode::Blocking)} +
            " workers=" + std::to_string(workerSlots) + " max_transcode=" + std::to_string(transcodeSlots));

  // 独立心跳线程（独占 Redis 连接）：每 10 秒刷新心跳键，零敏感日志
  std::jthread hbThread([this, &hbKey](std::stop_token st) {
    while (!st.stop_requested()) {
      try {
        auto hbRedis = makeRedisClient(cfg_.redisUrl, 2000ms);
        while (!st.stop_requested()) {
          hbRedis.set(hbKey, std::to_string(nowEpochMs()), std::chrono::seconds(kHeartbeatTtlSec));
          interruptibleSleep(st, 10s);
        }
      } catch (const sw::redis::Error&) {
        if (!st.stop_requested()) {
          log::warn("heartbeat failed category=redis_error");
          interruptibleSleep(st, 2s);
        }
      } catch (const std::exception&) {
        if (!st.stop_requested()) {
          log::warn("heartbeat failed category=exception");
          interruptibleSleep(st, 2s);
        }
      }
    }
  });

  std::unordered_map<std::string, int> localAttempts;
  auto backoff = 500ms;

  // 主消费循环（独占一条 Redis 读连接）：先拿 inFlightSem 槽位再拉流，天然背压防 PEL 与 /tmp 堆积
  while (!stopToken.stop_requested()) {
    try {
      auto redis = makeRedisClient(cfg_.redisUrl, 5000ms);
      ensureGroup(redis, jobs, cfg_.groupName);
      backoff = 500ms;

      while (!stopToken.stop_requested()) {
        // 清理已完成任务的本地重试计数缓存（仅在主消费线程操作 localAttempts，零数据竞争）
        tracker.drainCompleted(localAttempts);

        // 0. 必须先获取在途任务槽位（上限 = GS_VID_WORKERS），所有槽位满时在此优雅等待，不提前拉空 Redis Stream
        auto inFlightPermit = acquireSemaphoreInterruptible(inFlightSem, stopToken, 100ms);
        if (!inFlightPermit) break;

        std::vector<StreamEntry> entries;
        bool fromAutoclaim = false;

        // 1. 优先用 XAUTOCLAIM 接管超期未 ACK 的悬挂任务（Worker 重启或崩溃恢复）
        try {
          auto reply = redis.command("XAUTOCLAIM", jobs, cfg_.groupName, cfg_.consumerName,
                                     std::to_string(claimIdleMs), "0-0", "COUNT", "1");
          if (reply && reply->type == REDIS_REPLY_ARRAY && reply->elements >= 2) {
            const auto* msgList = reply->element[1];
            if (msgList && msgList->type == REDIS_REPLY_ARRAY) {
              for (std::size_t i = 0; i < msgList->elements; ++i) {
                const auto* item = msgList->element[i];
                if (!item || item->type != REDIS_REPLY_ARRAY || item->elements < 2) continue;
                const std::string msgId = item->element[0]->str ? item->element[0]->str : "";
                Attrs attrs;
                const auto* kv = item->element[1];
                if (kv && kv->type == REDIS_REPLY_ARRAY) {
                  for (std::size_t j = 0; j + 1 < kv->elements; j += 2) {
                    if (kv->element[j]->str && kv->element[j + 1]->str) {
                      attrs.emplace(kv->element[j]->str, kv->element[j + 1]->str);
                    }
                  }
                }
                if (!msgId.empty()) {
                  entries.emplace_back(msgId, std::move(attrs));
                  fromAutoclaim = true;
                }
              }
            }
          }
        } catch (...) {
          // 空流或 NOGROUP 交给下方 xreadgroup 统一处理
        }

        // 2. 无悬挂任务时，阻塞读取 1 条新任务（BLOCK 1000ms 兼顾即时性与停机响应速度）
        if (entries.empty()) {
          std::unordered_map<std::string, std::vector<StreamEntry>> readRes;
          redis.xreadgroup(cfg_.groupName, cfg_.consumerName, jobs, ">", 1000ms, 1,
                           std::inserter(readRes, readRes.end()));
          if (auto it = readRes.find(jobs); it != readRes.end()) {
            entries = std::move(it->second);
          }
        }

        if (entries.empty()) {
          continue;  // RAII 自动归还 inFlightPermit
        }

        auto& [msgId, attrsOpt] = entries.front();
        if (stopToken.stop_requested()) break;
        if (!attrsOpt.has_value()) {
          dispatcher.enqueueAck(msgId);
          continue;
        }

        if (tracker.isActive(msgId)) {
          continue;  // 该消息已在途，避免误累加 localAttempts 或重复派发（RAII 归还 inFlightPermit）
        }

        if (localAttempts.size() >= kMaxLocalAttemptCache) localAttempts.clear();
        const int pelCount = fromAutoclaim ? queryDeliveryCount(redis, jobs, cfg_.groupName, msgId) : 1;
        const int count = std::max(++localAttempts[msgId], pelCount);

        if (count > kMaxJobAttempts) {
          if (const auto itId = attrsOpt->find("media_id");
              itId != attrsOpt->end() && isUuidLike(itId->second)) {
            dispatcher.enqueueResultAndAck(
                ResultPayload{
                    .mediaId = itId->second,
                    .status = "failed",
                    .errorCode = "internal",
                    .errorReason = "视频处理多次失败，请换一段试试",
                },
                msgId);
          } else {
            dispatcher.enqueueAck(msgId);
          }
          if (const auto itStage = attrsOpt->find("staging_key");
              itStage != attrsOpt->end() && isSafeStagingKey(itStage->second)) {
            (void)s3.deleteObject(itStage->second);
          }
          localAttempts.erase(msgId);
          log::warn("poison video job dropped after max attempts");
          continue;
        }

        if (!tracker.tryRegister(msgId)) {
          continue;  // 该消息已在途，不重复派发（RAII 归还 inFlightPermit）
        }

        // 将 inFlightPermit 移交给异步协程完成回调：任务彻底结束且帧已销毁后才释放槽位；
        // 若协程帧或 shared_ptr 分配失败抛异常，catch 回滚 tracker.markDone 防止停机 waitAllDone 死锁。
        try {
          auto permitHolder = std::make_shared<ScopedSemaphorePermit<kMaxWorkerSlots>>(std::move(inFlightPermit));
          std::string coroMsgId = msgId;
          std::string callbackMsgId = msgId;
          Attrs movedAttrs = std::move(*attrsOpt);

          spawnTask(
              handleJobCoro(cfg_, s3, pool, reactorPtr, transcodeSem, dispatcher, std::move(coroMsgId),
                            std::move(movedAttrs), stopToken),
              [&tracker, capturedMsgId = std::move(callbackMsgId),
               permitHolder = std::move(permitHolder)](bool completed) {
                tracker.markDone(capturedMsgId, completed);
                permitHolder->release();
              });
        } catch (...) {
          tracker.markDone(msgId, false);
          throw;
        }
      }
    } catch (const sw::redis::ReplyError& e) {
      if (stopToken.stop_requested()) break;
      if (std::string_view{e.what()}.find("NOGROUP") != std::string_view::npos) {
        continue;  // 测试重置 Redis FLUSHDB 后消费组消失，立即重建消费组
      }
      log::warn("worker loop error category=redis_reply");
      interruptibleSleep(stopToken, backoff);
      backoff = std::min<std::chrono::milliseconds>(backoff * 2, 10s);
    } catch (const sw::redis::Error&) {
      if (stopToken.stop_requested()) break;
      log::warn("worker loop error category=redis_conn");
      interruptibleSleep(stopToken, backoff);
      backoff = std::min<std::chrono::milliseconds>(backoff * 2, 10s);
    } catch (const std::exception&) {
      if (stopToken.stop_requested()) break;
      log::warn("worker loop error category=exception");
      interruptibleSleep(stopToken, backoff);
      backoff = std::min<std::chrono::milliseconds>(backoff * 2, 10s);
    }
  }

  // 严格逆序优雅停机：等待全部在途协程收尾并销毁帧 -> 停 Reactor（此时已无挂起者；兜底以 Cancelled 唤醒并 join）
  // -> 排空并汇合线程池 -> 冲刷 Redis 结果与 ACK -> 停止心跳
  tracker.waitAllDone();
  if (reactor) reactor->stop();
  pool.shutdown();
  dispatcher.drainAndStop();
  hbThread.request_stop();
  if (hbThread.joinable()) hbThread.join();
  return 0;
}

int runWorkerHealthcheck(const WorkerConfig& cfg) {
  try {
    auto redis = makeRedisClient(cfg.redisUrl, 1500ms);
    const auto val = redis.get(heartbeatKey(cfg));
    if (!val) return 1;
    const auto ts = parseI64(*val);
    if (!ts) return 1;
    return (nowEpochMs() - *ts <= kHeartbeatFreshMs) ? 0 : 1;
  } catch (...) {
    return 1;
  }
}

}  // namespace gs::vid
