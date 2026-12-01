#include "worker.hpp"

#include <sw/redis++/redis++.h>

#include <algorithm>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "ffmpeg_cmd.hpp"
#include "log.hpp"
#include "mp4_privacy.hpp"
#include "process.hpp"
#include "raii.hpp"
#include "s3_client.hpp"

namespace gs::vid {
namespace {

using namespace std::chrono_literals;

constexpr int kMaxJobAttempts = 3;
constexpr long long kClaimIdleMs = 180'000;
constexpr std::int64_t kHeartbeatTtlSec = 30;
constexpr std::int64_t kHeartbeatFreshMs = 30'000;
constexpr std::size_t kMaxLocalAttemptCache = 1024;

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

bool readFileBytes(const std::filesystem::path& p, std::vector<std::byte>& out) {
  std::ifstream ifs(p, std::ios::binary | std::ios::ate);
  if (!ifs) return false;
  const auto sz = ifs.tellg();
  if (sz <= 0) return false;
  out.resize(static_cast<std::size_t>(sz));
  ifs.seekg(0, std::ios::beg);
  return static_cast<bool>(ifs.read(reinterpret_cast<char*>(out.data()), sz));
}

bool writeFileBytes(const std::filesystem::path& p, std::span<const std::byte> data) {
  std::ofstream ofs(p, std::ios::binary | std::ios::trunc);
  if (!ofs) return false;
  ofs.write(reinterpret_cast<const char*>(data.data()), static_cast<std::streamsize>(data.size()));
  return ofs.good();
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

void publishResult(sw::redis::Redis& redis,
                   const std::string& stream,
                   const std::string& mediaId,
                   const std::string& status,
                   const std::string& objectKey,
                   const std::string& posterKey,
                   int width,
                   int height,
                   std::int64_t durationMs,
                   std::int64_t byteSize,
                   const std::string& errorCode,
                   const std::string& errorReason) {
  const std::vector<std::pair<std::string, std::string>> fields = {
      {"media_id", mediaId},
      {"status", status},
      {"object_key", objectKey},
      {"poster_key", posterKey},
      {"width", std::to_string(width)},
      {"height", std::to_string(height)},
      {"duration_ms", std::to_string(durationMs)},
      {"byte_size", std::to_string(byteSize)},
      {"error_code", errorCode},
      {"error_reason", errorReason},
  };
  redis.xadd(stream, "*", fields.begin(), fields.end());
}

bool handleJob(sw::redis::Redis& redis,
               const WorkerConfig& cfg,
               const S3Client& s3,
               const Attrs& attrs,
               std::stop_token stopToken) {
  const auto itId = attrs.find("media_id");
  const auto itStage = attrs.find("staging_key");
  const auto itPurpose = attrs.find("purpose");
  if (itId == attrs.end() || itStage == attrs.end()) return true;

  const std::string& mediaId = itId->second;
  const std::string& stagingKey = itStage->second;
  if (!isUuidLike(mediaId) || !isSafeStagingKey(stagingKey)) {
    log::warn("dropped malformed stream job category=invalid_envelope");
    return true;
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
  const std::string resStream = resultsStream(cfg);

  // 告知后端进入 processing（幂等状态展示）
  publishResult(redis, resStream, mediaId, "processing", "", "", 0, 0, 0, 0, "", "");

  const std::filesystem::path jobRoot = std::filesystem::path{cfg.workDir} / mediaId;
  TempDir tempDir{jobRoot};
  const std::filesystem::path rawPath = tempDir.path() / "input.bin";
  const std::filesystem::path outPath = tempDir.path() / "output.mp4";
  const std::filesystem::path posterPath = tempDir.path() / "poster.jpg";

  auto failJob = [&](const std::string& code, const std::string& reason) {
    publishResult(redis, resStream, mediaId, "failed", "", "", 0, 0, 0, 0, code, reason);
    (void)s3.deleteObject(stagingKey);
  };

  // 1. 流式下载 staging 视频（硬上限 jobMaxBytes）
  const auto dl = s3.downloadToFile(stagingKey, rawPath, jobMaxBytes);
  if (!dl.ok) {
    failJob(dl.httpStatus == 404 ? "not_found" : "invalid_input",
            dl.errorReason.empty() ? "视频还没上传完，请重试" : dl.errorReason);
    return true;
  }

  // 2. ffprobe 探测原片：校验存在视频流、分辨率 1..8192 与时长 100ms..maxDurationMs
  const auto probeArgs = buildFfprobeArgs(rawPath.string());
  const auto probeRes = runProcess(probeArgs, 20s, stopToken);
  if (probeRes.cancelled) return false;
  if (probeRes.timedOut || probeRes.exitCode != 0) {
    failJob("invalid_input", "视频无法识别，换成 MP4 试试");
    return true;
  }
  // 原片允许容器无时长（MediaRecorder WebM），真实时长交给转码成品复核
  const auto probeInfo = parseFfprobeJson(probeRes.output, cfg.maxDurationMs, true);
  if (!probeInfo) {
    failJob("invalid_input", "视频时长或尺寸超出限制（最长 60 秒）");
    return true;
  }

  // 3. 参数化 ffmpeg 转码 720p H.264/AAC + faststart + -map_metadata -1 剥离全部元数据
  const auto transcodeArgs =
      buildTranscodeArgs(rawPath.string(), outPath.string(), cfg.ffmpegThreads, cfg.maxDurationMs);
  const auto transRes = runProcess(transcodeArgs, std::chrono::seconds(cfg.timeoutSec), stopToken);
  if (transRes.cancelled) return false;
  if (transRes.timedOut || transRes.exitCode != 0) {
    failJob("invalid_input", "视频处理超时或格式不支持，换一段再试");
    return true;
  }

  // 4. 探测成品 MP4 的真实输出宽高与时长（缩放后尺寸以成品为准）
  const auto outProbeRes = runProcess(buildFfprobeArgs(outPath.string()), 15s, stopToken);
  if (outProbeRes.cancelled) return false;
  const auto outInfo = parseFfprobeJson(outProbeRes.output, cfg.maxDurationMs);
  if (!outInfo) {
    failJob("internal", "视频封装异常，请重试");
    return true;
  }
  // 原片时长未知时，ffmpeg 的 -t 上限可能已把超长视频静默截断：
  // 成品时长贴近上限即说明原片大概率超过 60 秒，按超长拒收，绝不把截断片段当成完整视频发布。
  if (probeInfo->durationMs == 0 && outInfo->durationMs >= cfg.maxDurationMs - 200) {
    failJob("invalid_input", "视频时长或尺寸超出限制（最长 60 秒）");
    return true;
  }

  // 5. 原地中和 ffmpeg 封装残留盒子（udta/meta/uuid 等改为等长 free + 清零），再做 ISO-BMFF 零拷贝复检
  std::vector<std::byte> mp4Bytes;
  if (!readFileBytes(outPath, mp4Bytes)) {
    failJob("internal", "读取转码视频失败");
    return true;
  }
  if (neutralizeMp4Metadata(mp4Bytes) && !writeFileBytes(outPath, mp4Bytes)) {
    failJob("internal", "写入清洗后视频失败");
    return true;
  }
  const auto scan = scanMp4Privacy(mp4Bytes);
  if (!scan.clean()) {
    log::warn("mp4 privacy scan rejected output");
    failJob("invalid_input", "视频包含无法清除的定位元数据，换一段再试");
    return true;
  }

  // 6. 从已清洗的成品 MP4 抽封面帧（避免原片带 GPS 信息漏进图片）
  const std::int64_t safePosterMs =
      std::clamp<std::int64_t>(posterMs, 0, std::max<std::int64_t>(0, outInfo->durationMs - 100));
  const auto posterArgs = buildPosterArgs(outPath.string(), posterPath.string(), safePosterMs);
  const auto posterRes = runProcess(posterArgs, 15s, stopToken);
  if (posterRes.cancelled) return false;
  if (posterRes.timedOut || posterRes.exitCode != 0) {
    failJob("internal", "视频封面截取失败，请重试");
    return true;
  }

  // 7. 上传成品 MP4 与封面，再清理 staging 原片并发布 ready 结果
  const auto upVid = s3.uploadFromFile(objectKey, outPath, "video/mp4");
  const auto upPoster = s3.uploadFromFile(posterKey, posterPath, "image/jpeg");
  if (!upVid.ok || !upPoster.ok) {
    if (upVid.ok) (void)s3.deleteObject(objectKey);
    if (upPoster.ok) (void)s3.deleteObject(posterKey);
    failJob("internal", "上传转码结果失败，请重试");
    return true;
  }

  (void)s3.deleteObject(stagingKey);
  publishResult(redis, resStream, mediaId, "ready", objectKey, posterKey, outInfo->width, outInfo->height,
                outInfo->durationMs, upVid.byteSize, "", "");
  log::info("transcoded video ready duration_ms=" + std::to_string(outInfo->durationMs) +
            " bytes=" + std::to_string(upVid.byteSize));
  return true;
}

}  // namespace

VideoWorker::VideoWorker(WorkerConfig cfg) : cfg_{std::move(cfg)} {}

int VideoWorker::run(std::stop_token stopToken) {
  const S3Client s3{cfg_};
  const std::string jobs = jobsStream(cfg_);
  const std::string hbKey = heartbeatKey(cfg_);

  // 独立心跳线程（std::jthread + stop_token）：复用长连接每 10 秒刷新心跳键，零敏感日志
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

  // 外层连接恢复循环：正常空闲时复用同一条 Redis 长连接消费 Stream，避免每 3s 重建连接与 TIME_WAIT 堆积
  while (!stopToken.stop_requested()) {
    try {
      auto redis = makeRedisClient(cfg_.redisUrl, 5000ms);
      ensureGroup(redis, jobs, cfg_.groupName);
      backoff = 500ms;

      while (!stopToken.stop_requested()) {
        std::vector<StreamEntry> entries;
        bool fromAutoclaim = false;

        // 1. 优先用 XAUTOCLAIM 接管超过 180s 未 ACK 的悬挂任务（Worker 重启或崩溃恢复）
        try {
          auto reply = redis.command("XAUTOCLAIM", jobs, cfg_.groupName, cfg_.consumerName,
                                     std::to_string(kClaimIdleMs), "0-0", "COUNT", "1");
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

        // 2. 无悬挂任务时，阻塞读取新任务（BLOCK 2000ms 兼顾即时性与停机响应速度）
        if (entries.empty()) {
          std::unordered_map<std::string, std::vector<StreamEntry>> readRes;
          redis.xreadgroup(cfg_.groupName, cfg_.consumerName, jobs, ">", 2000ms, 1,
                           std::inserter(readRes, readRes.end()));
          if (auto it = readRes.find(jobs); it != readRes.end()) {
            entries = std::move(it->second);
          }
        }

        // 3. 严格单并发串行转码并 ACK，防止 2C2G 节点同时拉起多个 ffmpeg 打满 CPU/内存
        for (const auto& [msgId, attrsOpt] : entries) {
          if (stopToken.stop_requested()) break;
          if (!attrsOpt.has_value()) {
            redis.xack(jobs, cfg_.groupName, msgId);
            continue;
          }

          if (localAttempts.size() >= kMaxLocalAttemptCache) localAttempts.clear();
          const int pelCount = fromAutoclaim ? queryDeliveryCount(redis, jobs, cfg_.groupName, msgId) : 1;
          const int count = std::max(++localAttempts[msgId], pelCount);

          if (count > kMaxJobAttempts) {
            if (const auto itId = attrsOpt->find("media_id");
                itId != attrsOpt->end() && isUuidLike(itId->second)) {
              publishResult(redis, resultsStream(cfg_), itId->second, "failed", "", "", 0, 0, 0, 0, "internal",
                            "视频处理多次失败，请换一段试试");
            }
            if (const auto itStage = attrsOpt->find("staging_key");
                itStage != attrsOpt->end() && isSafeStagingKey(itStage->second)) {
              (void)s3.deleteObject(itStage->second);
            }
            redis.xack(jobs, cfg_.groupName, msgId);
            localAttempts.erase(msgId);
            log::warn("poison video job dropped after max attempts");
            continue;
          }

          const bool completed = handleJob(redis, cfg_, s3, *attrsOpt, stopToken);
          if (completed) {
            redis.xack(jobs, cfg_.groupName, msgId);
            localAttempts.erase(msgId);
          }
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
