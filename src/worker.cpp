// 【文件导读】
// 解决什么问题：这是视频 Worker 的业务核心。后端把「待处理视频」作为一条消息写进 Redis Stream（jobs 流），
// 本文件负责：可靠地领取消息 → 下载原片 → 探测 → 快速重封装或完整转码 → MP4 隐私审计 → 截封面 →
// 并发上传成品与封面 → 把结果写进 results 流并确认（ACK）消息。
// 整体数据流（上游 → 下游）：
//   main.cpp 创建 VideoWorker 并调用 run()
//   → run() 主循环：XAUTOCLAIM / XREADGROUP 从 jobs 流领取 1 条消息
//   → spawnTask(handleJobCoro(...))：每条消息一个协程，在线程池上执行流水线
//      · S3Client（s3_client.cpp）下载/上传/删除对象
//      · runChild → runProcessAsync / runProcess（process.cpp）运行 ffprobe/ffmpeg，参数来自 ffmpeg_cmd.cpp
//      · neutralizeMp4MetadataFile / scanMp4PrivacyFile（mp4_privacy.cpp）隐私审计
//      · whenAll（coro_task.hpp）并发上传
//   → RedisResultDispatcher 独立线程按顺序 XADD 结果流 + XACK 消息
//   → 后端消费 results 流更新数据库。
// 主要类型/函数（文件内顺序）：
// - nowEpochMs / parseI64 / interruptibleSleep：小工具
// - isUuidLike / isSafeStagingKey / safeExtFromKey：消息字段的安全校验
// - makeRedisClient / ensureGroup / queryDeliveryCount：Redis 连接与消费组工具
// - ResultPayload + RedisResultDispatcher：结果与 ACK 的单线程串行发送器
// - ActiveJobTracker：在途消息登记与停机汇合
// - uploadFileOnPool / runChild：流水线中的两个子协程
// - handleJobCoro：单个任务的完整流水线（最重要）
// - VideoWorker::run：主消费循环与停机顺序（最重要）
// - runWorkerHealthcheck：健康检查
// 建议阅读顺序：先看下面 Redis Stream 速览 → run() → handleJobCoro → RedisResultDispatcher → ActiveJobTracker → 其余工具函数。
//
// 【Redis Stream 速览（本项目第一次出现）】
// - Stream 是 Redis 中只追加的消息日志，每条消息有形如「毫秒时间戳-序号」的 ID 和若干 field/value 对。
// - 消费组（consumer group）：多个消费者共享一个读取进度；XGROUP CREATE 创建组（MKSTREAM 可顺带创建空流）。
// - XREADGROUP GROUP g c BLOCK ms COUNT n STREAMS s >：以消费者 c 身份读取组内「从未投递过」的新消息，
//   没有就最多阻塞 ms 毫秒；读到的消息进入该组的 PEL（Pending Entries List，待确认列表）。
// - XACK s g id：确认处理完成，把消息从 PEL 移除。没有 ACK 的消息一直留在 PEL，可被重新领取（至少一次投递语义）。
// - XPENDING s g start end count：查看 PEL 详情，其中 times_delivered 记录该消息被投递了几次（跨进程重启也保留）。
// - XAUTOCLAIM s g c min-idle start COUNT n：把 PEL 中闲置超过 min-idle 毫秒的消息转到消费者 c 名下并返回，
//   用于接管崩溃消费者遗留的消息；每次接管会使 times_delivered 加一。
// - XADD s * f v ...：追加一条消息（* 表示由 Redis 生成 ID）。本 Worker 用它写结果流。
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

// 常量：kMaxJobAttempts 同一消息最多处理 3 次，超过视为「毒丸」直接判失败；kHeartbeatTtlSec 心跳键过期时间；
// kHeartbeatFreshMs 健康检查认为心跳新鲜的阈值；kMaxLocalAttemptCache 本地重试计数表上限（满了整表清空防无限增长）；
// kMaxWorkerSlots / kMaxTranscodeSlots 两个信号量的编译期上限（运行时值由配置决定且不超过它们）。
constexpr int kMaxJobAttempts = 3;
constexpr std::int64_t kHeartbeatTtlSec = 30;
constexpr std::int64_t kHeartbeatFreshMs = 30'000;
constexpr std::size_t kMaxLocalAttemptCache = 1024;
constexpr std::ptrdiff_t kMaxWorkerSlots = 8;
constexpr std::ptrdiff_t kMaxTranscodeSlots = 4;

// Attrs：一条 Stream 消息的 field → value；StreamEntry：(消息 ID, 字段)，字段为空表示消息已被删除。
using Attrs = std::unordered_map<std::string, std::string>;
using StreamEntry = std::pair<std::string, std::optional<Attrs>>;

// nowEpochMs：当前 Unix 时间（毫秒），用于心跳值。
std::int64_t nowEpochMs() noexcept {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

// parseI64：严格解析整个字符串为 int64，有任何多余字符或溢出都返回 nullopt。
// std::from_chars（C++17）：不分配内存、不受 locale 影响、不抛异常的数字解析，返回 {停止位置, 错误码}。
std::optional<std::int64_t> parseI64(std::string_view s) noexcept {
  if (s.empty()) return std::nullopt;
  std::int64_t out = 0;
  const auto [ptr, ec] = std::from_chars(s.data(), s.data() + s.size(), out);
  if (ec != std::errc{} || ptr != s.data() + s.size()) return std::nullopt;
  return out;
}

// interruptibleSleep：睡 d 时长，但 st 被请求停止时立刻醒来。实现上是用一个永远为 false 的谓词去等条件变量，
// 借助 condition_variable_any 的 stop_token 重载实现「可中断的 sleep」。
void interruptibleSleep(std::stop_token st, std::chrono::milliseconds d) {
  std::mutex m;
  std::condition_variable_any cv;
  std::unique_lock lock{m};
  cv.wait_for(lock, st, d, [] { return false; });
}

// isHexDigit：是否为十六进制字符。
bool isHexDigit(char c) noexcept {
  return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
}

// 严格校验 media_id 为标准 UUID（防路径穿越写入任意 /tmp 子目录或污染 S3 对象键）
// isUuidLike：36 位、第 8/13/18/23 位为 '-'、其余为十六进制。mediaId 会拼进本地路径和 S3 键，必须先校验。
bool isUuidLike(std::string_view s) noexcept {
  if (s.size() != 36) return false;
  for (std::size_t i = 0; i < s.size(); ++i) {
    const bool dashSlot = (i == 8 || i == 13 || i == 18 || i == 23);
    if (dashSlot ? s[i] != '-' : !isHexDigit(s[i])) return false;
  }
  return true;
}

// 严格限制 Worker 只允许下载/清理 staging/ 前缀对象，严禁含 ".." 或控制字符
// isSafeStagingKey：必须以 staging/ 开头、长度 9..256、不含 ".." 和反斜杠、只含可见 ASCII 字符。
bool isSafeStagingKey(std::string_view key) noexcept {
  if (!key.starts_with("staging/") || key.size() <= 8 || key.size() > 256) return false;
  if (key.find("..") != std::string_view::npos || key.find('\\') != std::string_view::npos) return false;
  for (unsigned char c : key) {
    if (c <= 0x20 || c >= 0x7f) return false;
  }
  return true;
}

// 从 stagingKey 提取安全扩展名（仅保留 1..6 位字母数字），辅助 ffmpeg 识别少数无明显魔数的容器（如 MPEG-TS）
// safeExtFromKey：取最后一个 '.' 之后的扩展名，只接受 1..6 位字母数字并转小写；否则返回 "bin"。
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

// makeRedisClient：按 URL 创建 redis-plus-plus 客户端。connect_timeout 连接超时 2s；socket_timeout 单次读写超时
// （主循环用 5s，需大于 XREADGROUP 的 BLOCK 1s）；keep_alive 开启 TCP 保活。
// sw::redis::Redis 内部有连接池，但本文件约定每个线程各自创建、各自使用，不跨线程共享。
sw::redis::Redis makeRedisClient(const std::string& url, std::chrono::milliseconds socketTimeout) {
  sw::redis::ConnectionOptions connOpts = sw::redis::Uri(url).connection_options();
  connOpts.connect_timeout = 2000ms;
  connOpts.socket_timeout = socketTimeout;
  connOpts.keep_alive = true;
  return sw::redis::Redis{connOpts};
}

// ensureGroup：创建消费组（起始 ID "0" 表示从流的最开头消费，true 表示流不存在时一并创建）；
// 组已存在时 Redis 返回 BUSYGROUP 错误，属于正常情况，忽略；其他错误继续抛出。
void ensureGroup(sw::redis::Redis& redis, const std::string& stream, const std::string& group) {
  try {
    redis.xgroup_create(stream, group, "0", true);
  } catch (const sw::redis::ReplyError& e) {
    if (std::string_view{e.what()}.find("BUSYGROUP") == std::string_view::npos) throw;
  }
}

// 查询 Redis Stream PEL 中某条消息的持久化投递次数（times_delivered）：
// 即使毒丸视频导致 Worker 进程 OOM 重启，跨重启的累计重试次数也不会丢失，杜绝无限崩溃死循环
// queryDeliveryCount：用 XPENDING 扩展形式查询一条消息的投递次数。回复是数组的数组，
// 每项为 [消息ID, 消费者名, 闲置毫秒, 投递次数]，取下标 3。结果夹在 1..1000；查询失败返回 1（保守地视为首次）。
// redis.command 返回 hiredis 的原始 redisReply：type 标明类型（ARRAY/INTEGER/STRING...），elements/element[] 是数组成员。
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
// ResultPayload：写入 results 流的一条结果。status 取值 processing / ready / failed；
// ready 时带成品与封面对象键、宽高、时长、字节数；failed 时带 errorCode 与给用户看的中文 errorReason。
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

// RedisResultDispatcher：单线程串行执行 XADD 结果与 XACK 的发送器。
// 所有权：run() 中第一个创建的局部对象（最后销毁）；内部 jthread 在构造时启动，drainAndStop/析构时汇合。
// 线程安全：enqueue* 可被任意线程调用（工作线程、Reactor 线程、主线程），mu_ 保护 queue_ 与 closing_；
// Redis 写连接只在内部线程 runLoop 中创建和使用。
class RedisResultDispatcher {
 public:
  // 构造：复制所需配置（流名、组名、Redis 地址），最后初始化 thread_（成员声明顺序保证此时其他成员已就绪）。
  explicit RedisResultDispatcher(const WorkerConfig& cfg)
      : redisUrl_{cfg.redisUrl},
        jobs_{jobsStream(cfg)},
        results_{resultsStream(cfg)},
        group_{cfg.groupName},
        thread_{[this] { runLoop(); }} {}

  ~RedisResultDispatcher() { drainAndStop(); }

  RedisResultDispatcher(const RedisResultDispatcher&) = delete;
  RedisResultDispatcher& operator=(const RedisResultDispatcher&) = delete;

  // enqueueResult：只写结果、不 ACK（用于中间状态 processing）。已关闭时静默丢弃。
  void enqueueResult(ResultPayload payload) {
    {
      std::lock_guard lock{mu_};
      if (closing_) return;
      queue_.push_back(Command{.result = std::move(payload), .ackMsgId = {}});
    }
    cv_.notify_one();
  }

  // enqueueAck：只 ACK、不写结果（用于格式非法/已删除的消息，直接丢弃）。
  void enqueueAck(std::string msgId) {
    if (msgId.empty()) return;
    {
      std::lock_guard lock{mu_};
      if (closing_) return;
      queue_.push_back(Command{.result = std::nullopt, .ackMsgId = std::move(msgId)});
    }
    cv_.notify_one();
  }

  // enqueueResultAndAck：写终态结果并 ACK，二者放在同一条命令里保证「结果写成功后才 ACK」。
  void enqueueResultAndAck(ResultPayload payload, std::string msgId) {
    {
      std::lock_guard lock{mu_};
      if (closing_) return;
      queue_.push_back(Command{.result = std::move(payload), .ackMsgId = std::move(msgId)});
    }
    cv_.notify_one();
  }

  // 优雅停机：所有工作协程已结束入队后再调用，排空队列中全部结果与 XACK 后退出写线程
  // drainAndStop：置 closing_ 后唤醒写线程；写线程会把队列中剩余命令全部执行完才退出，这里 join 等待。可重复调用。
  void drainAndStop() noexcept {
    {
      std::lock_guard lock{mu_};
      closing_ = true;
    }
    cv_.notify_all();
    if (thread_.joinable()) thread_.join();
  }

 private:
  // Command：队列中的一条命令。result 可空（纯 ACK）；ackMsgId 可空（纯结果）；resultSent 记录结果是否已写出，
  // 用于重试时跳过已成功的 XADD。
  struct Command {
    std::optional<ResultPayload> result;
    std::string ackMsgId;
    bool resultSent = false;
  };

  // executeOne：执行一条命令（运行在写线程）。失败抛 sw::redis::Error，由 runLoop 捕获重试。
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

  // runLoop：写线程主体。
  // ① 持锁等待「队列非空 或 关闭」；队列空且已关闭则退出；
  // ② 取出队首命令，锁外执行；
  // ③ 失败时丢弃连接、睡 200ms 后重建连接重试，最多 3 次；3 次都失败则放弃该命令
  //    （未 ACK 的消息仍在 PEL 中，之后会被 XAUTOCLAIM 重新处理；但该条结果本身会丢失）。
  // std::condition_variable::wait(lock, pred)：等价于 while(!pred()) wait(lock)，自动处理虚假唤醒。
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

  // 成员：redisUrl_/jobs_/results_/group_ 构造后只读；mu_ 保护 queue_ 与 closing_；cv_ 通知写线程；
  // thread_ 最后声明，保证构造时最后启动、析构时最先汇合。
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
// ActiveJobTracker：记录「正在处理中」的消息 ID 集合。
// 所有权：run() 的局部对象；在任务完成回调（任意线程）与主循环线程之间共享。
// 线程安全：mu_ 保护 active_ 与 completed_；cv_ 在任务结束时通知 waitAllDone。
class ActiveJobTracker {
 public:
  // isActive：该消息是否正在处理（主循环用来跳过被 XAUTOCLAIM 重复领到的在途消息）。
  bool isActive(const std::string& msgId) const {
    std::lock_guard lock{mu_};
    return active_.contains(msgId);
  }

  // tryRegister：登记为在途；已在途返回 false。
  bool tryRegister(const std::string& msgId) {
    std::lock_guard lock{mu_};
    return active_.insert(msgId).second;
  }

  // markDone：任务结束时调用（spawnTask 的完成回调，运行在工作线程或 Reactor 线程）。
  // completed=true 表示流水线走完（成功或业务失败都已 ACK），把 ID 记入 completed_ 以便主线程清理重试计数；
  // completed=false 表示被取消/中断，未 ACK，保留重试计数。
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
  // drainCompleted：主循环线程调用。先在锁内把 completed_ 整体换出，再在锁外删除 localAttempts 中对应项
  // （localAttempts 只属于主线程，避免工作线程直接改它）。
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

  // waitAllDone：阻塞直到没有在途任务（停机时调用）。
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
// uploadFileOnPool：whenAll 的子任务。先 scheduleOn 切到线程池（这样两个上传才会在两个线程上真正并行），
// 再同步执行上传。key/filePath/contentType 按值传入并保存在协程帧里；s3 和 pool 是引用，它们活得比所有协程久。
// scheduleOn 被拒绝（停机）时抛异常，由 whenAll 传播给 handleJobCoro 的 catch。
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
// runChild：根据 IO 模式选择协程版或同步版子进程执行。同步版会阻塞当前线程池线程直到子进程结束。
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

// handleJobCoro：单条消息的完整处理流水线。
// 参数：cfg/s3/pool/reactor/transcodeSem/dispatcher 都是 run() 里的长寿命对象（按引用/指针传）；
// msgId 与 attrs 按值传入，归协程帧所有；stopToken 为全局停机令牌。
// 返回值语义（交给 spawnTask 的回调）：true = 已给出终态（ready/failed 且已安排 ACK，或非法消息已 ACK）；
// false = 被取消/中断，未 ACK，消息留在 PEL 等待之后重新处理。
// 运行线程：spawnTask 在主线程启动它，第一行 scheduleOn 立刻切到线程池；之后每次 co_await runChild（reactor 模式）
// 都可能在不同的池线程上恢复。
// 主流程（准备阶段之后沿用代码中已有的 1–7 步编号）：
//   准备阶段（下文标「准备①–④」）：切线程池；校验消息字段（缺失或非法则直接 ACK 丢弃）；解析 purpose/poster_ms/max_bytes；计算输出键；发 processing
//   1 下载原片 → 2 ffprobe 探测 → 3 尝试快速重封装（失败回退完整转码）→ 4 探测成品 → 5 隐私中和与复检
//   → 6 截封面 → 6.5 体积校验 → 7 并发上传 → 删除 staging 原片 → 写 ready 并 ACK。
// 任一步业务失败调用 failJob（写 failed + ACK + 删除 staging 原片）后返回 true；任一步发现被取消则直接返回 false。
// TempDir 保证无论哪条路径返回，本地临时文件都被删除。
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
  // 准备① 切到线程池：此后主循环线程立即返回继续拉下一条消息。线程池已停机则放弃（返回 false，不 ACK）。
  try {
    co_await scheduleOn(pool, stopToken);
  } catch (...) {
    co_return false;
  }

  // 准备② 校验消息必需字段：缺少 media_id/staging_key 或格式非法的消息无法处理也不可能变好，直接 ACK 丢弃。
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

  // 准备③ 解析可选字段：purpose（chat 或 post，决定输出目录）；poster_ms（封面时刻，负数按 0）；
  // max_bytes（本任务下载上限，只能比全局配置更小）。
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

  // 准备④ 为本任务创建临时目录 <workDir>/<mediaId>/，协程结束（任何路径）时 TempDir 析构自动删除。
  const std::filesystem::path jobRoot = std::filesystem::path{cfg.workDir} / mediaId;
  TempDir tempDir{jobRoot};
  const std::filesystem::path rawPath = tempDir.path() / ("input." + safeExtFromKey(stagingKey));
  const std::filesystem::path outPath = tempDir.path() / "output.mp4";
  const std::filesystem::path posterPath = tempDir.path() / "poster.jpg";

  // failJob：业务失败的统一出口。写 failed 结果并 ACK，同时删除 staging 原片（用户需要重新上传）。
  auto failJob = [&](const std::string& code, const std::string& reason) {
    // 终态结果与 XACK 绑定为同一 Command：若 XADD 失败则绝不执行 XACK，防任务永久滞留 processing
    dispatcher.enqueueResultAndAck(
        ResultPayload{.mediaId = mediaId, .status = "failed", .errorCode = code, .errorReason = reason}, msgId);
    (void)s3.deleteObject(stagingKey);
  };

  if (stopToken.stop_requested()) co_return false;

  // 1. 流式下载 staging 视频（硬上限 jobMaxBytes，不占用重度转码信号量，支持 stopToken 即时中断）
  // 下载是同步阻塞调用（libcurl），占用当前池线程直到完成；404 映射为 not_found，其余失败映射为 invalid_input。
  const auto dl = s3.downloadToFile(stagingKey, rawPath, jobMaxBytes, stopToken);
  if (stopToken.stop_requested()) co_return false;
  if (!dl.ok) {
    failJob(dl.httpStatus == 404 ? "not_found" : "invalid_input",
            dl.errorReason.empty() ? "视频还没上传完，请重试" : dl.errorReason);
    co_return true;
  }

  // 2. 单次 ffprobe 探测原片全部音视频轨、编码、像素格式、旋转与时长
  // 探测原片：allowUnknownDuration=true 允许 WebM 等缺少容器时长的原片（时长记 0，转码后再校验）。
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

  // 快速通道分支：原片已是 H.264 yuv420p 且 ≤1080p，可直接复制视频轨。
  // 重封装成功 → 探测成品 → 原地中和元数据 → 隐私复检，全部通过才采用；任一步不通过就删掉成品，回退到完整转码。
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
      // 慢通道分支：完整转码（快速通道不适用或失败时）。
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
      // 先拿转码名额（可能阻塞当前池线程排队；停机时返回空许可证 → 返回 false）。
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
    // 原片时长未知时，用成品时长补做上限校验：转码参数里有 -t 上限截断，成品时长接近上限说明原片很可能超长。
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
  // 封面时刻夹在 [0, 成品时长 - 100ms]，避免请求超出视频末尾的帧。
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
  // 上传阶段：whenAll 让两个上传子协程在两个池线程上并行；本协程挂起期间不占线程。
  // 结构化绑定 auto [vRes, pRes] 把 pair 拆成两个变量。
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

  // 上传部分失败：删掉成功的那一个，保证不留下「只有视频没有封面」的孤儿对象。
  if (!upVid.ok || !upPoster.ok) {
    if (upVid.ok) (void)s3.deleteObject(objectKey);
    if (upPoster.ok) (void)s3.deleteObject(posterKey);
    if (stopToken.stop_requested()) co_return false;
    failJob("internal", "上传转码结果失败，请重试");
    co_return true;
  }

  // 成功收尾：删除 staging 原片，写 ready 结果并 ACK。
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

// 构造：只保存配置，不连接任何外部服务。
VideoWorker::VideoWorker(WorkerConfig cfg) : cfg_{std::move(cfg)} {}

// run：Worker 主函数，运行在主线程，直到停机才返回。
// 主流程：
// ① 清扫 workDir 下上次崩溃遗留的临时目录；
// ② 计算并发参数与 XAUTOCLAIM 闲置阈值；
// ③ 按固定顺序创建并发基础设施（顺序决定析构顺序，见下方注释）；
// ④ 启动心跳线程；
// ⑤ 外层循环：建立 Redis 读连接并确保消费组存在；连接/命令出错时指数退避（0.5s 起，最多 10s）后重连；
// ⑥ 内层循环（每轮领取并派发 1 条消息）：
//    a. 收割已完成任务的重试计数；
//    b. 获取在途名额（满了就在这里等，不多拉消息）；
//    c. XAUTOCLAIM 接管闲置过久的悬挂消息；没有则 XREADGROUP 阻塞读 1 条新消息；
//    d. 已删除的消息直接 ACK；已在途的跳过；
//    e. 计算投递次数，超过 3 次按毒丸处理（写 failed + ACK + 删原片）；
//    f. 登记在途，spawnTask 启动 handleJobCoro，名额与在途登记在协程结束回调中释放；
// ⑦ 停机：等全部在途任务结束 → 停 Reactor → 关线程池 → 冲刷结果与 ACK → 停心跳 → 返回 0。
int VideoWorker::run(std::stop_token stopToken) {
  // 启动时清扫上次崩溃/SIGKILL 遗留在 workDir 的孤儿临时目录，避免大视频残留占满容器 /tmp
  {
    // directory_iterator 遍历目录的直接子项；这里用 error_code 版本，目录不存在或删除失败都不抛异常。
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
  // claimIdleMs：消息闲置多久才被视为「处理它的 Worker 已崩溃」而被 XAUTOCLAIM 接管。
  // 必须大于一个正常任务可能耗费的最长时间（包括排队等转码名额），否则正在处理的任务会被重复领取；下限 3 分钟。
  // transcodeQueueFactor = ceil(workerSlots / transcodeSlots)：最坏情况下一个任务要排队等几轮转码。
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
  // Reactor 模式下创建 IoReactor；创建失败（例如 epoll 不可用）记录警告并降级为 blocking（reactorPtr 为空）。
  std::optional<IoReactor> reactor;
  if (cfg_.ioMode == IoMode::Reactor) {
    try {
      reactor.emplace();
    } catch (const std::exception&) {
      log::warn("io reactor init failed, fallback io_mode=blocking");
    }
  }
  ThreadPool pool{static_cast<std::size_t>(workerSlots), static_cast<std::size_t>(workerSlots) * 16};
  // ReactorStopper：一个只有析构函数的小守卫，保证异常展开时先停 Reactor 再析构 pool（原因见上方第 7 条）。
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
  // 心跳线程：独占一条 Redis 连接，每 10 秒 SET 心跳键（值为当前毫秒时间，TTL 30 秒）；
  // 出错时等 2 秒重建连接。runWorkerHealthcheck 读取这个键判断 Worker 是否存活。
  // jthread 析构或 request_stop 后，interruptibleSleep 会立即醒来，线程退出。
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

  // localAttempts：本进程内每条消息的处理次数（只在主线程访问）；backoff：Redis 出错后的重连等待时间。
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

        // 每轮只取第一条（XAUTOCLAIM 与 XREADGROUP 都只请求 COUNT 1）。attrsOpt 为空表示消息体已被删除，直接 ACK。
        auto& [msgId, attrsOpt] = entries.front();
        if (stopToken.stop_requested()) break;
        if (!attrsOpt.has_value()) {
          dispatcher.enqueueAck(msgId);
          continue;
        }

        if (tracker.isActive(msgId)) {
          continue;  // 该消息已在途，避免误累加 localAttempts 或重复派发（RAII 归还 inFlightPermit）
        }

        // 计算投递次数：本地计数与 PEL 中 Redis 记录的投递次数取较大者。本地计数防止同一进程内反复失败；
        // PEL 计数跨进程重启保留，防止「某个视频每次都把 Worker 弄崩溃」造成无限重启循环（毒丸）。
        if (localAttempts.size() >= kMaxLocalAttemptCache) localAttempts.clear();
        const int pelCount = fromAutoclaim ? queryDeliveryCount(redis, jobs, cfg_.groupName, msgId) : 1;
        const int count = std::max(++localAttempts[msgId], pelCount);

        // 毒丸分支：放弃该消息。mediaId 合法则写 failed 结果并 ACK（让用户看到失败提示），否则只 ACK；并删除 staging 原片。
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

          // spawnTask 在本线程同步运行协程直到第一个挂起点（scheduleOn 投递到线程池）就返回。
          // 完成回调在协程帧销毁后执行：清除在途登记并归还在途名额（permitHolder 用 shared_ptr 包装，
          // 因为 std::function 要求可拷贝，而许可证只可移动）。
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
    // 外层异常处理：ReplyError 是 Redis 返回的命令错误；NOGROUP 表示消费组不存在（如 Redis 被清空），立即回到外层循环重建；
    // 其他 Redis 错误/连接错误/异常都按指数退避重连。停机期间出错则直接跳出。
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

// runWorkerHealthcheck：main.cpp 在 healthcheck 子命令下调用（Docker HEALTHCHECK 使用）。
// 读心跳键 → 解析毫秒时间戳 → 与当前时间差 ≤ 30s 返回 0，否则（含键不存在、解析失败、Redis 不可达）返回 1。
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
