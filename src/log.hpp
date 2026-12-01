// 极简结构化日志：单行写 stderr（容器日志由 Docker 收集）。
// 零敏感日志红线：不打印坐标、签名密钥、Cookie 或用户隐私字段。
#pragma once

#include <chrono>
#include <cstdio>
#include <ctime>
#include <mutex>
#include <string_view>

namespace gs::vid::log {

inline std::mutex& sinkMutex() {
  static std::mutex m;
  return m;
}

inline void write(std::string_view level, std::string_view msg) {
  const auto now = std::chrono::system_clock::now();
  const auto secs = std::chrono::system_clock::to_time_t(now);
  std::tm tm{};
  gmtime_r(&secs, &tm);
  char ts[32];
  std::strftime(ts, sizeof ts, "%Y-%m-%dT%H:%M:%SZ", &tm);
  std::lock_guard lock{sinkMutex()};
  std::fprintf(stderr, "%s %.*s gs-video-worker %.*s\n", ts, static_cast<int>(level.size()), level.data(),
               static_cast<int>(msg.size()), msg.data());
}

inline void info(std::string_view msg) { write("INFO", msg); }
inline void warn(std::string_view msg) { write("WARN", msg); }
inline void error(std::string_view msg) { write("ERROR", msg); }

}  // namespace gs::vid::log
