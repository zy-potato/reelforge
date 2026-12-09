// 极简结构化日志：单行写 stderr（容器日志由 Docker 收集）。
// 零敏感日志红线：不打印坐标、签名密钥、Cookie 或用户隐私字段。
//
// 【文件导读】全项目共用的日志函数：log::info / warn / error(msg)。
// 输出格式：「UTC 时间 级别 gs-video-worker 消息」单行写到 stderr。
// 线程安全：用一把全局互斥锁保证多线程同时写日志时行与行不交错。
#pragma once

#include <chrono>
#include <cstdio>
#include <ctime>
#include <mutex>
#include <string_view>

namespace gs::vid::log {

// sinkMutex：函数内 static 局部变量，C++11 起保证首次初始化是线程安全的，且避免了全局对象的初始化顺序问题。
inline std::mutex& sinkMutex() {
  static std::mutex m;
  return m;
}

// write：① 取当前 UTC 时间并格式化为 ISO-8601（gmtime_r 是线程安全版本）；② 持锁一次性 fprintf 一整行。
// %.*s 配合长度参数打印 string_view（string_view 不保证以 '\0' 结尾，不能直接用 %s）。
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
