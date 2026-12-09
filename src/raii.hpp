// RAII 资源守卫（LEARNING §2）：文件描述符与临时目录生命周期绑定到作用域，异常或提前返回自动释放，防 fd 泄漏与 /tmp 堆积。
//
// 【文件导读】
// 两个 RAII 小工具，被 process.cpp（管道、pidfd）、mp4_privacy.cpp（文件 fd）、io_reactor（epoll/eventfd）、worker.cpp（任务临时目录）使用。
// RAII：资源在构造时获取、析构时释放，无论函数正常返回、提前 return 还是抛异常都不会泄漏。
// 主要类型：UniqueFd（独占一个文件描述符）、TempDir（独占一个临时目录，析构时整棵删除）。
#pragma once

#include <unistd.h>

#include <filesystem>
#include <system_error>
#include <utility>

namespace gs::vid {

// UniqueFd：独占一个 POSIX 文件描述符（类似 unique_ptr，但管理 int fd）。-1 表示空。
// 所有权：禁拷贝、可移动；析构时 close。线程安全：不支持并发修改同一个 UniqueFd。
class UniqueFd {
 public:
  UniqueFd() noexcept = default;
  explicit UniqueFd(int fd) noexcept : fd_{fd} {}
  ~UniqueFd() { reset(); }

  UniqueFd(const UniqueFd&) = delete;
  UniqueFd& operator=(const UniqueFd&) = delete;

  UniqueFd(UniqueFd&& other) noexcept : fd_{std::exchange(other.fd_, -1)} {}
  UniqueFd& operator=(UniqueFd&& other) noexcept {
    if (this != &other) {
      reset();
      fd_ = std::exchange(other.fd_, -1);
    }
    return *this;
  }

  [[nodiscard]] int get() const noexcept { return fd_; }
  [[nodiscard]] explicit operator bool() const noexcept { return fd_ >= 0; }

  // release：放弃所有权并返回 fd（之后由调用方负责 close）。
  int release() noexcept { return std::exchange(fd_, -1); }

  // reset：关闭当前 fd（若有），改为持有 next。close 的返回值被忽略（析构路径无法做有意义的处理）。
  void reset(int next = -1) noexcept {
    if (fd_ >= 0) ::close(fd_);
    fd_ = next;
  }

 private:
  int fd_ = -1;
};

// TempDir：构造时创建目录（create_directories，失败只记在 error_code 里不抛），析构时 remove_all 递归删除。
// worker 为每个任务创建一个 TempDir，任务结束（含异常/取消）时下载的原片与中间产物自动清理，防止 /tmp 堆积。
// std::error_code 重载：文件系统操作失败时不抛异常而是写入 ec，适合析构函数这种不能抛异常的场合。
class TempDir {
 public:
  explicit TempDir(std::filesystem::path dir) : path_{std::move(dir)} {
    std::error_code ec;
    std::filesystem::create_directories(path_, ec);
  }
  ~TempDir() {
    if (!path_.empty()) {
      std::error_code ec;
      std::filesystem::remove_all(path_, ec);
    }
  }

  TempDir(const TempDir&) = delete;
  TempDir& operator=(const TempDir&) = delete;
  // 移动：转移路径所有权，源对象路径置空（之后析构不删除）。移动赋值会先删除自己原来的目录。
  TempDir(TempDir&& other) noexcept : path_{std::exchange(other.path_, {})} {}
  TempDir& operator=(TempDir&& other) noexcept {
    if (this != &other) {
      if (!path_.empty()) {
        std::error_code ec;
        std::filesystem::remove_all(path_, ec);
      }
      path_ = std::exchange(other.path_, {});
    }
    return *this;
  }

  [[nodiscard]] const std::filesystem::path& path() const noexcept { return path_; }

 private:
  std::filesystem::path path_;
};

}  // namespace gs::vid
