// RAII 资源守卫（LEARNING §2）：文件描述符与临时目录生命周期绑定到作用域，异常或提前返回自动释放，防 fd 泄漏与 /tmp 堆积。
#pragma once

#include <unistd.h>

#include <filesystem>
#include <system_error>
#include <utility>

namespace gs::vid {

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

  int release() noexcept { return std::exchange(fd_, -1); }

  void reset(int next = -1) noexcept {
    if (fd_ >= 0) ::close(fd_);
    fd_ = next;
  }

 private:
  int fd_ = -1;
};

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
