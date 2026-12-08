#pragma once

#include <cstdint>
#include <filesystem>
#include <stop_token>
#include <string>
#include <string_view>

#include "config.hpp"

namespace gs::vid {

struct S3TransferResult {
  bool ok = false;
  long httpStatus = 0;
  std::int64_t byteSize = 0;
  std::string errorReason;
};

class S3Client {
 public:
  explicit S3Client(WorkerConfig cfg);

  [[nodiscard]] S3TransferResult downloadToFile(std::string_view key,
                                                  const std::filesystem::path& dest,
                                                  std::int64_t maxBytes,
                                                  std::stop_token stopToken = {}) const;

  [[nodiscard]] S3TransferResult uploadFromFile(std::string_view key,
                                                  const std::filesystem::path& src,
                                                  std::string_view contentType,
                                                  std::stop_token stopToken = {}) const;

  bool deleteObject(std::string_view key) const;

 private:
  WorkerConfig cfg_;
};

}  // namespace gs::vid
