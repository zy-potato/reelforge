# 引力切片 V1.2-6 · C++20 异步视频安全转码 Worker（docs/data/v1.2-6-media-stickers.md）
# 【构建导读】
# 产物：
# - gs_vid_core：静态库，纯逻辑核心（配置、SHA-256/SigV4、MP4 审计、ffmpeg 参数、子进程、IoReactor、线程池），不依赖 Redis/libcurl；
# - gs-video-worker：最终可执行文件（main + S3 客户端 + worker 主循环），额外链接 redis++/hiredis/libcurl；
# - 各单测可执行文件（ctest 运行）与 io_bench 基准（仅 Linux，不进 ctest）。
# 常用开关：CMAKE_BUILD_TYPE（默认 RelWithDebInfo，Dockerfile 的 build 阶段用 Release、asan 阶段用 Debug）；
# GS_SANITIZE=address|thread（ASan+UBSan 或 TSan，二者互斥）；GS_BUILD_TESTS / GS_BUILD_WORKER；
# GS_DEPS_DIR（离线依赖包目录，Dockerfile 预下载后传入）。
# 本机（macOS）典型用法：cmake -S . -B build -DGS_BUILD_WORKER=OFF && cmake --build build && ctest --test-dir build
# （Linux 专属的 epoll/pidfd 测试只在容器内编译运行）。
cmake_minimum_required(VERSION 3.24)
project(gs_video_worker LANGUAGES CXX)

# C++20 标准、禁用 GNU 扩展；导出 compile_commands.json 供 clangd 等工具使用；未指定构建类型时默认 RelWithDebInfo（优化 + 调试符号）。
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE RelWithDebInfo CACHE STRING "" FORCE)
endif()

# Sanitizer 选择：address = AddressSanitizer（越界/释放后使用/泄漏）+ UndefinedBehaviorSanitizer（未定义行为），
# -fno-sanitize-recover=undefined 让 UB 直接报错退出；thread = ThreadSanitizer（数据竞争）。其他值直接配置失败。
set(GS_SANITIZE "" CACHE STRING "Sanitizer to enable: '', 'address' or 'thread'")
option(GS_BUILD_TESTS "Build video worker unit tests (ctest)" ON)
option(GS_BUILD_WORKER "Build gs-video-worker binary (requires hiredis/redis++/libcurl)" ON)

if(GS_SANITIZE STREQUAL "address")
  message(STATUS "gs-video-worker: AddressSanitizer + UndefinedBehaviorSanitizer enabled")
  add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer -fno-sanitize-recover=undefined -g)
  add_link_options(-fsanitize=address,undefined)
elseif(GS_SANITIZE STREQUAL "thread")
  # VW-1：可选 ThreadSanitizer（与 ASan 互斥），用于核对 Reactor/线程池/stop_callback 的跨线程竞态
  message(STATUS "gs-video-worker: ThreadSanitizer enabled")
  add_compile_options(-fsanitize=thread -fno-omit-frame-pointer -g)
  add_link_options(-fsanitize=thread)
elseif(NOT GS_SANITIZE STREQUAL "")
  message(FATAL_ERROR "Unsupported GS_SANITIZE='${GS_SANITIZE}', only 'address' or 'thread' is supported")
endif()

# 第三方依赖：从 deps.lock 逐行读取「名称 文件名 SHA256 URL」，用 FetchContent 声明下载并校验哈希（供应链防篡改）；
# 提供 GS_DEPS_DIR 且其中已有对应压缩包时改用本地文件（离线构建）。hiredis 用 OVERRIDE_FIND_PACKAGE，
# 让 redis++ 内部的 find_package(hiredis) 直接使用这里拉取的源码版本。
include(FetchContent)
set(FETCHCONTENT_QUIET ON)
set(CMAKE_POLICY_VERSION_MINIMUM 3.5)

set(GS_DEPS_DIR "" CACHE PATH "Optional directory with pre-downloaded dependency tarballs")
file(STRINGS "${CMAKE_CURRENT_SOURCE_DIR}/deps.lock" GS_DEP_LINES REGEX "^[a-z_]+ ")
foreach(line IN LISTS GS_DEP_LINES)
  string(REPLACE " " ";" fields "${line}")
  list(GET fields 0 dep_name)
  list(GET fields 1 dep_file)
  list(GET fields 2 dep_sha)
  list(GET fields 3 dep_url)
  if(GS_DEPS_DIR AND EXISTS "${GS_DEPS_DIR}/${dep_file}")
    set(dep_url "${GS_DEPS_DIR}/${dep_file}")
  endif()
  set(dep_extra "")
  if(dep_name STREQUAL "hiredis")
    set(dep_extra OVERRIDE_FIND_PACKAGE)
  endif()
  FetchContent_Declare(${dep_name}
    URL "${dep_url}"
    URL_HASH SHA256=${dep_sha}
    DOWNLOAD_EXTRACT_TIMESTAMP TRUE
    ${dep_extra})
endforeach()

# nlohmann_json：只需头文件库，关闭其自带测试与安装。
set(JSON_BuildTests OFF CACHE INTERNAL "")
set(JSON_Install OFF CACHE INTERNAL "")
FetchContent_MakeAvailable(nlohmann_json)

find_package(Threads REQUIRED)

# ---------- 纯逻辑核心（零 Redis / libcurl 依赖，macOS 与容器内 ctest 均可直接链接） ----------
# gs_vid_core：开启较严格的告警（-Wshadow 变量遮蔽、-Wconversion 隐式窄化转换）。
add_library(gs_vid_core STATIC
  src/config.cpp
  src/sha256.cpp
  src/sigv4.cpp
  src/mp4_privacy.cpp
  src/ffmpeg_cmd.cpp
  src/process.cpp
  src/io_reactor.cpp
  src/thread_pool.cpp)
target_include_directories(gs_vid_core PUBLIC src)
target_link_libraries(gs_vid_core PUBLIC nlohmann_json::nlohmann_json Threads::Threads)
target_compile_options(gs_vid_core PRIVATE -Wall -Wextra -Wpedantic -Wshadow -Wconversion -Wno-sign-conversion)

# Worker 可执行文件：静态构建 hiredis 与 redis++（关闭 TLS、测试与示例）；
# 把 hiredis 头文件拷到 <build>/gs_hiredis_include/hiredis/ 下，满足 redis++ 以 <hiredis/hiredis.h> 方式包含；
# libcurl 使用系统包（Dockerfile 中安装 libcurl4-openssl-dev）。
if(GS_BUILD_WORKER)
  set(BUILD_SHARED_LIBS OFF CACHE BOOL "" FORCE)
  set(DISABLE_TESTS ON CACHE BOOL "" FORCE)
  set(ENABLE_SSL OFF CACHE BOOL "" FORCE)
  set(ENABLE_EXAMPLES OFF CACHE BOOL "" FORCE)
  FetchContent_MakeAvailable(hiredis)

  file(GLOB GS_HIREDIS_HEADERS "${hiredis_SOURCE_DIR}/*.h")
  file(COPY ${GS_HIREDIS_HEADERS} DESTINATION "${CMAKE_BINARY_DIR}/gs_hiredis_include/hiredis")
  set(hiredis_INCLUDE_DIRS "${CMAKE_BINARY_DIR}/gs_hiredis_include")

  set(REDIS_PLUS_PLUS_CXX_STANDARD 20 CACHE STRING "" FORCE)
  set(REDIS_PLUS_PLUS_BUILD_TEST OFF CACHE BOOL "" FORCE)
  set(REDIS_PLUS_PLUS_BUILD_SHARED OFF CACHE BOOL "" FORCE)
  set(REDIS_PLUS_PLUS_BUILD_STATIC ON CACHE BOOL "" FORCE)
  set(REDIS_PLUS_PLUS_USE_TLS OFF CACHE BOOL "" FORCE)
  FetchContent_MakeAvailable(redis_plus_plus)

  find_package(CURL REQUIRED)

  add_executable(gs-video-worker
    src/main.cpp
    src/s3_client.cpp
    src/worker.cpp)
  target_link_libraries(gs-video-worker PRIVATE gs_vid_core redis++::redis++_static hiredis::hiredis CURL::libcurl Threads::Threads)
  target_compile_options(gs-video-worker PRIVATE -Wall -Wextra -Wshadow)

  install(TARGETS gs-video-worker RUNTIME DESTINATION bin)
endif()

# 单测：每个 tests/<name>.cpp 编译成独立可执行文件并注册为 ctest 用例（测试使用简单的 main + 断言，不依赖测试框架）。
if(GS_BUILD_TESTS)
  enable_testing()
  foreach(t config_test sigv4_test mp4_privacy_test ffmpeg_cmd_test process_test thread_pool_test coro_task_test lane_isolation_test)
    add_executable(${t} tests/${t}.cpp)
    target_link_libraries(${t} PRIVATE gs_vid_core)
    target_compile_options(${t} PRIVATE -Wall -Wextra)
    add_test(NAME ${t} COMMAND ${t})
  endforeach()
  # VW-1：epoll / pidfd 只在 Linux 上存在，相关测试与基准仅在 Linux（容器 build/asan 目标）编译运行
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    foreach(t io_reactor_test process_async_test)
      add_executable(${t} tests/${t}.cpp)
      target_link_libraries(${t} PRIVATE gs_vid_core)
      target_compile_options(${t} PRIVATE -Wall -Wextra)
      add_test(NAME ${t} COMMAND ${t})
    endforeach()
    # 基准（不进 ctest）：io_bench <reactor|blocking> <threads> <jobs> [seconds]
    add_executable(io_bench tests/io_bench.cpp)
    target_link_libraries(io_bench PRIVATE gs_vid_core)
  endif()
endif()
