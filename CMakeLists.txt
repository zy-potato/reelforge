# 引力切片 V1.2-6 · C++20 异步视频安全转码 Worker（docs/data/v1.2-6-media-stickers.md）
cmake_minimum_required(VERSION 3.24)
project(gs_video_worker LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE RelWithDebInfo CACHE STRING "" FORCE)
endif()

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

set(JSON_BuildTests OFF CACHE INTERNAL "")
set(JSON_Install OFF CACHE INTERNAL "")
FetchContent_MakeAvailable(nlohmann_json)

find_package(Threads REQUIRED)

# ---------- 纯逻辑核心（零 Redis / libcurl 依赖，macOS 与容器内 ctest 均可直接链接） ----------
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
