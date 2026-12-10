# reelforge

C++20 异步视频安全处理 Worker：基于 Redis Stream 消费组，结合无栈协程、有界线程池、手写 epoll + pidfd Reactor、fork/exec 调用 ffmpeg，并对 MP4 做流式隐私清洗。

本项目原是同城社交产品「引力切片 GravitySlice」的视频处理子系统（原目录 `server/video-worker`），现拆成独立仓库维护，提交历史完整保留。它和业务主服务之间**只通过 Redis Stream 与 S3 兼容存储通信**，可以单独构建、测试和部署。

## 架构

```mermaid
flowchart LR
  API["业务主服务"] -- "XADD jobs" --> R[("Redis Stream")]
  R -- "XREADGROUP / XAUTOCLAIM" --> W
  subgraph W["reelforge"]
    M["主循环<br/>拉任务 / 毒丸判定"]
    C["协程流水线<br/>下载 → 探测 → 转码/重封装 → 隐私清洗 → 并发上传"]
    TP["有界线程池<br/>快/慢通道信号量隔离"]
    IO["IoReactor<br/>epoll + eventfd + pidfd"]
    M --> C --> TP
    C -- "co_await 子进程退出" --> IO
  end
  W -- "fork/execvp" --> FF["ffprobe / ffmpeg"]
  W -- "SigV4 GET/PUT" --> S3[("S3 / OSS / MinIO")]
  W -- "XADD results + XACK" --> R
```

- **可靠投递**：Redis Stream 消费组提供至少一次投递，`XAUTOCLAIM` 接管崩溃实例遗留的任务；同一消息最多处理 3 次，超过后按毒丸判为失败。
- **C++20 协程**：手写 `Task<T>`，支持对称转移、`whenAll` 和 `spawnTask`，把多阶段流水线写成同步风格，异常与取消统一处理。
- **有界线程池 + 双信号量**：快通道（重封装）和慢通道（完整转码）分开限流，长转码不会阻塞短任务。
- **手写 Reactor**：epoll（LT + ONESHOT）、eventfd 唤醒与 pidfd 子进程退出通知。等待子进程时协程真正挂起、释放线程；四路唤醒（退出 / 超时 / 停止 / 错误）用 CAS 保证只恢复一次。
- **安全调用 ffmpeg**：使用 `fork` + `execvp` 参数数组，不经过 shell，杜绝命令注入；子进程独立成进程组，超时后整组清理，不留僵尸进程；信号通过 self-pipe 转入主循环处理。
- **隐私清洗**：流式解析 ISO-BMFF 盒子，在 O(1) 内存下剥离 `udta`/`©xyz` 等 GPS 与设备元数据。
- **S3 客户端**：自实现 AWS SigV4 签名，兼容 AWS S3、阿里云 OSS 和 MinIO（virtual-host 与 path-style 两种寻址）。

## 目录

| 路径 | 内容 |
| --- | --- |
| `src/worker.*` | 主循环、任务处理协程 `handleJobCoro`、结果回写 |
| `src/coro_task.hpp` | `Task<T>` / `whenAll` / `spawnTask` / `syncWait` |
| `src/thread_pool.*` | 有界线程池 |
| `src/semaphore_guard.hpp` | 快慢通道信号量 RAII 守卫 |
| `src/io_reactor.*` | epoll + eventfd + pidfd Reactor 与 awaiter |
| `src/process.*` | fork/execvp、进程组、超时清理、同步与异步两种等待方式 |
| `src/ffmpeg_cmd.*` | ffprobe 结果解析与 ffmpeg 参数构造 |
| `src/mp4_privacy.*` | 流式 ISO-BMFF 隐私清洗 |
| `src/s3_client.*` / `src/sigv4.*` / `src/sha256.*` | S3 传输与 SigV4 签名 |
| `src/raii.hpp` | fd / 临时目录等 RAII 封装 |
| `tests/` | 单测（含 1 万次竞态测试）与 `io_bench` 基准 |

## 构建与测试

依赖（redis-plus-plus / hiredis / nlohmann-json）由 CMake FetchContent 按 `deps.lock` 中的 SHA-256 锁定版本拉取；运行时需要系统里有 `ffmpeg`/`ffprobe` 和 libcurl。

```bash
# macOS 本机：只构建纯逻辑核心与跨平台单测（epoll/pidfd 相关测试只在 Linux 下编译）
cmake -S . -B build -DGS_BUILD_WORKER=OFF && cmake --build build && ctest --test-dir build

# Linux 全量
cmake -S . -B build -G Ninja && cmake --build build && ctest --test-dir build --output-on-failure

# Sanitizer：address = ASan + UBSan（含 LSan）；thread = TSan，两者互斥
cmake -S . -B build-tsan -G Ninja -DCMAKE_BUILD_TYPE=Debug -DGS_SANITIZE=thread && cmake --build build-tsan && ctest --test-dir build-tsan

# Docker 多阶段构建：编译 → ctest → 非 root 运行镜像
docker build -t reelforge .
```

## 运行配置

| 环境变量 | 说明 |
| --- | --- |
| `GS_VID_REDIS_URL` / `GS_VID_STREAM_PREFIX` / `GS_VID_GROUP` / `GS_VID_CONSUMER` | Redis Stream 连接与消费组 |
| `GS_VID_S3_ENDPOINT` / `GS_VID_S3_REGION` / `GS_VID_S3_BUCKET` / `GS_VID_S3_FORCE_PATH_STYLE` | 对象存储 |
| `GS_VID_S3_ACCESS_KEY` / `GS_VID_S3_SECRET_KEY` | 对象存储凭证（只从环境变量读取，不写入日志） |
| `GS_VID_WORKERS` / `GS_VID_MAX_TRANSCODE` / `GS_VID_FFMPEG_THREADS` | 线程池大小、慢通道并发、ffmpeg 线程数 |
| `GS_VID_IO_MODE` | 子进程等待方式：`reactor`（Linux 默认，异步挂起）/ `blocking`（同步等待；非 Linux 强制使用） |
| `GS_VID_TIMEOUT_SEC` / `GS_VID_MAX_BYTES` / `GS_VID_MAX_DURATION_MS` | 超时与输入上限 |
| `GS_VID_WORK_DIR` | 临时工作目录 |

默认值见 `src/config.cpp`。

## 实测数据

测试环境：本机 Docker Desktop（macOS，linux/arm64 容器）。

| 指标 | 结果 |
| --- | --- |
| 单线程池并发 8 个子进程（`io_bench`，用 `sleep` 子进程模拟） | 同步等待 2.62 s → Reactor 异步等待 0.30 s |
| `ppoll` 系统调用次数（`strace -c`） | 80 → 0 |
| Sanitizer | ASan / UBSan / LSan / TSan 全部通过 |
| 竞态单测 | 1 万次循环无失败 |

## 已知不足与后续计划

- S3 传输（libcurl easy 接口）和信号量等待（50 ms 轮询）仍会占用池线程。下一步接入 `curl_multi`，并实现 `co_await sem.acquire()`。
- `handleJobCoro` 偏长，计划按阶段拆成小函数。
- 补充同一段 1080p 视频「快速重封装 vs 完整转码」的耗时与峰值 RSS 数据。

姊妹项目：[orbit-gateway](https://github.com/zy-potato/orbit-gateway)（C++20 WebSocket 推送网关）。

## License

[MIT](LICENSE)
