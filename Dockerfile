# syntax=docker/dockerfile:1
# 引力切片 V1.2-6 · C++20 异步视频安全转码 Worker 多阶段构建
#   build   ：编译 Release 二进制并跑 ctest（单测不过则镜像构建失败）
#   asan    ：ASan + UBSan + LeakSanitizer 调试镜像（含 ffmpeg，本机实测零泄漏）
#   runtime ：debian:bookworm-slim + ffmpeg + libcurl4 + 非 root 用户（默认目标；2C2G 服务器只拉不编译）

# 【构建阶段导读】
# build-base：编译环境（g++、cmake、ninja、libcurl 开发包）+ 按 deps.lock 预下载并校验第三方源码包 + 拷入源码。
#   基础镜像用 @sha256 摘要固定，保证可复现；APT_MIRROR 可替换为国内镜像源；apt 命令最多重试 8 次应对网络抖动。
#   RUN --mount=type=cache 让 apt 下载缓存在多次构建间复用（BuildKit 特性）。
FROM debian:bookworm@sha256:1d04200c2ece1d4d75a2a6f8e11ebce7d86a2ae28b34bb2c9cbb3ee9f4953e75 AS build-base
ARG APT_MIRROR=
RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,target=/var/lib/apt,sharing=locked \
    set -eux; \
    rm -f /etc/apt/apt.conf.d/docker-clean; \
    if [ -n "${APT_MIRROR}" ]; then sed -i "s#http://deb.debian.org#${APT_MIRROR}#g" /etc/apt/sources.list.d/debian.sources; fi; \
    for i in 1 2 3 4 5 6 7 8; do \
      if apt-get -o Acquire::Retries=5 -o Acquire::http::Timeout=30 update \
         && apt-get -o Acquire::Retries=5 -o Acquire::http::Timeout=30 install -y --no-install-recommends \
              g++ cmake ninja-build ca-certificates curl libcurl4-openssl-dev; then break; fi; \
      [ "$i" = 8 ] && exit 1; sleep 3; \
    done
# 先单独拷 deps.lock 并下载依赖，再拷源码：源码变化时依赖下载这一层仍可命中 Docker 层缓存。
WORKDIR /src
COPY deps.lock ./
RUN set -eu; mkdir -p /opt/gs-deps; \
    grep -E '^[a-z_]+ ' deps.lock | while read -r name file sha url; do \
      curl -fsSL --retry 10 --retry-all-errors --retry-delay 2 --connect-timeout 20 -o "/opt/gs-deps/${file}" "${url}"; \
      echo "${sha}  /opt/gs-deps/${file}" | sha256sum -c -; \
    done
COPY CMakeLists.txt ./
COPY src ./src
COPY tests ./tests

# build：Release 编译 + 运行全部 ctest（任一单测失败则镜像构建失败）+ strip 去掉符号缩小体积。
FROM build-base AS build
RUN cmake -S . -B /build -G Ninja -DCMAKE_BUILD_TYPE=Release -DGS_DEPS_DIR=/opt/gs-deps \
 && cmake --build /build \
 && ctest --test-dir /build --output-on-failure \
 && strip /build/gs-video-worker

# asan：调试镜像。额外安装 ffmpeg，以 Debug + ASan/UBSan 编译并跑 ctest；作为容器运行时 ASAN_OPTIONS 开启泄漏检测，
# 任何内存错误或 UB 都会让进程立即退出并打印栈。用法示例：docker build --target asan ...
FROM build-base AS asan
ARG APT_MIRROR=
RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,target=/var/lib/apt,sharing=locked \
    set -eux; \
    for i in 1 2 3 4 5 6 7 8; do \
      if apt-get -o Acquire::Retries=5 -o Acquire::http::Timeout=30 update \
         && apt-get -o Acquire::Retries=5 -o Acquire::http::Timeout=30 install -y --no-install-recommends ffmpeg; then break; fi; \
      [ "$i" = 8 ] && exit 1; sleep 3; \
    done
RUN cmake -S . -B /build-asan -G Ninja -DCMAKE_BUILD_TYPE=Debug -DGS_SANITIZE=address -DGS_DEPS_DIR=/opt/gs-deps \
 && cmake --build /build-asan \
 && ctest --test-dir /build-asan --output-on-failure
RUN useradd --system --uid 10002 --no-create-home --shell /usr/sbin/nologin gsvid
ENV ASAN_OPTIONS=detect_leaks=1:halt_on_error=1:strict_string_checks=1 \
    UBSAN_OPTIONS=print_stacktrace=1:halt_on_error=1
USER 10002:10002
ENTRYPOINT ["/build-asan/gs-video-worker"]

# runtime（默认目标，即最后一个阶段）：精简运行镜像，只含 ffmpeg、CA 证书、libcurl 运行库与 build 阶段产出的二进制；
# 以 uid 10002 的非 root 用户运行；HEALTHCHECK 每 10 秒执行 --healthcheck 子命令检查心跳（见 worker.cpp runWorkerHealthcheck）。
FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e AS runtime
ARG APT_MIRROR=
RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,target=/var/lib/apt,sharing=locked \
    set -eux; \
    rm -f /etc/apt/apt.conf.d/docker-clean; \
    if [ -n "${APT_MIRROR}" ]; then sed -i "s#http://deb.debian.org#${APT_MIRROR}#g" /etc/apt/sources.list.d/debian.sources; fi; \
    for i in 1 2 3 4 5 6 7 8; do \
      if apt-get -o Acquire::Retries=5 -o Acquire::http::Timeout=30 update \
         && apt-get -o Acquire::Retries=5 -o Acquire::http::Timeout=30 install -y --no-install-recommends \
              ffmpeg ca-certificates libcurl4; then break; fi; \
      [ "$i" = 8 ] && exit 1; sleep 3; \
    done
RUN useradd --system --uid 10002 --no-create-home --shell /usr/sbin/nologin gsvid
COPY --from=build /build/gs-video-worker /usr/local/bin/gs-video-worker
USER 10002:10002
HEALTHCHECK --interval=10s --timeout=3s --retries=10 CMD ["/usr/local/bin/gs-video-worker", "--healthcheck"]
ENTRYPOINT ["/usr/local/bin/gs-video-worker"]
