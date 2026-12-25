# syntax=docker/dockerfile:1
# 推荐用 buildx / Docker Compose v2 构建。目标：
#   docker build --target brain  -t personal-agent:local .
#   docker build --target worker -t personal-agent-worker:local .
# 不指定 --target 时默认构建 brain（最后一个阶段）。

ARG RUST_IMAGE=rust:1-bookworm
ARG RUNTIME_IMAGE=debian:bookworm-slim

# ---------- 编译：一个 builder 同时产出 brain 与 worker 两个二进制 ----------
FROM ${RUST_IMAGE} AS builder
ENV CARGO_TERM_COLOR=always \
    CARGO_INCREMENTAL=0

RUN apt-get update \
    && apt-get install -y --no-install-recommends protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src
# 工作区清单先复制，依赖层可被缓存；proto 由 tonic-build 在构建时编译。
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates ./crates
# 管理界面的 web/dist 已随仓库跟踪，API crate 通过 include_dir! 编进二进制，无需 Node。
COPY web/dist ./web/dist

RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p personal-agent \
        --bin personal-agent --bin personal-agent-worker \
    && install -d /out \
    && cp target/release/personal-agent target/release/personal-agent-worker /out/

# ---------- 运行时公共层：CA 证书、tini、非 root 用户、两个二进制 ----------
FROM ${RUNTIME_IMAGE} AS runtime-base
ARG PA_UID=10001
ARG PA_GID=10001
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl tini \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid "${PA_GID}" personal-agent \
    && useradd --uid "${PA_UID}" --gid "${PA_GID}" --home-dir /data \
        --no-create-home --shell /usr/sbin/nologin personal-agent \
    && install -d -o personal-agent -g personal-agent -m 0750 \
        /data /data/artifacts /credentials /workspace

COPY --from=builder /out/personal-agent /usr/local/bin/personal-agent
COPY --from=builder /out/personal-agent-worker /usr/local/bin/personal-agent-worker
COPY deploy/docker/worker-entrypoint.sh /usr/local/bin/worker-entrypoint.sh
RUN chmod 0755 /usr/local/bin/personal-agent \
        /usr/local/bin/personal-agent-worker \
        /usr/local/bin/worker-entrypoint.sh

ENV PA_CONFIG=/etc/personal-agent/config.toml
USER 10001:10001

# ---------- worker：共享镜像加 Chromium，供 local_browser 工具使用 ----------
FROM runtime-base AS worker
# 继承的 USER 是非 root；安装 Chromium 需要临时切回 root。
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends chromium fonts-liberation \
    && rm -rf /var/lib/apt/lists/*

ENV HOME=/workspace \
    PA_WORKER_ROOT=/workspace \
    PA_WORKER_CREDENTIAL_FILE=/credentials/worker-credential.json \
    PA_WORKER_BROWSER_BIN=/usr/bin/chromium
VOLUME ["/credentials", "/workspace"]
USER 10001:10001
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/worker-entrypoint.sh"]
CMD []

# ---------- brain：默认目标；镜像内配置是 docker run 的默认值，compose 会挂载配置目录 ----------
FROM runtime-base AS brain
# 继承的 USER 是非 root；COPY 与 chmod 以 root 执行，运行前切回非 root。
USER root
COPY deploy/docker/config/config.toml /etc/personal-agent/config.toml
RUN chmod 0644 /etc/personal-agent/config.toml

ENV HOME=/data
EXPOSE 8080
VOLUME ["/data"]
HEALTHCHECK --interval=15s --timeout=3s --start-period=20s --retries=5 \
    CMD ["curl", "-fsS", "http://127.0.0.1:8080/api/v1/health"]
USER 10001:10001
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/personal-agent"]
CMD []
