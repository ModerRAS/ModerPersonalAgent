#!/bin/sh
# 安装或升级 Personal Agent 的可选 systemd 备用方案。生产环境优先使用仓库根目录的 Docker Compose。
# 升级替换二进制并在 systemd 可用时重启；不覆盖已有配置、数据库和产物。
# 首次安装会启用并启动（若已在运行则重启）服务。
# 测试时可设置 PREFIX 和 BINARY，避免写入系统目录；PREFIX 非空或 SKIP_SYSTEMCTL=1 时不调用 systemctl。
set -eu

MODE=install
PREFIX=${PREFIX:-}

while [ $# -gt 0 ]; do
  case "$1" in
    --upgrade)
      MODE=upgrade
      ;;
    --prefix)
      if [ $# -lt 2 ]; then
        echo "需要 --prefix 后面的目录" >&2
        exit 2
      fi
      PREFIX=$2
      shift
      ;;
    *)
      echo "未知参数：$1" >&2
      exit 2
      ;;
  esac
  shift
done

BIN_DIR=$PREFIX/opt/personal-agent
CFG_DIR=$PREFIX/etc/personal-agent
DATA_DIR=$PREFIX/var/lib/personal-agent
UNIT_DIR=$PREFIX/etc/systemd/system
SCRIPT_DIR=$(CDPATH= cd -- "$(dirname "$0")" && pwd)

if [ -n "${BINARY:-}" ]; then
  SRC_BIN=$BINARY
elif [ -x "$SCRIPT_DIR/../target/release/personal-agent" ]; then
  SRC_BIN=$SCRIPT_DIR/../target/release/personal-agent
else
  echo "找不到 personal-agent。请设置 BINARY，或先 cargo build --release -p personal-agent" >&2
  exit 1
fi

if [ ! -f "$SRC_BIN" ]; then
  echo "二进制不存在：$SRC_BIN" >&2
  exit 1
fi

mkdir -p "$BIN_DIR" "$CFG_DIR" "$DATA_DIR/artifacts" "$UNIT_DIR"

if [ "$MODE" = upgrade ]; then
  if [ -f "$DATA_DIR/agent.db" ]; then
    : "保留现有数据库"
  fi
  if [ -f "$CFG_DIR/config.toml" ]; then
    : "保留现有配置"
  else
    install -m 0640 "$SCRIPT_DIR/config.example.toml" "$CFG_DIR/config.toml"
  fi
else
  if [ ! -f "$CFG_DIR/config.toml" ]; then
    install -m 0640 "$SCRIPT_DIR/config.example.toml" "$CFG_DIR/config.toml"
  fi
fi

install -m 0755 "$SRC_BIN" "$BIN_DIR/personal-agent"
if [ ! -f "$UNIT_DIR/personal-agent.service" ]; then
  install -m 0644 "$SCRIPT_DIR/personal-agent.service" "$UNIT_DIR/personal-agent.service"
fi

# Docker 是首选部署方式；systemd 只是可选备用。
if [ -n "$PREFIX" ]; then
  echo "已设置 PREFIX，跳过 systemd。生产环境请优先使用 Docker Compose。"
elif [ "${SKIP_SYSTEMCTL:-0}" = 1 ]; then
  echo "SKIP_SYSTEMCTL=1，跳过 systemd。"
elif ! command -v systemctl >/dev/null 2>&1; then
  echo "未找到 systemctl，跳过 systemd 启动。需要常驻运行请使用 Docker Compose（推荐）或手工配置 systemd。" >&2
elif [ ! -d /run/systemd/system ]; then
  echo "未检测到运行中的 systemd，跳过 systemd 启动。需要常驻运行请使用 Docker Compose（推荐）。" >&2
else
  if ! systemctl daemon-reload; then
    echo "systemctl daemon-reload 失败。请检查 systemd 后重试；也可使用 Docker Compose（推荐），或设置 SKIP_SYSTEMCTL=1 跳过启动。" >&2
    exit 1
  fi
  if [ "$MODE" = install ]; then
    if ! systemctl enable personal-agent; then
      echo "systemctl enable personal-agent 失败。请检查 systemctl 状态；也可使用 Docker Compose（推荐）。" >&2
      exit 1
    fi
    if systemctl is-active --quiet personal-agent; then
      ACTION=restart
    else
      ACTION=start
    fi
  else
    ACTION=restart
  fi
  if ! systemctl "$ACTION" personal-agent; then
    echo "systemctl $ACTION personal-agent 失败。请运行 journalctl -u personal-agent 查看原因；也可使用 Docker Compose（推荐）。" >&2
    exit 1
  fi
  echo "systemd：已执行 systemctl $ACTION personal-agent"
fi

echo "personal-agent $MODE 完成"
