#!/bin/sh
# 安装或升级 Personal Agent。升级只替换二进制，不覆盖配置、数据库和产物。
# 测试时可设置 PREFIX 和 BINARY，避免写入系统目录。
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

if [ -z "$PREFIX" ] && [ "${SKIP_SYSTEMCTL:-0}" != 1 ] && command -v systemctl >/dev/null 2>&1; then
  systemctl daemon-reload
  if [ "$MODE" = install ]; then
    systemctl enable personal-agent
  fi
fi

echo "personal-agent $MODE 完成"
