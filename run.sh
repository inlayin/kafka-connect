#!/usr/bin/env bash
# Launch Kafka Forge (release build preferred, debug build fallback).
set -euo pipefail
cd "$(dirname "$0")"

if [[ -x src-tauri/target/release/kafka-connect ]]; then
  BIN=src-tauri/target/release/kafka-connect
elif [[ -x src-tauri/target/debug/kafka-connect ]]; then
  BIN=src-tauri/target/debug/kafka-connect
else
  echo "找不到可执行文件。请先在 src-tauri 目录执行 cargo build --release。" >&2
  exit 1
fi

# WebKitGTK rendering workaround on some Linux desktops / GPU drivers.
export WEBKIT_DISABLE_COMPOSITING_MODE="${WEBKIT_DISABLE_COMPOSITING_MODE:-1}"
export WEBKIT_DISABLE_DMABUF_RENDERER="${WEBKIT_DISABLE_DMABUF_RENDERER:-1}"

exec "./$BIN" "$@"
