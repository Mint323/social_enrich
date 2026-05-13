#!/usr/bin/env bash
# stop_server.sh — 干净停掉 22222 端口上的 social_enrich。
set -e
PORT="${SOCIAL_ENRICH_PORT:-22222}"

# fuser 一次性把所有占用 :PORT/tcp 的进程列出来（master + 多 worker 全覆盖）
FUSER_OUT=$(fuser "$PORT/tcp" 2>/dev/null || true)
if [ -z "$FUSER_OUT" ]; then
  echo "[stop_server] nothing on :$PORT"
  exit 0
fi

echo "[stop_server] sending SIGTERM to:$FUSER_OUT"
fuser -k -TERM "$PORT/tcp" 2>/dev/null || true
for i in $(seq 1 10); do
  ss -tln 2>/dev/null | grep -q "[:.]$PORT[[:space:]]" || { echo "[stop_server] gone after ${i}s"; exit 0; }
  sleep 1
done

echo "[stop_server] SIGTERM didn't release, sending SIGKILL"
fuser -k -KILL "$PORT/tcp" 2>/dev/null || true
sleep 2
ss -tln 2>/dev/null | grep -q "[:.]$PORT[[:space:]]" && {
  echo "[stop_server] STILL UP after SIGKILL — abort" >&2
  exit 1
} || echo "[stop_server] done"
