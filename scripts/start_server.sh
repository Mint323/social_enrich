#!/usr/bin/env bash
# start_server.sh — 启动 social_enrich 服务（单 uvicorn worker）。
#
# why workers=1：X follower batch 系统的 _x_batch_runners 是进程内 dict，
#   多 worker 并发会导致 resume 重启 worker pool（双倍并发烧钱）/ cancel
#   打不到正在干活的 worker。X follower 大体量场景下必须单进程。其它接口
#   在单 worker 下也够（IO bound asyncio 事件循环）。
#
# 幂等：若 22222 已在监听则不动；若未监听则启动。退出码 0=已在跑或起成功。
set -e
HERE="$(cd "$(dirname "$0")"/.. && pwd)"
PORT="${SOCIAL_ENRICH_PORT:-22222}"
LOG="$HERE/server.log"
PID_FILE="$HERE/server.pid"

cd "$HERE"

# 已在监听 → 退出
if ss -tln 2>/dev/null | grep -q "[:.]$PORT[[:space:]]"; then
  echo "[start_server] port $PORT already listening, skip"
  exit 0
fi

# 启动（detached）
echo "[start_server] launching uvicorn workers=1 on port $PORT"
setsid nohup /usr/bin/python3 -m uvicorn server:app \
    --host 0.0.0.0 --port "$PORT" --workers 1 \
    >> "$LOG" 2>&1 < /dev/null & disown
MAIN_PID=$!
echo "$MAIN_PID" > "$PID_FILE"

# 等到 22222 上线（最长 30 秒）
for i in $(seq 1 30); do
  if ss -tln 2>/dev/null | grep -q "[:.]$PORT[[:space:]]"; then
    echo "[start_server] up after ${i}s (pid=$MAIN_PID)"
    exit 0
  fi
  sleep 1
done

echo "[start_server] FAILED to come up after 30s; tail of log:" >&2
tail -n 50 "$LOG" >&2 || true
exit 1
