#!/usr/bin/env bash
# watchdog.sh — 进程级守护：检测 social_enrich 是否在 22222 监听，否则拉起。
#
# 用法：放到 cron 里（每分钟）：
#   * * * * * /home/wx/social_enrich/scripts/watchdog.sh >> /home/wx/social_enrich/watchdog.log 2>&1
#
# why：5 天无人值守期间，OOM kill / panic / 机器重启 都可能让 uvicorn 进程
#   死掉。本脚本是兜底。配合 server 内部的 lifespan auto-resume，重启后所有
#   ``status=running`` 的 X follower batch job 都会自动复活 worker pool。
set -e
HERE="$(cd "$(dirname "$0")"/.. && pwd)"
PORT="${SOCIAL_ENRICH_PORT:-22222}"
TS=$(date '+%Y-%m-%d %H:%M:%S')

VERBOSE="${WATCHDOG_VERBOSE:-1}"        # 1=每次都记 OK 心跳，0=只在异常时记
DEBOUNCE_SLEEP="${WATCHDOG_DEBOUNCE_SLEEP:-5}"   # 第一次失败后再隔多少秒复检

# 用 /health 端点判活，比 ss 看端口更可靠（端口绑定 ≠ 服务真活着）。
# health 200 → OK；404/503/网络错 → 视为 DOWN。
probe() {
  curl -sf -m 5 "http://127.0.0.1:$PORT/health" -o /dev/null
}

if probe; then
  [ "$VERBOSE" = "1" ] && echo "[$TS] OK health=ok"
  exit 0
fi

# 第一次失败：去抖，再等 5s 复检一次（避免 namespace/网络抖动误判）
echo "[$TS] WARN health probe failed, re-check in ${DEBOUNCE_SLEEP}s ..."
sleep "$DEBOUNCE_SLEEP"
TS2=$(date '+%Y-%m-%d %H:%M:%S')
if probe; then
  echo "[$TS2] RECOVERED on second probe (was transient); not restarting"
  exit 0
fi

echo "[$TS2] CONFIRMED DOWN (2 probes), restarting service..."
set +e
bash "$HERE/scripts/start_server.sh"
RC=$?
TS3=$(date '+%Y-%m-%d %H:%M:%S')
echo "[$TS3] start_server rc=$RC"

# 重启后再 probe 一次确认是否真的回来了
sleep 3
if probe; then
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] post-restart health=ok"
else
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] post-restart health=STILL DOWN (will retry next loop)"
fi
exit $RC
