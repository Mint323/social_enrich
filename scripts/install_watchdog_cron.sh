#!/usr/bin/env bash
# install_watchdog_cron.sh — 把 watchdog.sh 注册到 user crontab（每分钟一次）。
#
# 幂等：重复执行不会重复添加。
set -e
HERE="$(cd "$(dirname "$0")"/.. && pwd)"
LINE="* * * * * $HERE/scripts/watchdog.sh >> $HERE/watchdog.log 2>&1"

# 取已有 crontab，去掉同 path 的旧行，再 append 新行
( crontab -l 2>/dev/null | grep -vF "$HERE/scripts/watchdog.sh" ; echo "$LINE" ) | crontab -

echo "[install_watchdog_cron] installed:"
crontab -l | grep -F "$HERE/scripts/watchdog.sh"
