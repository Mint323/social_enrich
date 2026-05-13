#!/usr/bin/env bash
# tmux_holiday_run.sh — 一键起 tmux session，五一 5 天无人值守跑 538 case。
#
# tmux session 结构：
#   socialenrich      ← tmux 会话名
#     ├── window 0: server      ← uvicorn server 实时日志
#     ├── window 1: client      ← run_x_followers_batch.py 客户端 + 监控
#     ├── window 2: monitor     ← 进度 / 磁盘 / 落盘文件计数
#     └── window 3: watchdog    ← while sleep 60 跑 watchdog.sh，server 崩了 60s 内自愈
#
# 关 tmux 不会停服务（uvicorn 已 detached），只是断开界面。watchdog 在 tmux
# 内常驻，所以 tmux 必须存活。要彻底关 UI 但保进程：Ctrl+b d（detach）。
# 要重连：tmux attach -t socialenrich
# 要切窗口：Ctrl+b 然后按 0/1/2
# 要彻底退出 tmux 但保留进程：Ctrl+b 然后 d
set -e
HERE="$(cd "$(dirname "$0")"/.. && pwd)"
SESSION="${SOCIAL_ENRICH_TMUX_SESSION:-socialenrich}"

CSV="${CSV:-/home/wx/data/seeds_50M_v4_minN3_top1_per_cell.csv}"
MAX_COUNT="${MAX_COUNT:-100000}"
CONCURRENCY="${CONCURRENCY:-50}"             # 付费版 Apify ≥50，单进程 asyncio 协程不爆
BUDGET="${BUDGET:-20}"                        # per-actor-run 预算上限（约 $15/10w + buffer）
BUDGET_CAP="${BUDGET_CAP:-1000}"              # job 累计总预算硬上限，到顶就停（可 resume 续跑）
MILESTONE="${MILESTONE:-5000000}"             # 累计 items 触发 mentor jsonl 后台导出

# ─────────── 0. 前置检查 ───────────
command -v tmux >/dev/null 2>&1 || { echo "[ERR] tmux not installed"; exit 1; }
[ -f "$CSV" ] || { echo "[ERR] CSV not found: $CSV"; exit 1; }

if tmux has-session -t "$SESSION" 2>/dev/null; then
  echo "[INFO] tmux session '$SESSION' already exists. Attach with:"
  echo "       tmux attach -t $SESSION"
  exit 0
fi

# ─────────── 1. 启动 server（脱离 tmux，tmux watchdog 窗口兜底） ───────────
echo "[1/3] starting server (workers=1, detached)..."
bash "$HERE/scripts/start_server.sh"
sleep 3
curl -sf http://127.0.0.1:22222/health > /dev/null \
    || { echo "[ERR] server health check failed"; exit 1; }

# ─────────── 2. 创建 tmux session ───────────
echo "[2/3] creating tmux session '$SESSION' ..."
mkdir -p "$HERE/scripts/data"
LOG_CLIENT="$HERE/scripts/data/holiday_client_$(date +%Y%m%d_%H%M%S).log"

# Window 0: server log tail
tmux new-session -d -s "$SESSION" -n server \
    "cd $HERE && tail -f -n 100 server.log; bash"

# Window 1: client（提交 + 监控）
#   注意：客户端断了不影响 server 端继续跑；这里 nohup 起 batch，然后 tail 它
SUBMIT_LOG="$HERE/scripts/data/holiday_submit_$(date +%Y%m%d_%H%M%S).log"
tmux new-window -t "$SESSION:" -n client \
    "cd $HERE && \
     setsid nohup python3 -u scripts/run_x_followers_batch.py '$CSV' \
        --max-count $MAX_COUNT --concurrency $CONCURRENCY --budget-usd $BUDGET \
        --budget-cap-usd $BUDGET_CAP --milestone-items $MILESTONE \
        --subdir-cols cell_domain,cell_region \
        --meta '{\"src\":\"top1_per_cell\",\"note\":\"may_holiday_5d\"}' \
        > '$SUBMIT_LOG' 2>&1 < /dev/null & disown; \
     echo 'submitted batch, log: $SUBMIT_LOG'; \
     echo 'waiting 5s for job_id...'; sleep 6; \
     grep -m1 'job_id' '$SUBMIT_LOG' || echo '(job_id not yet in log)'; \
     echo; echo '─── tailing client log ───'; \
     tail -f '$SUBMIT_LOG'"

# Window 2: monitor（进度/磁盘/落盘文件计数）
DATA_ROOT="${X_FOLLOWERS_DATA_ROOT:-/nas/data/wx/x_followers}"
tmux new-window -t "$SESSION:" -n monitor \
    "cd $HERE && watch -n 5 'echo \"=== batches ===\"; \
        curl -s http://127.0.0.1:22222/api/x/followers/batches | python3 -c \"
import sys, json
data = json.load(sys.stdin)
for j in data.get(\\\"jobs\\\", [])[-3:]:
    p = j.get(\\\"progress\\\", {}) or {}
    by = p.get(\\\"by_status\\\", {}) or {}
    print(f\\\"{j[\\\\\\\"job_id\\\\\\\"]}  {j[\\\\\\\"status\\\\\\\"]:9s}  total={p.get(\\\\\\\"total\\\\\\\",0):4d}  by={by}  cost=\\${p.get(\\\\\\\"cost_usd\\\\\\\",0):.2f}\\\")
\"; \
        echo; echo \"=== disk ===\"; df -h $DATA_ROOT | tail -1; \
        echo; echo \"=== files ===\"; \
        find $DATA_ROOT -type f -name \"*.ndjson.gz\" 2>/dev/null | wc -l | xargs echo \"completed files:\"; \
        du -sh $DATA_ROOT 2>/dev/null'"

# Window 3: watchdog（tmux 内置循环，60s 一次自检自愈，替代 cron）
WATCHDOG_LOG="$HERE/watchdog.log"
tmux new-window -t "$SESSION:" -n watchdog \
    "cd $HERE && \
     echo '[watchdog] tmux-loop mode, every 60s, log: $WATCHDOG_LOG' && \
     while true; do \
        bash $HERE/scripts/watchdog.sh >> $WATCHDOG_LOG 2>&1; \
        sleep 60; \
     done"

# 默认聚焦到 client 窗口
tmux select-window -t "$SESSION:client"

# ─────────── 3. 提示 ───────────
echo "[3/3] DONE."
echo
echo "  Attach:    tmux attach -t $SESSION"
echo "  Detach:    Ctrl+b d   (服务和客户端继续在后台跑)"
echo "  Kill UI:   tmux kill-session -t $SESSION   (服务和客户端不受影响)"
echo
echo "  CSV:         $CSV"
echo "  max_count:   $MAX_COUNT  concurrency: $CONCURRENCY"
echo "  budget(per): \$$BUDGET    budget_cap: \$$BUDGET_CAP    milestone: $MILESTONE items"
echo "  Submit log:  $SUBMIT_LOG"
echo "  Server log:  $HERE/server.log"
echo
echo "Now attaching to tmux..."
sleep 2
tmux attach -t "$SESSION"
