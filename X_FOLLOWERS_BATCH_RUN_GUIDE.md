# X Followers 大体量批量抓取 — 使用手册

适用于一次抓取 1000+ 个 X 用户、每人 10 万级别 followers 的场景。
本流水线**完全不写公司业务的 MongoDB**：状态用 SQLite（`/data/wx_share/x_followers/_meta/state.db`），数据用 NDJSON gzip 文件。

---

## 0. 概览

```
                        ┌──────────────────────────┐
   CSV/TXT username     │  scripts/                │      ┌─────────────────┐
   ────────────────────►│  run_x_followers_batch.py│─────►│ social_enrich   │
   (1483 个用户)        └──────────────────────────┘      │ :22222          │
                                                          │                  │
                                                          │  worker pool     │
                                                          │  (concurrency=N) │
                                                          └────┬─────────────┘
                                                               │ Apify actor run
                                                               ▼
                                            ┌──────────────────────────────┐
                                            │  /data/wx_share/x_followers/ │
                                            │   ├── _meta/state.db         │ ← 状态（SQLite）
                                            │   ├── _meta/                 │
                                            │   ├── joeroganhq.ndjson.gz   │ ← 数据
                                            │   ├── oaktree.ndjson.gz      │
                                            │   └── …                      │
                                            └──────────────────────────────┘
```

**关键安全护栏**（5 天无人值守同样安全）：

1. **per-run 预算** `maxTotalChargeUsd`：actor 烧到这个金额自动停（env `APIFY_PER_RUN_BUDGET_USD=18`）。
2. **断点续传**：worker crash / 服务重启后，自动 claim heartbeat 过期的 task。如果 actor run 已 SUCCEEDED，**直接复用 dataset，不重发 actor**（不重花钱）。
3. **失败自动重试 + 上限**：transient 错误（网络抖动 / RUN-TIMEOUT）按指数退避（60→120→240→480→960s）重试，超过 `X_FOLLOWERS_MAX_ATTEMPTS` 自动 promote 成 `dead`，**不会无限烧钱**。
4. **错误分类**：input-invalid / 账户预算耗尽 / dataset 404（7 天 TTL 过期）→ 直接 `dead`；其它 → 退避 retry。
5. **服务重启自动复活**：lifespan 启动钩子扫 `status='running'` 的所有 batch job，自动重置孤儿 task + spawn worker pool。即使 OOM kill / 机器重启都能恢复。
6. **进程级 watchdog**：cron 每分钟一次 `watchdog.sh`，端口断了立即拉起服务（详见 §2.3）。
7. **单 uvicorn worker 部署**：避免多进程 `_x_batch_runners` 内存表割裂导致的 cancel 失效 / resume 重复 spawn 双倍烧钱。
8. **完全不动公司 MongoDB**：状态用本地 SQLite，数据用本地文件。

---

## 1. 前置一次性配置

### 1.1 数据目录

```bash
mkdir -p /data/wx_share/x_followers
ls -ld /data/wx_share/x_followers
# 应该是 wx:wx 写权限
```

### 1.2 服务环境变量（`/home/wx/social_enrich/.env`）

确认或追加：

```bash
APIFY_API_TOKEN=...                   # 已有
SCRAPE_DO_TOKEN=...                   # 已有
MONGODB_URI=mongodb://user:password@127.0.0.1:27017/?authSource=admin   # 已有，照旧
MONGODB_DATABASE=social_enrich        # 已有，照旧（其他业务 db 一行不动）

# ─── 大体量抓取新增 ───
X_FOLLOWERS_DATA_ROOT=/data/wx_share/x_followers
APIFY_PER_RUN_BUDGET_USD=18           # 单 actor run 预算上限
APIFY_DATASET_PAGE_SIZE=5000          # 分页拉 dataset 每页大小
APIFY_RUN_WAIT_TIMEOUT=2400           # 等 actor run 终态最长 40 min
APIFY_POLL_INTERVAL=10                # 每 10s 轮询一次 actor 状态
X_FOLLOWERS_HEARTBEAT_SEC=15          # task heartbeat 间隔
X_FOLLOWERS_STALE_SEC=180             # heartbeat 超过 3 min 视为孤儿
X_FOLLOWERS_IDLE_SLEEP_SEC=2          # worker 空转 sleep
X_FOLLOWERS_MAX_ATTEMPTS=5            # 单 task 最大尝试次数；超过转 dead 防烧钱
X_FOLLOWERS_RETRY_BACKOFF_SEC=60      # 失败退避基数（指数：60→120→240→480→960s）
```

> 已有的 `.env` 不要覆盖，**只追加上面这 10 行**即可。本仓库 `.env` 已在 4 月 30 日补完。

---

## 2. 启动 / 重启 social_enrich 服务

每次改了代码或 `.env` 后必须重启。

### 2.1 用项目脚本启停（推荐）

```bash
cd /home/wx/social_enrich

# 停掉端口 22222 上所有相关进程（fuser 一次性 SIGTERM → SIGKILL）
bash scripts/stop_server.sh

# 启动单 uvicorn worker，写 server.log
bash scripts/start_server.sh

# 健康检查（endpoints 应该列出 x_followers_batch 那 8 个 route）
curl -s http://localhost:22222/health | python3 -m json.tool | head -50
```

> **必须 `--workers 1`**：X follower batch 的 `_x_batch_runners` 是进程内 dict，
> 多 worker 会让 cancel / resume 在不同进程间错位（resume 触发双开 worker pool
> 双倍烧钱）。`start_server.sh` 已经写死 `--workers 1`，不要手动改大。

### 2.3 装 watchdog（**5 天无人值守强烈建议**）

进程级守护：cron 每分钟检查端口活着没有，没活着就拉起。

```bash
cd /home/wx/social_enrich
bash scripts/install_watchdog_cron.sh
# 验证：
crontab -l | grep watchdog
tail -f watchdog.log     # 故意 kill 服务后能看到自动拉起
```

watchdog 配合服务内的 lifespan auto-resume：服务被拉起后，所有 `status=running`
的 batch job 自动复活 worker pool（reset 孤儿 task → 续抓），全程不需要人工介入。

### 2.2 验证新接口已注册

`/health` 输出应包含：

```json
"x_followers_batch": [
    "POST /api/x/followers/batch",
    "GET  /api/x/followers/batch/{job_id}",
    "GET  /api/x/followers/batch/{job_id}/tasks",
    "GET  /api/x/followers/batch/{job_id}/summary",
    "GET  /api/x/followers/batch/{job_id}/stream",
    "POST /api/x/followers/batch/{job_id}/cancel",
    "POST /api/x/followers/batch/{job_id}/resume",
    "GET  /api/x/followers/batches"
]
```

---

## 3. 提交批量任务

### 3.1 输入 CSV

`/home/wx/data/seeds_50M_v4_minN3.csv` 已经合规（1483 行，全部合法 X username），脚本默认读 `username` 列。

### 3.2 dry run 三阶梯（强烈建议按顺序做完再大批量跑）

**Step 1 — 1 个 target × 10w，验全链路（成本 ~$15）**：

```bash
cd /home/wx/social_enrich

# 单跑首个用户（barackobama），10w followers
python3 scripts/run_x_followers_batch.py \
    /home/wx/data/seeds_50M_v4_minN3.csv \
    --limit 1 \
    --max-count 100000 \
    --concurrency 1 \
    --budget-usd 18
```

预期：~30 min；终止后看 `/data/wx_share/x_followers/barackobama.ndjson.gz` 是否生成、行数 = 100000。

**Step 2 — 5 并发 × 10w，验并发（成本 ~$75）**：

```bash
python3 scripts/run_x_followers_batch.py \
    /home/wx/data/seeds_50M_v4_minN3.csv \
    --slice 1:6 \
    --max-count 100000 \
    --concurrency 5 \
    --budget-usd 18
```

预期：~30 min（5 个并行 ≈ 1 个的时间）；监控期间 server 内存 < 1 GB，CPU < 50%。

**Step 3 — 50 并发 × 10w，验稳态（成本 ~$750）**：

```bash
python3 scripts/run_x_followers_batch.py \
    /home/wx/data/seeds_50M_v4_minN3.csv \
    --slice 6:56 \
    --max-count 100000 \
    --concurrency 10 \
    --budget-usd 18
```

> 服务端 1 个 uvicorn worker（asyncio 单进程），客户端 `--concurrency` = worker 内同时跑的 actor run 数。10 是甜区，既不打满 Apify 25 并发上限也不让 SQLite 写竞争太激烈。

### 3.3 完整 1483 个跑（成本预估 ~$20,000）

确认前三步都 OK 后：

```bash
python3 scripts/run_x_followers_batch.py \
    /home/wx/data/seeds_50M_v4_minN3.csv \
    --max-count 100000 \
    --concurrency 10 \
    --budget-usd 18 \
    --meta '{"src":"seeds_50M_v4_minN3.csv","note":"full run"}'
```

**估算**：1483 个 / 10 并发 ≈ 149 批 × 30 min ≈ **75 小时（3 天）**。可以挂着 `nohup` 跑。

### 3.4 后台长跑（推荐）

```bash
mkdir -p /home/wx/social_enrich/scripts/data
LOG=/home/wx/social_enrich/scripts/data/full_run_$(date +%Y%m%d_%H%M%S).log

setsid nohup python3 -u /home/wx/social_enrich/scripts/run_x_followers_batch.py \
    /home/wx/data/seeds_50M_v4_minN3.csv \
    --max-count 100000 --concurrency 10 --budget-usd 18 \
    --meta '{"src":"seeds_50M_v4_minN3.csv"}' \
    > "$LOG" 2>&1 < /dev/null &
disown

echo "log: $LOG"
echo "tail -f $LOG"
```

### 3.5 五一无人值守 5 天跑 538 个 top1_per_cell（**强烈推荐 checklist**）

> 用户场景：538 个 V × 10w followers ≈ 4900 万 profiles，预算 ~$7,500。

**离开前必做（按顺序，从上到下勾完）**：

```bash
cd /home/wx/social_enrich

# 1) 装 watchdog（机器或服务挂了能自愈）
bash scripts/install_watchdog_cron.sh
crontab -l | grep watchdog       # 应该看到 * * * * *

# 2) 确认服务起来
bash scripts/stop_server.sh
bash scripts/start_server.sh
curl -sf http://127.0.0.1:22222/health | python3 -m json.tool | head -5

# 3) 检查 Apify token 余额（必须 ≥ $7500，否则直接 budget 错误全 dead）
#    在 https://console.apify.com/billing/limits 看 monthly usage limit
#    必要时把 monthly limit 上调到 8000（自费会自动停在 limit 上）

# 4) 检查磁盘（538 × 100K × ~1KB 平均 ≈ 54 GB，留 200 GB buffer）
df -h /data/wx_share

# 5) 提交 538 个，concurrency=10（25 是 Apify 上限，10 是甜区）
SRC=/home/wx/data/seeds_50M_v4_minN3_top1_per_cell.csv
LOG=/home/wx/social_enrich/scripts/data/may_holiday_$(date +%Y%m%d_%H%M%S).log

setsid nohup python3 -u /home/wx/social_enrich/scripts/run_x_followers_batch.py \
    "$SRC" \
    --max-count 100000 \
    --concurrency 10 \
    --budget-usd 18 \
    --meta '{"src":"seeds_50M_v4_minN3_top1_per_cell.csv","note":"may_holiday_5d"}' \
    > "$LOG" 2>&1 < /dev/null &
disown

# 记下 job_id（client 启动后第一行会打印），日志里也有
sleep 5
grep -m1 'job_id' "$LOG"
echo "tail -f $LOG"
```

**离开后远程查进度（任意时间任意机器）**：

```bash
# SSH 上去，列最近 jobs
curl -s http://127.0.0.1:22222/api/x/followers/batches | python3 -c '
import sys, json
data = json.load(sys.stdin)
for j in data.get("jobs", [])[-5:]:
    p = j.get("progress", {}) or {}
    by = p.get("by_status", {}) or {}
    print(f"{j[\"job_id\"]}  {j[\"status\"]:9s}  total={p.get(\"total\",0):4d}  by={by}  cost=${p.get(\"cost_usd\",0):.2f}")
'
```

**5 天期间的自愈链路**（理论上不需要任何人工操作）：

| 故障 | 自愈机制 | 风险等级 |
|------|----------|----------|
| 单 task 网络抖动 / RUN-TIMEOUT | 指数退避重试（60→120→240→480→960s）；max_attempts=5 后 dead | 自愈 |
| Worker 协程 crash | worker_loop 兜底 except → mark failed → 重 claim | 自愈 |
| Apify dataset 7 天 TTL 过期 | 识别 404 → 直接 dead，不浪费 retry attempt | 自愈 |
| Apify 单 actor 超 $18 预算 | actor 端自动 ABORTED → mark dead | 自愈 |
| 服务进程被 OOM kill / panic | watchdog 1 分钟内拉起 + lifespan 自动复活 running jobs | 自愈 |
| 机器重启 | 同上（cron 是持久化的） | 自愈 |
| Apify 账户 monthly usage 限额触顶 | task 进 dead；看 `/batches` 出现集中 BUDGET 报错时人工调高即可 | **需人工** |
| watchdog 自身被禁/cron 没装 | 无自愈 | **必须装** |

**回家后做**：

```bash
# 看终态
JOB=<may_holiday 提交时打印的 job_id>
curl -s "http://127.0.0.1:22222/api/x/followers/batch/$JOB/summary" | python3 -m json.tool

# 检查文件计数
ls /data/wx_share/x_followers/*.ndjson.gz | wc -l   # 应该 ≈ 538
du -sh /data/wx_share/x_followers/

# dead task 复盘
curl -s "http://127.0.0.1:22222/api/x/followers/batch/$JOB/tasks?status=dead" \
  | python3 -m json.tool | grep -E 'username|error' | head -40

# 仍 dead 的可以手工 reset attempt 后再 resume（看 §6 trouble-shoot）
```

---

## 4. 监控 / 暂停 / 续跑 / 取消

### 4.1 列最近的 batch jobs

```bash
curl -s http://localhost:22222/api/x/followers/batches | python3 -m json.tool
```

### 4.2 看某个 job 当前进度

```bash
JOB=<job_id>
curl -s "http://localhost:22222/api/x/followers/batch/$JOB" | python3 -m json.tool
```

### 4.3 SSE 实时跟进

```bash
curl -N "http://localhost:22222/api/x/followers/batch/$JOB/stream"
```

### 4.4 列出 failed / dead task

```bash
curl -s "http://localhost:22222/api/x/followers/batch/$JOB/tasks?status=dead" \
  | python3 -m json.tool
```

### 4.5 取消 job（worker 下次心跳时退出，已完成的 task 不动）

```bash
python3 scripts/run_x_followers_batch.py --cancel $JOB
```

或：

```bash
curl -X POST "http://localhost:22222/api/x/followers/batch/$JOB/cancel"
```

### 4.6 续跑 job（服务重启 / 网络抖动 / 手动 cancel 后）

```bash
python3 scripts/run_x_followers_batch.py --resume $JOB
```

或：

```bash
curl -X POST "http://localhost:22222/api/x/followers/batch/$JOB/resume"
```

> resume 行为：对每个 `pending` / `failed` / 孤儿 task 重新 claim。
> 如果 task 已经持有 `run_id` 且 actor run **已 SUCCEEDED**，**直接从 `items_offset` 续传 dataset，不重发 actor**（省 $15/run）。

---

## 5. 数据落地与后续分析

### 5.1 文件结构

```
/data/wx_share/x_followers/
├── _meta/
│   └── state.db                     ← SQLite，所有 job/task/run 状态
├── barackobama.ndjson.gz            ← 一 target 一文件
├── joeroganhq.ndjson.gz
├── …
└── <username>.ndjson.gz.partial     ← 写入中的临时文件（完成后会被原子 rename 掉）
```

### 5.2 单文件读

```bash
# 看前 5 行
zcat /data/wx_share/x_followers/barackobama.ndjson.gz | head -5

# 计行数
zcat /data/wx_share/x_followers/barackobama.ndjson.gz | wc -l

# 提取所有 follower 的 screen_name + email
zcat /data/wx_share/x_followers/barackobama.ndjson.gz | \
    jq -c '{user: .screen_name, email: .email, followers: .followers_count}' \
    > barackobama_lite.ndjson
```

### 5.3 全局合并 / 去重（你已计划做的）

```bash
# 全部 follower id 去重（dedup by id_str）
zcat /data/wx_share/x_followers/*.ndjson.gz | \
    jq -c '{id: .id_str, screen_name, name, email, followers_count}' | \
    awk -F'"id":"' 'NF>1{split($2,a,"\""); if(!seen[a[1]]++) print}' \
    > /data/wx_share/x_followers_dedup.ndjson

wc -l /data/wx_share/x_followers_dedup.ndjson
```

### 5.4 pandas 读

```python
import pandas as pd, glob

paths = sorted(glob.glob("/data/wx_share/x_followers/*.ndjson.gz"))
df = pd.concat(
    [pd.read_json(p, lines=True, compression="gzip") for p in paths],
    ignore_index=True,
)
df = df.drop_duplicates(subset=["id_str"])
df.to_parquet("/data/wx_share/x_followers.parquet")
```

### 5.5 SQLite 状态查询

```bash
sqlite3 /data/wx_share/x_followers/_meta/state.db <<'SQL'
.headers on
.mode column
SELECT status, COUNT(*) FROM tasks GROUP BY status;
SELECT job_id, targets_total, status, finished_at FROM jobs ORDER BY created_at DESC LIMIT 5;
SELECT username, items_collected, cost_usd, error
  FROM tasks
  WHERE status IN ('failed','dead')
  ORDER BY task_id LIMIT 20;
SQL
```

---

## 6. 故障 / 恢复手册

### 6.1 服务挂了 / 机器重启 / OOM kill

**无需任何人工操作**。watchdog (`scripts/watchdog.sh` 装到 cron) 会在 1 分钟内
重新拉起 uvicorn；服务的 lifespan startup hook 会扫 `status='running'` 的所有
batch job，自动 reset 孤儿 task 并 spawn worker pool。

确认自愈完成的方法：

```bash
# 服务回来了？
curl -sf http://127.0.0.1:22222/health > /dev/null && echo OK

# 看 server 日志最近的 startup
tail -50 /home/wx/social_enrich/server.log | grep -i 'startup\|auto-resumed\|x_batch_resumed'

# 看 watchdog 拉起记录
tail -20 /home/wx/social_enrich/watchdog.log
```

> 如果 watchdog 没装，`bash scripts/install_watchdog_cron.sh` 现在装也不晚。
> 装好后服务一旦挂会自动起来。

### 6.2 单个 target 一直失败

```bash
sqlite3 /data/wx_share/x_followers/_meta/state.db \
  "SELECT username, attempt, status, substr(error,1,120) FROM tasks
    WHERE status IN ('failed','dead') ORDER BY attempt DESC LIMIT 30;"
```

可能原因 → 行为：

| 错误关键字 | 原因 | 当前行为 |
|------|------|----------|
| `INPUT-INVALID` | 用户被封 / id 变了 / max_count 非法 | `dead`（不再重试） |
| `BUDGET-EXCEEDED` | Apify 账户预算耗尽 | `dead` |
| `RUN-FAILED status=FAILED` 或 `ABORTED` | actor 永久失败 | `dead` |
| `RUN-TIMEOUT` | 单 run 超过 `APIFY_RUN_WAIT_TIMEOUT` | `failed` → 退避 retry → max_attempts 后 `dead` |
| `DATASET_GONE` | dataset 7 天 TTL 过期 | `dead` |
| 其它 (`apify call failed (5xx)` / 网络抖动) | transient | `failed` → 退避 retry |

**手工"复活" dead task**（确认是误判后才用，否则浪费钱）：

```bash
# 把指定 username 的 dead task 重置为 pending（attempt 清零，重新走完整 retry）
sqlite3 /data/wx_share/x_followers/_meta/state.db \
  "UPDATE tasks SET status='pending', attempt=0, error=NULL, run_id=NULL,
      dataset_id=NULL, items_offset=0, items_collected=0, retry_after=0,
      heartbeat_at=NULL, worker_id=NULL
   WHERE username IN ('user1','user2');"

# 然后 resume 该 job
curl -X POST "http://127.0.0.1:22222/api/x/followers/batch/<JOB>/resume"
```

### 6.3 Apify 账户预算耗尽

```bash
# 暂停所有 worker
python3 scripts/run_x_followers_batch.py --cancel <job_id>
```

升级 Apify plan / 调整额度后：

```bash
python3 scripts/run_x_followers_batch.py --resume <job_id>
```

### 6.4 磁盘吃紧

`/data` 91 TB / 52 TB 可用，1.4 亿数据 ≈ 200 GB（gzip 后），用 0.4%。但要监控：

```bash
df -h /data
du -sh /data/wx_share/x_followers
ls /data/wx_share/x_followers/*.ndjson.gz | wc -l
```

---

## 7. 端点速查

| 方法 | 路径 | 说明 |
|---|---|---|
| `GET`  | `/health` | 服务健康 + 端点清单 |
| `POST` | `/api/x/followers/batch` | 提交 batch（body: targets/max_count/concurrency/budget_usd） |
| `GET`  | `/api/x/followers/batch/{id}` | 当前进度 |
| `GET`  | `/api/x/followers/batch/{id}/tasks?status=` | 列 task 详情 |
| `GET`  | `/api/x/followers/batch/{id}/summary` | 完整对账 |
| `GET`  | `/api/x/followers/batch/{id}/stream` | SSE 实时进度 |
| `POST` | `/api/x/followers/batch/{id}/cancel` | 取消 |
| `POST` | `/api/x/followers/batch/{id}/resume` | 续跑 |
| `GET`  | `/api/x/followers/batches?limit=50` | 列最近 jobs |

---

## 8. 关键参数调优

| 参数 | 默认 | 调高（更激进） | 调低（更保守） |
|---|---|---|---|
| `--concurrency` | 5 | 20（吃满 Apify free 25 限） | 2 |
| `APIFY_PER_RUN_BUDGET_USD` | 18 | 25（防极端 actor 慢） | 12（10w 刚好够） |
| `APIFY_RUN_WAIT_TIMEOUT` | 2700 | 5400（更不容易 timeout） | 1800（更早死） |
| `--max-count` | 100000 | actor 上限 | 50000（更便宜） |

---

## 9. 已知边界

1. **单 actor run 上限 10w followers**（actor 文档）。要更多需要分多次拉（脚本未实现 chunk，1.4 亿任务里这个不重要）。
2. **Apify dataset 默认保留期 7 天**：超过 7 天后 dataset_id 失效，不能续传。建议 7 天内跑完所有 task；超过期限的 task 重发 actor 即可。
3. **gzip ndjson 是多 stream 拼接**：`zcat` / `gzip -d` / `pandas.read_json(..., compression='gzip', lines=True)` 都能正常处理。直接 `python with gzip.open(...) as f: for line in f` 也 OK。

---

## 10. 卸载 / 清理

```bash
# 停 watchdog
crontab -l | grep -v watchdog.sh | crontab -

# 停服务
bash /home/wx/social_enrich/scripts/stop_server.sh

# （慎重！）删数据 — 包含百万级 follower
rm -rf /data/wx_share/x_followers/

# 只删 state.db（保留 ndjson.gz 数据文件）
rm /data/wx_share/x_followers/_meta/state.db*
```
