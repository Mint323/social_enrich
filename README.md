# 社媒 enrich (social_enrich)

统一的 **X (Twitter) + GitHub + Instagram + TikTok + YouTube** 用户数据抓取服务。一个进程同时承载五个平台的 REST API、MCP 工具、Job 引擎（X / GitHub / Instagram / TikTok / YouTube 的 profile 全部支持万级用户异步批量）、Prometheus 指标和 MongoDB 持久化。

## 功能矩阵

| 平台 | task_type | REST 端点 | MCP 工具 | 大批量支持 |
| --- | --- | --- | --- | --- |
| X | profile | `/api/x/profiles` | `get_x_profiles` | ✅ Job + 缓存 + 续传 |
| X | tweets | `/api/x/tweets` | `get_x_tweets` | ⚠️ 同步（Apify） |
| X | followers | `/api/x/followers` | `get_x_followers` | ⚠️ 同步（Apify） |
| X | following | `/api/x/following` | `get_x_following` | ⚠️ 同步（Apify） |
| X | post | `/api/x/post` | `get_x_post` | ⚠️ 同步（scrape.do） |
| X | posts | `/api/x/posts` | `get_x_posts` | ⚠️ 同步并发（scrape.do） |
| GitHub | profile | `/api/github/profile` | `get_github_profile` | ✅ Job + 缓存 |
| GitHub | repos | `/api/github/repos` | `get_github_repos` | ✅ Job + 流式落库 |
| GitHub | followers | `/api/github/followers` | `get_github_followers` | ✅ Job + 流式落库 |
| GitHub | following | `/api/github/following` | `get_github_following` | ✅ Job + 流式落库 |
| Instagram | profile | `/api/ins/profile` `/api/ins/profiles` | `get_ins_profile` `get_ins_profiles` | ✅ Job + 缓存 + 续传 |
| Instagram | posts | `/api/ins/posts` | `get_ins_posts` | ⚠️ 同步分页（scrape.do） |
| Instagram | followers | `/api/ins/followers` | `get_ins_followers` | ⚠️ 同步（Apify） |
| Instagram | following | `/api/ins/following` | `get_ins_following` | ⚠️ 同步（Apify） |
| TikTok | profile | `/api/tiktok/profile` `/api/tiktok/profiles` | `get_tiktok_profile` `get_tiktok_profiles` | ✅ Job + 缓存 + 续传 |
| TikTok | posts | `/api/tiktok/posts` | `get_tiktok_posts` | ⚠️ 同步（scrape.do render） |
| TikTok | followers | `/api/tiktok/followers` | `get_tiktok_followers` | ⚠️ 同步（Apify） |
| TikTok | following | `/api/tiktok/following` | `get_tiktok_following` | ⚠️ 同步（Apify） |
| YouTube | profile | `/api/youtube/profile` `/api/youtube/profiles` | `get_youtube_profile` `get_youtube_profiles` | ✅ Job + 缓存 + 续传 |
| YouTube | post | `/api/youtube/post` | `get_youtube_post` | ⚠️ 同步（scrape.do） |
| YouTube | posts（频道全部视频） | `/api/youtube/posts` | `get_youtube_posts` | ⚠️ 同步分页（scrape.do + innertube） |
| YouTube | posts（批量视频详情） | `/api/youtube/posts` + `videos` | `get_youtube_posts_batch` | ⚠️ 同步并发（scrape.do） |

## 目录结构

```
social_enrich/
├── server.py                 # 统一 FastMCP 服务器（REST + MCP + SSE）
├── db.py                     # MongoDB（jobs / X profile_results / github_results / github_list_items / social_profile_results / 缓存）
├── apify_runner.py           # 共享 Apify httpx 客户端（X / IG / TikTok 共用）
├── profile_jobs.py           # 通用 profile job 引擎（IG / TikTok / YouTube 接入）
├── metrics.py                # Prometheus 指标
├── _utils.py                 # 共享工具：clean_username / utcnow_iso / redact_token
├── requirements.txt
├── .env.example
├── README.md
│
├── x/                        # X (Twitter) 子包
│   ├── apify_client.py
│   ├── scrape_profile.py     # 单/批 + 异步 Job 引擎
│   ├── scrape_tweets.py
│   ├── scrape_post.py        # 单/批推文（scrape.do 解析 __INITIAL_STATE__）
│   └── scrape_followers_following.py
│
├── github/                   # GitHub 子包
│   ├── http_client.py        # 异步 scrape.do 客户端 + 自适应并发
│   ├── scrape_profile.py     # profile + readme + social
│   ├── scrape_repos.py       # 翻页 + on_page 流式回调
│   ├── scrape_followers.py   # 翻页 + on_page 流式回调
│   ├── scrape_following.py
│   └── jobs.py               # 4 种 task_type 共用的 worker pool 引擎
│
├── ins/                      # Instagram 子包
│   ├── scrape_do_client.py   # 异步 scrape.do 客户端 + 自适应并发
│   ├── apify_client.py       # followers / following 用 Apify actor
│   ├── scrape_profile.py
│   ├── scrape_posts.py       # 分页 + on_page 流式回调
│   └── scrape_followers_following.py
│
├── tiktok/                   # TikTok 子包
│   ├── scrapedo_client.py    # scrape.do 标准/render 客户端
│   ├── apify_client.py       # followers / following 用 Apify actor
│   ├── scrape_profile.py     # 解析 __UNIVERSAL_DATA_FOR_REHYDRATION__
│   ├── scrape_posts.py       # render + 浏览器内 API 重放
│   └── scrape_followers_following.py
│
└── youtube/                  # YouTube 子包
    ├── _client.py            # scrape.do GET/POST（super + customHeaders）+ 输入归一化
    ├── scrape_profile.py     # 频道 profile（解析 ytInitialData）
    ├── scrape_post.py        # 单/批视频详情（解析 ytInitialPlayerResponse）
    └── scrape_posts.py       # 频道全部视频分页（HTML + innertube /browse continuation）
```

## 快速开始

```bash
cd /home/wx/crawl_Tool/social_enrich
pip install -r requirements.txt
cp .env.example .env       # 然后填入 SCRAPE_DO_TOKEN / APIFY_API_TOKEN

# 单 worker
python server.py
# 默认监听 0.0.0.0:22222

# 多 worker（生产推荐）
uvicorn server:app --host 0.0.0.0 --port 22222 --workers 4
```

启动后会自动：
1. 初始化 MongoDB 索引（jobs / 各平台 results / 缓存 TTL）
2. 恢复本 worker 之前拥有的 running job（崩溃自愈）
3. 启动 orphan claimer 后台任务（30s 扫一次）抢占其他 worker 遗留的 job

## REST API 速查

### X profiles（智能转 job）
```bash
# 小批量同步返回
curl -X POST http://localhost:22222/api/x/profiles \
  -H 'Content-Type: application/json' \
  -d '{"usernames": ["elonmusk", "sundarpichai"]}'

# 大批量自动转 job（>50 条），返回 job_id
curl -X POST http://localhost:22222/api/x/profiles \
  -H 'Content-Type: application/json' \
  -d '{"usernames": [...100k 条...], "concurrency": 80}'
```

### GitHub 单查（同步）
```bash
curl -X POST http://localhost:22222/api/github/profile \
  -H 'Content-Type: application/json' -d '{"username": "torvalds"}'

curl -X POST http://localhost:22222/api/github/repos \
  -H 'Content-Type: application/json' \
  -d '{"username": "torvalds", "max_count": 50, "include_forks": false}'

curl -X POST http://localhost:22222/api/github/followers \
  -H 'Content-Type: application/json' \
  -d '{"username": "torvalds", "max_count": 1000}'
```

### Instagram 单查（同步）
```bash
curl -X POST http://localhost:22222/api/ins/profile \
  -H 'Content-Type: application/json' -d '{"username": "instagram"}'

curl -X POST http://localhost:22222/api/ins/posts \
  -H 'Content-Type: application/json' \
  -d '{"username": "instagram", "max_count": 24}'

curl -X POST http://localhost:22222/api/ins/followers \
  -H 'Content-Type: application/json' \
  -d '{"username": "instagram", "max_count": 500}'
```

### Instagram profile 批量（智能转 job）
```bash
# 小批量（≤PROFILE_JOB_ASYNC_THRESHOLD，默认 5）同步返回
curl -X POST http://localhost:22222/api/ins/profiles \
  -H 'Content-Type: application/json' \
  -d '{"usernames": ["instagram", "natgeo"]}'

# 大批量自动转 job，返回 job_id；进度/结果走 /api/jobs/{id}*
curl -X POST http://localhost:22222/api/ins/profiles \
  -H 'Content-Type: application/json' \
  -d '{"usernames": [...10000 条...], "concurrency": 10}'
```

### TikTok 单查（同步）
```bash
curl -X POST http://localhost:22222/api/tiktok/profile \
  -H 'Content-Type: application/json' -d '{"username": "tiktok"}'

curl -X POST http://localhost:22222/api/tiktok/posts \
  -H 'Content-Type: application/json' \
  -d '{"username": "tiktok", "max_count": 50, "proxy_pool": "premium"}'

curl -X POST http://localhost:22222/api/tiktok/followers \
  -H 'Content-Type: application/json' \
  -d '{"username": "tiktok", "max_count": 1000}'
```

### TikTok profile 批量（智能转 job）
```bash
curl -X POST http://localhost:22222/api/tiktok/profiles \
  -H 'Content-Type: application/json' \
  -d '{"usernames": [...10000 条...], "concurrency": 8}'
```

### YouTube 频道 Profile（单查 / 批量）
`username` 支持 `@handle` / 裸 handle / `UCxxxxxxxxxxxxxxxxxxxxxx` channel id / 完整频道 URL 任一形式；`handle` / `channel` / `channel_id` / `url` 作为别名字段也可。
```bash
# 单频道
curl -X POST http://localhost:22222/api/youtube/profile \
  -H 'Content-Type: application/json' -d '{"username": "@MrBeast"}'

curl -X POST http://localhost:22222/api/youtube/profile \
  -H 'Content-Type: application/json' \
  -d '{"url": "https://www.youtube.com/channel/UCX6OQ3DkcsbYNE6H8uQQuVA"}'

# 批量（≤PROFILE_JOB_ASYNC_THRESHOLD 同步，>阈值自动转 job）
curl -X POST http://localhost:22222/api/youtube/profiles \
  -H 'Content-Type: application/json' \
  -d '{"usernames": ["@MrBeast", "@veritasium", "UCX6OQ3DkcsbYNE6H8uQQuVA"], "concurrency": 10}'
```

### YouTube 单视频详情
`video` 支持 11 字符 video id、`watch?v=...` URL、`youtu.be/...` 短链、`/shorts/` URL；`video_id` / `url` 为别名。
```bash
curl -X POST http://localhost:22222/api/youtube/post \
  -H 'Content-Type: application/json' \
  -d '{"video": "https://www.youtube.com/watch?v=jNQXAC9IVRw"}'
```

### YouTube 频道全部视频（分页抓取，默认抓全部）
```bash
# 默认 max_count=0 代表抓全部公开视频（每页 ≈ 30 条，串行翻页）
curl -X POST http://localhost:22222/api/youtube/posts \
  -H 'Content-Type: application/json' \
  -d '{"username": "@MrBeast"}'

# 只抓前 60 条（便于调试）
curl -X POST http://localhost:22222/api/youtube/posts \
  -H 'Content-Type: application/json' \
  -d '{"username": "@MrBeast", "max_count": 60}'

# max_pages 限制翻页次数（0 = 走安全上限 200 页）
curl -X POST http://localhost:22222/api/youtube/posts \
  -H 'Content-Type: application/json' \
  -d '{"username": "@veritasium", "max_pages": 3}'
```

### YouTube 批量视频详情（同一端点，传 videos 字段即切换模式）
```bash
curl -X POST http://localhost:22222/api/youtube/posts \
  -H 'Content-Type: application/json' \
  -d '{"videos": ["jNQXAC9IVRw", "https://youtu.be/dQw4w9WgXcQ"], "concurrency": 10}'
```

### X 推文（按 ID / URL）
```bash
# 单条
curl -X POST http://localhost:22222/api/x/post \
  -H 'Content-Type: application/json' \
  -d '{"tweet": "https://x.com/sama/status/1889059531625464090"}'

# 批量
curl -X POST http://localhost:22222/api/x/posts \
  -H 'Content-Type: application/json' \
  -d '{"tweets": ["1889059531625464090", "sama/1925..."], "concurrency": 10}'
```

### 统一 Job 提交（任意 platform / task_type）
```bash
# 1) 提交 GitHub followers 大批量 job
curl -X POST http://localhost:22222/api/jobs \
  -H 'Content-Type: application/json' \
  -d '{
    "platform": "github",
    "task_type": "followers",
    "targets": ["torvalds", "octocat", "gaearon"],
    "concurrency": 5,
    "max_count": 0
  }'
# → {"job_id": "job_xxx", "platform": "github", ...}

# 1b) 提交 Instagram profile 万级 job
curl -X POST http://localhost:22222/api/jobs \
  -H 'Content-Type: application/json' \
  -d '{
    "platform": "ins",
    "task_type": "profile",
    "targets": ["instagram", "natgeo", ...],
    "concurrency": 10
  }'

# 1c) 提交 TikTok profile 万级 job
curl -X POST http://localhost:22222/api/jobs \
  -H 'Content-Type: application/json' \
  -d '{
    "platform": "tiktok",
    "task_type": "profile",
    "targets": ["tiktok", "khaby.lame", ...],
    "concurrency": 8
  }'

# 1d) 提交 YouTube profile 万级 job
# targets 可混用 @handle / 裸 handle / UCxxxx / 完整频道 URL
curl -X POST http://localhost:22222/api/jobs \
  -H 'Content-Type: application/json' \
  -d '{
    "platform": "youtube",
    "task_type": "profile",
    "targets": ["@MrBeast", "UCX6OQ3DkcsbYNE6H8uQQuVA", "https://www.youtube.com/@veritasium"],
    "concurrency": 8
  }'

# 2) 查 job 状态
curl http://localhost:22222/api/jobs/job_xxx

# 3) 拉 per-target 状态（list 任务的概览）
curl 'http://localhost:22222/api/jobs/job_xxx/results?skip=0&limit=100'

# 4) 拉某个 target 的 followers 条目（流式落库结果分页）
curl 'http://localhost:22222/api/jobs/job_xxx/results?target=torvalds&skip=0&limit=200'

# 5) 实时 SSE 流（推荐用于前端进度条）
curl -N http://localhost:22222/api/jobs/job_xxx/stream

# 6) 列出最近 job
curl 'http://localhost:22222/api/jobs?platform=github&limit=20'

# 7) 取消 job
curl -X POST http://localhost:22222/api/jobs/job_xxx/cancel
```

### 健康检查 / 指标
```bash
curl http://localhost:22222/health
curl http://localhost:22222/metrics       # Prometheus 文本格式
```

### 鉴权（可选）
设置 `SOCIAL_ENRICH_API_KEY=xxx` 后，所有 `/api/*` 与 `/mcp` 请求需要：
```
Authorization: Bearer xxx
```
`/health` 与 `/metrics` 不受限制。

## MCP 配置

在 AI 客户端 (Claude Desktop / Cursor 等) 添加：
```json
{
  "mcpServers": {
    "social-enrich": {
      "url": "http://localhost:22222/mcp",
      "headers": { "Authorization": "Bearer xxx" }
    }
  }
}
```
将自动注册以下工具：
- X：`get_x_profiles`、`get_x_tweets`、`get_x_followers`、`get_x_following`、`get_x_post`、`get_x_posts`
- GitHub：`get_github_profile`、`get_github_repos`、`get_github_followers`、`get_github_following`
- Instagram：`get_ins_profile`、`get_ins_profiles`、`get_ins_posts`、`get_ins_followers`、`get_ins_following`
- TikTok：`get_tiktok_profile`、`get_tiktok_profiles`、`get_tiktok_posts`、`get_tiktok_followers`、`get_tiktok_following`
- YouTube：`get_youtube_profile`、`get_youtube_profiles`、`get_youtube_post`、`get_youtube_posts_batch`、`get_youtube_posts`
- 通用：`submit_social_enrich_job`、`get_social_enrich_job_status`

## 大规模抓取设计要点

| 关注点 | 处理方式 |
| --- | --- |
| 阻塞 I/O | 全异步 `httpx`（X / IG profile + 全部 GitHub 抓取）；TikTok 同步部分用 `asyncio.to_thread` 调度；Apify 部分天然异步 |
| 并发控制 | `AdaptiveConcurrency` 按 429 比例自动调降并发；通用 profile job 使用固定 Semaphore（按 `PROFILE_JOB_CONCURRENCY` 调） |
| 重试 | 5 次指数退避，区分可重试 (5xx/429/403) 与终止 (404/422) |
| 持久化 | MongoDB；jobs + 各平台 results + 流式 list_items + 通用 social_profile_results |
| 流式 + OOM 防护 | followers/following/repos 每页直接 upsert 到 `github_list_items`，按 `idx` 编号；目标即使百万粉丝也只占常驻内存的一页 |
| BSON 16MB 限制 | 通过逐条文档绕开，单 follower 占用 ~200B |
| 缓存 | X / GitHub / IG / TikTok / YouTube profile 各自 TTL 缓存（默认 1h），二次跑同一份名单近 100% 命中 |
| 断点续抓 | X / IG / TikTok / YouTube 按 username（YouTube 目标归一化为 handle 或 `UCxxxx`）；GitHub 按 target_username + 已写入 idx |
| 崩溃自愈 | 心跳超时 → orphan claimer 抢占；本 worker 重启 → `find_my_jobs` + `resume_interrupted_jobs` 自动接管全部平台 |
| 多 worker | `claim_job` 原子 `findOneAndUpdate` 防重复执行；`uvicorn --workers N` 即可水平扩展 |
| 实时进度 | Mongo Change Streams（replica set）→ SSE，已覆盖 X / GitHub / IG / TikTok / YouTube；不支持时自动降级轮询 |
| 可观测 | Prometheus：HTTP 延迟/状态、scrape.do/Apify 调用、job 事件、缓存命中、当前活跃 job 数（含 ins / tiktok / youtube） |

### 何时还需要继续优化
- **scrape.do token 池**：当前单 token；如需 >100 QPS 持续，应做 token 轮询
- **去重 / 全局缓存**：profile 缓存只 keyed by username，重复 job 会复用；而 followers 列表无去重，每个 job 都是独立结果集
- **每秒任务调度**：当前没有任务级 RPS 限速；如目标侧（GitHub）总额度受限，可在 http_client 里加全局 token bucket
- **任务优先级**：当前 FIFO；要支持「VIP target 插队」需要在 `claim_next_submitted_job` 加排序

## 与旧服务的关系

| 旧目录 | 新目录 | 状态 |
| --- | --- | --- |
| `crawl_Tool/scrape_x/` | `social_enrich/x/` | 模块迁入并接通统一 db/metrics（旧目录保留可独立运行） |
| `crawl_Tool/scrape_github/` | `social_enrich/github/` | 重写为异步并接入 Job 引擎（旧目录保留 CLI 用法） |
| `crawl_Tool/scrape_ins/` | `social_enrich/ins/` | 同步逻辑迁入并改写为异步 + 共享 metrics（旧目录保留 CLI 用法） |
| `crawl_Tool/scrape_TikTok/` | `social_enrich/tiktok/` | 同步逻辑迁入；scrape.do 部分通过 `asyncio.to_thread` 调度，Apify 部分全异步（旧目录保留 CLI 用法） |
| （新增，无旧目录） | `social_enrich/youtube/` | 基于 scrape.do `super=true` + YouTube `innertube` API，新写入；profile 接入统一 Job 引擎，post / posts 同步提供 |

## 故障排查

```bash
# Mongo 没起来
sudo systemctl start mongod
# 看 worker 是否拿到 job
curl http://localhost:22222/api/jobs?status=running
# 看某 job 是不是被 orphan 抢回来了
curl http://localhost:22222/api/jobs/job_xxx | jq '.owner, .heartbeat_at'
# 看 GitHub 流式 items 的实时增长
watch -n2 "curl -s 'http://localhost:22222/api/jobs/job_xxx/results?target=torvalds&limit=1' | jq .total_items"
```
