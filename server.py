"""
社媒 enrich — 统一 X (Twitter) + GitHub + Instagram + TikTok 抓取服务（FastMCP 服务器）。

Endpoints:
    MCP (for AI Agents):
        POST /mcp                              — MCP Streamable HTTP

    REST API — X (Twitter):
        POST /api/x/profiles                   — 单/小批量 profile（≤阈值同步，>阈值自动 job）
        POST /api/x/tweets                     — 用户推文
        POST /api/x/followers                  — X 粉丝列表
        POST /api/x/following                  — X 关注列表
        POST /api/x/post                       — 单条推文（tweet_id / url / username/id）
        POST /api/x/posts                      — 批量推文

    REST API — GitHub:
        POST /api/github/profile               — 单用户 profile + readme + social
        POST /api/github/repos                 — 单用户全部 repos
        POST /api/github/followers             — 单用户全部 followers
        POST /api/github/following             — 单用户全部 following

    REST API — Instagram:
        POST /api/ins/profile                  — IG 单用户画像（同步）
        POST /api/ins/profiles                 — IG profile 批量（≤阈值同步，>阈值自动 job）
        POST /api/ins/posts                    — IG 用户帖子（分页累积）
        POST /api/ins/followers                — IG 粉丝列表
        POST /api/ins/following                — IG 关注列表

    REST API — TikTok:
        POST /api/tiktok/profile               — TikTok 单用户画像（同步）
        POST /api/tiktok/profiles              — TikTok profile 批量（≤阈值同步，>阈值自动 job）
        POST /api/tiktok/posts                 — TikTok 用户帖子（含 profile）
        POST /api/tiktok/followers             — TikTok 粉丝列表
        POST /api/tiktok/following             — TikTok 关注列表

    REST API — YouTube:
        POST /api/youtube/profile              — YouTube 单频道画像（同步）
        POST /api/youtube/profiles             — YouTube profile 批量（≤阈值同步，>阈值自动 job）
        POST /api/youtube/post                 — 单条 YouTube 视频详情
        POST /api/youtube/posts                — 频道全部公开视频（默认全部，可指定 max_count）

    REST API — 统一 Job 系统（X profile + IG/TikTok/YouTube profile + GitHub 4 任务）:
        POST /api/jobs                         — 强制创建异步 job
                                                  body: {platform, task_type, targets, ...}
        GET  /api/jobs                         — 列出所有 job（可按 platform/status 过滤）
        GET  /api/jobs/{id}                    — 查 job 状态/进度
        GET  /api/jobs/{id}/results            — 分页结果
                                                  GitHub list 任务追加 ?target=username 拉条目
        GET  /api/jobs/{id}/stream             — SSE 实时推送
        POST /api/jobs/{id}/cancel             — 取消 job

    Operations:
        GET  /health                           — 健康检查（含 Mongo 状态）
        GET  /metrics                          — Prometheus 指标

Run:
    python server.py
    # 多 worker 部署:
    uvicorn server:app --host 0.0.0.0 --port 22222 --workers 4
"""

import asyncio
import json
import logging
import os
import sys
import time
from contextlib import asynccontextmanager, suppress
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, AsyncIterator, Awaitable, Callable, Dict, List, Optional

from dotenv import load_dotenv

_PROJECT_ROOT = Path(__file__).resolve().parent
load_dotenv(_PROJECT_ROOT / ".env")

# 让子包能用 `import db` `import metrics` / `from _utils import ...`
sys.path.insert(0, str(_PROJECT_ROOT))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("social_enrich")

from fastmcp import FastMCP
from starlette.middleware.cors import CORSMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse, Response, StreamingResponse
from starlette.types import ASGIApp, Receive, Scope, Send

import db
import metrics
import apify_runner
import profile_jobs
from _utils import clean_username, clean_username_list
from x.scrape_profile import (
    get_profiles as x_get_profiles,
    submit_job as x_submit_profile_job,
    cancel_job as x_cancel_profile_job,
    resume_interrupted_jobs as x_resume_jobs,
    claim_and_run_if_x_profile,
    ASYNC_JOB_THRESHOLD as X_ASYNC_JOB_THRESHOLD,
)
from x.scrape_tweets import get_latest_tweets as x_get_tweets
from x import follower_jobs as x_follower_jobs
from x import follower_state as x_follower_state
from x.scrape_followers_following import (
    get_followers as x_get_followers,
    get_following as x_get_following,
)
from x.scrape_post import (
    get_post as x_get_post,
    get_posts as x_get_posts,
)

from ins.scrape_profile import get_profile as ins_get_profile
from ins.scrape_posts import get_posts as ins_get_posts
from ins.scrape_followers_following import (
    get_followers as ins_get_followers,
    get_following as ins_get_following,
)
from tiktok.scrape_profile import get_profile as tiktok_get_profile
from tiktok.scrape_posts import get_posts as tiktok_get_posts
from tiktok.scrape_followers_following import (
    get_followers as tiktok_get_followers,
    get_following as tiktok_get_following,
)
from youtube.scrape_profile import get_profile as youtube_get_profile
from youtube.scrape_post import (
    get_post as youtube_get_post,
    get_posts as youtube_get_posts_batch,
)
from youtube.scrape_posts import get_posts as youtube_get_channel_posts
from youtube._client import normalize_channel_token as youtube_normalize_channel
from github.jobs import (
    submit_job as gh_submit_job,
    cancel_job as gh_cancel_job,
    resume_interrupted_jobs as gh_resume_jobs,
    claim_and_run_if_github,
    ASYNC_JOB_THRESHOLD as GH_ASYNC_JOB_THRESHOLD,
    VALID_TASKS as GH_VALID_TASKS,
)
from github.scrape_profile import get_profile as gh_get_profile
from github.scrape_repos import get_repos as gh_get_repos
from github.scrape_followers import get_followers as gh_get_followers
from github.scrape_following import get_following as gh_get_following

SERVER_API_KEY = os.getenv("SOCIAL_ENRICH_API_KEY", "")
TOOL_TIMEOUT = int(os.getenv("SOCIAL_ENRICH_TOOL_TIMEOUT", "600"))
ORPHAN_SCAN_INTERVAL = int(os.getenv("ORPHAN_SCAN_INTERVAL", "30"))
METRICS_PUBLIC = os.getenv("METRICS_PUBLIC", "false").lower() in ("1", "true", "yes")


def _check_auth(request: Request) -> bool:
    if not SERVER_API_KEY:
        return True
    auth = request.headers.get("authorization", "")
    return auth == f"Bearer {SERVER_API_KEY}"


# 三个子包的 apify_client 现在都 re-export 自顶层 apify_runner，
# 注册一次即可对所有平台生效（保留旧的多次注册兼容性也无副作用）。
apify_runner.set_metrics_hook(metrics.record_apify_call)
metrics.init_metrics()

# 把 IG / TikTok / YouTube 的 profile scraper 注册到通用 profile job 引擎
profile_jobs.register_scraper("ins", ins_get_profile)
profile_jobs.register_scraper("tiktok", tiktok_get_profile)
profile_jobs.register_scraper("youtube", youtube_get_profile)

PROFILE_JOB_ASYNC_THRESHOLD = profile_jobs.ASYNC_JOB_THRESHOLD
PROFILE_JOB_DEFAULT_CONCURRENCY = profile_jobs.DEFAULT_CONCURRENCY


# ───────────────── Job 引擎注册表 ─────────────────

# 每项: (name, claim_fn)。claim_fn(job_doc) -> bool（claim 并启动则 True）。
JobClaimer = Callable[[dict], Awaitable[bool]]
JOB_ENGINES: list[tuple[str, JobClaimer]] = [
    ("x_profile", claim_and_run_if_x_profile),
    ("github", claim_and_run_if_github),
    ("profile_jobs", profile_jobs.claim_and_run_if_profile),
]


async def _route_to_engine(job: dict, source: str) -> bool:
    """按注册顺序把 job 派发给可处理它的引擎。"""
    for name, claim_fn in JOB_ENGINES:
        if await claim_fn(job):
            return True
    logger.warning(
        "no engine for %s job %s (platform=%s task=%s)",
        source, job["_id"], job.get("platform"), job.get("task_type"),
    )
    return False


# ───────────────── Lifespan ─────────────────

_orphan_task: Optional[asyncio.Task] = None


async def _orphan_loop(interval: int) -> None:
    """统一的 orphan claimer：扫到 orphan/submitted 的 job 后按 platform 路由到对应引擎。"""
    while True:
        try:
            orphan = await db.claim_orphaned_job()
            if orphan:
                logger.warning(
                    "claimed orphaned job: %s platform=%s task=%s prev_owner=%s",
                    orphan["_id"], orphan.get("platform"),
                    orphan.get("task_type"), orphan.get("owner"),
                )
                await _route_to_engine(orphan, "orphan")
                continue

            new_job = await db.claim_next_submitted_job()
            if new_job:
                logger.info(
                    "claimed submitted job: %s platform=%s task=%s",
                    new_job["_id"], new_job.get("platform"), new_job.get("task_type"),
                )
                await _route_to_engine(new_job, "submitted")
                continue

            await asyncio.sleep(interval)
        except asyncio.CancelledError:
            return
        except Exception as e:
            logger.error("orphan_loop error: %s", e)
            await asyncio.sleep(interval)


@asynccontextmanager
async def app_lifespan(server: "FastMCP") -> AsyncIterator[None]:
    global _orphan_task

    # ─────────── A. MongoDB-依赖部分（可选，挂了不影响 X batch） ───────────
    # 这一块依赖外部 MongoDB（公司共享实例）。如果 MongoDB 抽风，**绝不能**
    # 让它阻塞下面 X follower batch 的 SQLite-only auto-resume，否则 5 天
    # 大跑期间 service 任何一次重启都会把 running batch job 卡死。
    mongo_ok = False
    try:
        await db.init_db()
        mongo_ok = True
    except Exception as e:
        logger.error("MongoDB init failed (non-fatal, IG/TikTok/Github features "
                     "will be unavailable but X follower batch is unaffected): %s", e)

    if mongo_ok:
        try:
            x_resumed = await x_resume_jobs()
            gh_resumed = await gh_resume_jobs()
            social_resumed = await profile_jobs.resume_interrupted_jobs()
            if x_resumed or gh_resumed or social_resumed:
                logger.info(
                    "resumed %d X profile job(s) + %d GitHub job(s) + %d "
                    "IG/TikTok profile job(s) on startup",
                    x_resumed, gh_resumed, social_resumed,
                )
        except Exception as e:
            logger.error("Mongo-backed job resume failed (non-fatal): %s", e)

        try:
            _orphan_task = asyncio.create_task(_orphan_loop(ORPHAN_SCAN_INTERVAL))
        except Exception as e:
            logger.error("orphan loop start failed (non-fatal): %s", e)

    # ─────────── B. X follower batch 部分（SQLite-only，必跑） ───────────
    # 服务被 OOM/kill/重启后，SQLite 里 job 仍是 running，但 _x_batch_runners
    # 内存表已丢；不复活的话 task 会无限卡 180s 后才被孤儿 reclaim，且新进来
    # 的 worker 也没人启动。这块**只依赖 SQLite + NAS**，与 MongoDB 完全隔离。
    x_batch_resumed = 0
    try:
        x_batch_resumed = await _resume_running_x_batch_jobs()
    except Exception as e:
        logger.error("x_batch resume FAILED: %s", e, exc_info=True)

    logger.info(
        "social_enrich startup done; worker_id=%s; mongo=%s; orphan_interval=%ds; "
        "x_batch_resumed=%d",
        db.WORKER_ID, "ok" if mongo_ok else "DOWN",
        ORPHAN_SCAN_INTERVAL, x_batch_resumed,
    )

    try:
        yield
    finally:
        if _orphan_task and not _orphan_task.done():
            _orphan_task.cancel()
            try:
                await _orphan_task
            except (asyncio.CancelledError, Exception):
                pass
        try:
            await apify_runner.aclose()
        except Exception:
            pass
        try:
            await db.close_db()
        except Exception:
            pass


mcp = FastMCP("social-enrich", lifespan=app_lifespan)


# ═════════════════════════════════════════════════════════════════════
#                  Health & Metrics
# ═════════════════════════════════════════════════════════════════════


@mcp.custom_route("/health", methods=["GET"])
async def health_check(request: Request):
    db_status = "unknown"
    try:
        d = db.get_db()
        await d.command("ping")
        db_status = "ok"
    except Exception as e:
        db_status = f"error: {e}"
    return JSONResponse({
        "status": "healthy",
        "service": "social-enrich",
        "worker_id": db.WORKER_ID,
        "mongodb": db_status,
        "endpoints": {
            "mcp": "/mcp",
            "x": [
                "/api/x/profiles", "/api/x/tweets",
                "/api/x/followers", "/api/x/following",
                "/api/x/post", "/api/x/posts",
            ],
            "x_followers_batch": [
                "POST /api/x/followers/batch",
                "GET  /api/x/followers/batch/{job_id}",
                "GET  /api/x/followers/batch/{job_id}/tasks",
                "GET  /api/x/followers/batch/{job_id}/summary",
                "GET  /api/x/followers/batch/{job_id}/stream",
                "POST /api/x/followers/batch/{job_id}/cancel",
                "POST /api/x/followers/batch/{job_id}/resume",
                "GET  /api/x/followers/batches",
            ],
            "github": [
                "/api/github/profile", "/api/github/repos",
                "/api/github/followers", "/api/github/following",
            ],
            "ins": [
                "/api/ins/profile", "/api/ins/profiles",
                "/api/ins/posts",
                "/api/ins/followers", "/api/ins/following",
            ],
            "tiktok": [
                "/api/tiktok/profile", "/api/tiktok/profiles",
                "/api/tiktok/posts",
                "/api/tiktok/followers", "/api/tiktok/following",
            ],
            "youtube": [
                "/api/youtube/profile", "/api/youtube/profiles",
                "/api/youtube/post", "/api/youtube/posts",
            ],
            "jobs": [
                "/api/jobs (POST/GET)",
                "/api/jobs/{id}",
                "/api/jobs/{id}/results",
                "/api/jobs/{id}/stream",
                "/api/jobs/{id}/cancel",
            ],
            "ops": ["/health", "/metrics"],
        },
    })


@mcp.custom_route("/metrics", methods=["GET"])
async def metrics_endpoint(request: Request):
    body, ctype = metrics.render_metrics()
    return Response(content=body, media_type=ctype)


# ═════════════════════════════════════════════════════════════════════
#                  MCP Tools (for AI Agents)
# ═════════════════════════════════════════════════════════════════════


# ─── X tools ───

@mcp.tool
async def get_x_profiles(usernames: list[str], concurrency: int = 50) -> dict:
    """Fetch one or more X (Twitter) user profiles.
    For small batches (≤threshold) returns directly; larger batches submit async job.
    """
    usernames = clean_username_list(usernames)
    if len(usernames) <= X_ASYNC_JOB_THRESHOLD:
        batch_timeout = max(60, len(usernames) * 10)
        return await asyncio.wait_for(
            x_get_profiles(usernames, concurrency=concurrency),
            timeout=batch_timeout,
        )
    job_id = await x_submit_profile_job(usernames, concurrency=concurrency)
    return {"job_id": job_id, "total": len(usernames), "message": "async job submitted"}


@mcp.tool
async def get_x_tweets(username: str, max_results: int = 0) -> dict:
    """Get an X (Twitter) user's latest tweets (max_results=0 means all)."""
    return await asyncio.wait_for(
        x_get_tweets(clean_username(username), max_results),
        timeout=TOOL_TIMEOUT,
    )


@mcp.tool
async def get_x_followers(username: str, max_count: int = 0) -> dict:
    """Get an X (Twitter) user's followers (max_count=0 means all)."""
    return await asyncio.wait_for(
        x_get_followers(clean_username(username), max_count),
        timeout=TOOL_TIMEOUT,
    )


@mcp.tool
async def get_x_following(username: str, max_count: int = 0) -> dict:
    """Get accounts an X (Twitter) user is following (max_count=0 means all)."""
    return await asyncio.wait_for(
        x_get_following(clean_username(username), max_count),
        timeout=TOOL_TIMEOUT,
    )


@mcp.tool
async def get_x_post(tweet_input: str) -> dict:
    """Fetch a single X (Twitter) post.

    Args:
        tweet_input: tweet_id, full URL (https://x.com/.../status/...),
                     or 'username/tweet_id'.
    """
    return await asyncio.wait_for(x_get_post(tweet_input), timeout=TOOL_TIMEOUT)


@mcp.tool
async def get_x_posts(tweet_inputs: list[str], concurrency: int = 0) -> dict:
    """Fetch multiple X (Twitter) posts concurrently.

    Args:
        tweet_inputs: List of tweet_ids / URLs / 'username/id' tokens.
        concurrency: Worker pool size (0 = default).
    """
    return await asyncio.wait_for(
        x_get_posts(tweet_inputs, concurrency=concurrency),
        timeout=TOOL_TIMEOUT,
    )


# ─── Instagram tools ───

@mcp.tool
async def get_ins_profile(username: str) -> dict:
    """Fetch an Instagram user's profile."""
    return await asyncio.wait_for(
        ins_get_profile(clean_username(username)),
        timeout=TOOL_TIMEOUT,
    )


@mcp.tool
async def get_ins_profiles(usernames: list[str], concurrency: int = 0) -> dict:
    """Fetch one or many Instagram profiles.

    For small batches (≤PROFILE_JOB_ASYNC_THRESHOLD) returns directly;
    larger batches submit an async job (use get_social_enrich_job_status).
    """
    usernames = clean_username_list(usernames)
    if not usernames:
        return {"error": "usernames is empty"}
    if len(usernames) <= PROFILE_JOB_ASYNC_THRESHOLD:
        sem = asyncio.Semaphore(concurrency or PROFILE_JOB_DEFAULT_CONCURRENCY)

        async def _one(u: str) -> dict:
            async with sem:
                return await ins_get_profile(u)

        timeout = max(60, len(usernames) * 10)
        results = await asyncio.wait_for(
            asyncio.gather(*[_one(u) for u in usernames]), timeout=timeout,
        )
        return {"platform": "ins", "total": len(usernames), "results": results}
    job_id = await profile_jobs.submit_job("ins", usernames, concurrency=concurrency)
    return {
        "job_id": job_id, "platform": "ins", "task_type": "profile",
        "total": len(usernames), "message": "async job submitted",
    }


@mcp.tool
async def get_ins_posts(username: str, max_count: int = 0) -> dict:
    """Fetch an Instagram user's posts (max_count=0 means all)."""
    return await asyncio.wait_for(
        ins_get_posts(clean_username(username), max_count=max_count),
        timeout=TOOL_TIMEOUT,
    )


@mcp.tool
async def get_ins_followers(username: str, max_count: int = 0) -> dict:
    """Fetch an Instagram user's followers (max_count=0 means all)."""
    return await asyncio.wait_for(
        ins_get_followers(clean_username(username), max_count=max_count),
        timeout=TOOL_TIMEOUT,
    )


@mcp.tool
async def get_ins_following(username: str, max_count: int = 0) -> dict:
    """Fetch accounts an Instagram user is following (max_count=0 means all)."""
    return await asyncio.wait_for(
        ins_get_following(clean_username(username), max_count=max_count),
        timeout=TOOL_TIMEOUT,
    )


# ─── TikTok tools ───

@mcp.tool
async def get_tiktok_profile(username: str) -> dict:
    """Fetch a TikTok user's profile (followers, video stats, bio link)."""
    return await asyncio.wait_for(
        tiktok_get_profile(clean_username(username)),
        timeout=TOOL_TIMEOUT,
    )


@mcp.tool
async def get_tiktok_profiles(usernames: list[str], concurrency: int = 0) -> dict:
    """Fetch one or many TikTok profiles.

    For small batches (≤PROFILE_JOB_ASYNC_THRESHOLD) returns directly;
    larger batches submit an async job.
    """
    usernames = clean_username_list(usernames)
    if not usernames:
        return {"error": "usernames is empty"}
    if len(usernames) <= PROFILE_JOB_ASYNC_THRESHOLD:
        sem = asyncio.Semaphore(concurrency or PROFILE_JOB_DEFAULT_CONCURRENCY)

        async def _one(u: str) -> dict:
            async with sem:
                return await tiktok_get_profile(u)

        timeout = max(60, len(usernames) * 10)
        results = await asyncio.wait_for(
            asyncio.gather(*[_one(u) for u in usernames]), timeout=timeout,
        )
        return {"platform": "tiktok", "total": len(usernames), "results": results}
    job_id = await profile_jobs.submit_job("tiktok", usernames, concurrency=concurrency)
    return {
        "job_id": job_id, "platform": "tiktok", "task_type": "profile",
        "total": len(usernames), "message": "async job submitted",
    }


@mcp.tool
async def get_tiktok_posts(
    username: str,
    max_count: int = 0,
    proxy_pool: str = "premium",
) -> dict:
    """Fetch a TikTok user's posts (max_count=0 means all up to ~1200).

    Args:
        username: TikTok username (no @).
        max_count: Max posts to fetch (0 = all).
        proxy_pool: 'premium' (residential, 25 credits) or 'standard' (datacenter, 5 credits).
    """
    return await asyncio.wait_for(
        tiktok_get_posts(
            clean_username(username),
            max_count=max_count, proxy_pool=proxy_pool,
        ),
        timeout=TOOL_TIMEOUT,
    )


@mcp.tool
async def get_tiktok_followers(username: str, max_count: int = 0) -> dict:
    """Fetch a TikTok user's followers (max_count=0 means all)."""
    return await asyncio.wait_for(
        tiktok_get_followers(clean_username(username), max_count=max_count),
        timeout=TOOL_TIMEOUT,
    )


@mcp.tool
async def get_tiktok_following(username: str, max_count: int = 0) -> dict:
    """Fetch accounts a TikTok user is following (max_count=0 means all)."""
    return await asyncio.wait_for(
        tiktok_get_following(clean_username(username), max_count=max_count),
        timeout=TOOL_TIMEOUT,
    )


# ─── YouTube tools ───

def _clean_youtube_target(val: object) -> str:
    """把 YouTube 用户输入 (handle / @handle / URL / UC... channel id) 归一化为
    内部 handle / channel_id；非法返回空串。"""
    tok = youtube_normalize_channel(val) if isinstance(val, str) else None
    return tok or ""


def _clean_youtube_target_list(values):
    out = []
    for v in values:
        t = _clean_youtube_target(v)
        if t and t not in out:
            out.append(t)
    return out


@mcp.tool
async def get_youtube_profile(username: str) -> dict:
    """Fetch a YouTube channel's profile (name, handle, subscribers, banner, etc.).

    Args:
        username: @handle, plain handle, UC... channel id, or full channel URL.
    """
    target = _clean_youtube_target(username)
    if not target:
        return {"error": f"invalid YouTube channel input: {username!r}"}
    return await asyncio.wait_for(
        youtube_get_profile(target),
        timeout=TOOL_TIMEOUT,
    )


@mcp.tool
async def get_youtube_profiles(usernames: list[str], concurrency: int = 0) -> dict:
    """Fetch one or many YouTube channel profiles.

    Small batches return directly; larger batches auto-submit an async job.
    """
    targets = _clean_youtube_target_list(usernames)
    if not targets:
        return {"error": "usernames is empty or invalid"}
    if len(targets) <= PROFILE_JOB_ASYNC_THRESHOLD:
        sem = asyncio.Semaphore(concurrency or PROFILE_JOB_DEFAULT_CONCURRENCY)

        async def _one(u: str) -> dict:
            async with sem:
                return await youtube_get_profile(u)

        timeout = max(60, len(targets) * 20)
        results = await asyncio.wait_for(
            asyncio.gather(*[_one(u) for u in targets]), timeout=timeout,
        )
        return {"platform": "youtube", "total": len(targets), "results": results}
    job_id = await profile_jobs.submit_job("youtube", targets, concurrency=concurrency)
    return {
        "job_id": job_id, "platform": "youtube", "task_type": "profile",
        "total": len(targets), "message": "async job submitted",
    }


@mcp.tool
async def get_youtube_post(video: str) -> dict:
    """Fetch a single YouTube video.

    Args:
        video: 11-char video id, watch URL, or youtu.be short link.
    """
    return await asyncio.wait_for(
        youtube_get_post(video),
        timeout=TOOL_TIMEOUT,
    )


@mcp.tool
async def get_youtube_posts_batch(videos: list[str], concurrency: int = 0) -> dict:
    """Fetch multiple YouTube videos concurrently."""
    videos = [v for v in (videos or []) if isinstance(v, str) and v.strip()]
    if not videos:
        return {"error": "videos is empty"}
    return await asyncio.wait_for(
        youtube_get_posts_batch(videos, concurrency=concurrency),
        timeout=TOOL_TIMEOUT,
    )


@mcp.tool
async def get_youtube_posts(
    username: str,
    max_count: int = 0,
    max_pages: int = 0,
) -> dict:
    """Fetch a YouTube channel's public videos, paginated.

    Args:
        username: @handle, plain handle, UC... channel id, or channel URL.
        max_count: Max videos to return (0 = all).
        max_pages: Max pages to fetch (0 = safe default; each page ≈ 30 videos).
    """
    target = _clean_youtube_target(username)
    if not target:
        return {"error": f"invalid YouTube channel input: {username!r}"}
    return await asyncio.wait_for(
        youtube_get_channel_posts(target, max_count=max_count, max_pages=max_pages),
        timeout=TOOL_TIMEOUT,
    )


# ─── GitHub tools ───

@mcp.tool
async def get_github_profile(username: str) -> dict:
    """Fetch a GitHub user's profile (bio, blog, README, social accounts)."""
    return await asyncio.wait_for(
        gh_get_profile(clean_username(username)),
        timeout=TOOL_TIMEOUT,
    )


@mcp.tool
async def get_github_repos(
    username: str, max_count: int = 0, include_forks: bool = False,
) -> dict:
    """Fetch all source repos of a GitHub user (sorted by updated)."""
    return await asyncio.wait_for(
        gh_get_repos(
            clean_username(username),
            max_count=max_count, include_forks=include_forks,
        ),
        timeout=TOOL_TIMEOUT,
    )


@mcp.tool
async def get_github_followers(username: str, max_count: int = 0) -> dict:
    """Fetch all followers of a GitHub user (max_count=0 means all)."""
    return await asyncio.wait_for(
        gh_get_followers(clean_username(username), max_count=max_count),
        timeout=TOOL_TIMEOUT,
    )


@mcp.tool
async def get_github_following(username: str, max_count: int = 0) -> dict:
    """Fetch all accounts a GitHub user is following (max_count=0 means all)."""
    return await asyncio.wait_for(
        gh_get_following(clean_username(username), max_count=max_count),
        timeout=TOOL_TIMEOUT,
    )


@mcp.tool
async def submit_social_enrich_job(
    platform: str,
    task_type: str,
    targets: list[str],
    concurrency: int = 0,
    max_count: int = 0,
    include_forks: bool = False,
) -> dict:
    """Submit an async job for X / GitHub / Instagram / TikTok / YouTube bulk scraping.

    Args:
        platform: 'x' | 'github' | 'ins' | 'tiktok' | 'youtube'.
        task_type:
            x → 'profile' (only)
            github → 'profile' | 'repos' | 'followers' | 'following'
            ins → 'profile'
            tiktok → 'profile'
            youtube → 'profile'
        targets: List of usernames (for youtube: handles, channel ids, or URLs).
        concurrency: Worker concurrency (default per platform).
        max_count: For github list tasks, cap items per target (0=all).
        include_forks: For github repos task, include forks.
    """
    if platform == "youtube":
        targets = _clean_youtube_target_list(targets)
    else:
        targets = clean_username_list(targets)
    if not targets:
        return {"error": "targets is empty"}
    if platform == "x":
        if task_type != "profile":
            return {"error": f"X platform only supports task_type='profile' (got '{task_type}')"}
        job_id = await x_submit_profile_job(targets, concurrency=concurrency or 50)
    elif platform == "github":
        if task_type not in GH_VALID_TASKS:
            return {"error": f"github task_type must be one of {GH_VALID_TASKS}"}
        job_id = await gh_submit_job(
            targets, task_type,
            concurrency=concurrency,
            max_count=max_count,
            include_forks=include_forks,
        )
    elif platform in profile_jobs.supported_platforms():
        if task_type != "profile":
            return {"error": f"{platform} only supports task_type='profile' (got '{task_type}')"}
        job_id = await profile_jobs.submit_job(platform, targets, concurrency=concurrency)
    else:
        return {"error": f"unknown platform: {platform}"}
    return {"job_id": job_id, "platform": platform, "task_type": task_type, "total": len(targets)}


@mcp.tool
async def get_social_enrich_job_status(job_id: str) -> dict:
    """Check status/progress of any social_enrich job."""
    job = await db.get_job(job_id)
    if not job:
        return {"error": f"job {job_id} not found"}
    return _serialize_job(job)


# ═════════════════════════════════════════════════════════════════════
#                       REST helpers
# ═════════════════════════════════════════════════════════════════════


async def _parse_body(request: Request) -> dict:
    try:
        return await request.json()
    except Exception:
        return {}


def _extract_username(body: dict) -> str:
    return clean_username(body.get("username", ""))


def _serialize_job(job: dict) -> dict:
    job = dict(job)
    job["_id"] = str(job.get("_id", ""))
    for k in ("created_at", "started_at", "completed_at", "heartbeat_at"):
        if isinstance(job.get(k), datetime):
            job[k] = job[k].isoformat()
    job.pop("targets", None)
    job.pop("usernames", None)  # legacy
    return job


async def _async_simple(fn, *args, endpoint: str, method: str = "POST"):
    """通用包装：超时 + 异常 → 标准 JSON 响应 + 指标。"""
    t = metrics.TimedHTTP(endpoint, method)
    with t:
        try:
            result = await asyncio.wait_for(fn(*args), timeout=TOOL_TIMEOUT)
            t.set_status(200)
            return JSONResponse(result)
        except asyncio.TimeoutError:
            t.set_status(504)
            return JSONResponse({"error": "timeout"}, status_code=504)
        except Exception as e:
            t.set_status(500)
            logger.exception("endpoint %s error", endpoint)
            return JSONResponse({"error": str(e)}, status_code=500)


def _make_username_endpoint(
    fn: Callable[..., Awaitable[dict]],
    endpoint: str,
    *,
    pass_max_count: bool = True,
    extra_kwargs: Optional[Callable[[dict], dict]] = None,
):
    """工厂：生成「单 username + 可选 max_count + extra_kwargs」的 POST handler。

    - ``fn`` 用 keyword 接收 ``max_count`` 与 extra_kwargs（与现有 scraper 一致）。
    - ``extra_kwargs(body)`` 可在 handler 中按需提取额外的 body 字段。
    """

    async def handler(request: Request):
        body = await _parse_body(request)
        username = _extract_username(body)
        if not username:
            return JSONResponse({"error": "username is required"}, status_code=400)
        kwargs: dict[str, Any] = {}
        if pass_max_count:
            kwargs["max_count"] = int(body.get("max_count", 0) or 0)
        if extra_kwargs is not None:
            kwargs.update(extra_kwargs(body))
        return await _async_simple(
            lambda: fn(username, **kwargs),
            endpoint=endpoint,
        )

    handler.__name__ = f"api_{endpoint.strip('/').replace('/', '_')}"
    return handler


def _register_post(path: str, handler) -> None:
    """注册 POST 路由到 mcp 实例（避免每个端点都写 @mcp.custom_route）。"""
    mcp.custom_route(path, methods=["POST"])(handler)


# ═════════════════════════════════════════════════════════════════════
#                     REST API — X (Twitter)
# ═════════════════════════════════════════════════════════════════════


@mcp.custom_route("/api/x/profiles", methods=["POST"])
async def api_x_profiles(request: Request):
    """POST /api/x/profiles
    Body: {"usernames": [...], "concurrency": 50}
      or: {"username": "user1"}
    ≤阈值同步返回，>阈值自动转 job。
    """
    t = metrics.TimedHTTP("/api/x/profiles", "POST")
    with t:
        body = await _parse_body(request)
        usernames = body.get("usernames", [])
        if not usernames:
            single = _extract_username(body)
            if single:
                usernames = [single]
        if not isinstance(usernames, list) or not usernames:
            t.set_status(400)
            return JSONResponse({"error": "usernames (list) or username (str) required"}, status_code=400)
        usernames = clean_username_list(usernames)
        if not usernames:
            t.set_status(400)
            return JSONResponse({"error": "usernames list is empty"}, status_code=400)

        concurrency = body.get("concurrency", 50)

        if len(usernames) <= X_ASYNC_JOB_THRESHOLD:
            batch_timeout = max(60, len(usernames) * 10)
            try:
                result = await asyncio.wait_for(
                    x_get_profiles(usernames, concurrency=concurrency),
                    timeout=batch_timeout,
                )
                t.set_status(200)
                return JSONResponse(result)
            except asyncio.TimeoutError:
                t.set_status(504)
                return JSONResponse({"error": "timeout"}, status_code=504)
            except Exception as e:
                t.set_status(500)
                return JSONResponse({"error": str(e)}, status_code=500)

        try:
            job_id = await x_submit_profile_job(usernames, concurrency=concurrency)
            t.set_status(202)
            return JSONResponse({
                "job_id": job_id,
                "platform": "x",
                "task_type": "profile",
                "total": len(set(usernames)),
                "message": "async job submitted; query /api/jobs/{id}",
            }, status_code=202)
        except Exception as e:
            t.set_status(500)
            return JSONResponse({"error": str(e)}, status_code=500)


# /api/x/tweets 走 max_results（不是 max_count），单独写一个
@mcp.custom_route("/api/x/tweets", methods=["POST"])
async def api_x_tweets(request: Request):
    body = await _parse_body(request)
    username = _extract_username(body)
    if not username:
        return JSONResponse({"error": "username is required"}, status_code=400)
    max_results = int(body.get("max_results", 0) or 0)
    return await _async_simple(
        lambda: x_get_tweets(username, max_results),
        endpoint="/api/x/tweets",
    )


# x_get_followers / x_get_following 用位置参数，封装成关键字版本
async def _x_followers_kw(username: str, *, max_count: int = 0) -> dict:
    return await x_get_followers(username, max_count)


async def _x_following_kw(username: str, *, max_count: int = 0) -> dict:
    return await x_get_following(username, max_count)


_register_post("/api/x/followers", _make_username_endpoint(_x_followers_kw, "/api/x/followers"))
_register_post("/api/x/following", _make_username_endpoint(_x_following_kw, "/api/x/following"))


# ─────────────────────────────────────────────────────────────────────
#  X followers — 大体量批量抓取（job 系统）
#  数据落 /data/wx_share/x_followers/{username}.ndjson.gz
#  状态落 /data/wx_share/x_followers/_meta/state.db (SQLite，不进 mongo)
# ─────────────────────────────────────────────────────────────────────

_X_FOLLOWERS_DATA_ROOT = os.getenv(
    "X_FOLLOWERS_DATA_ROOT", "/data/wx_share/x_followers",
)
_X_FOLLOWERS_DEFAULT_BUDGET: Optional[float] = (
    float(os.getenv("APIFY_PER_RUN_BUDGET_USD", "0") or "0") or None
)
# 已运行的 batch jobs 内存表（job_id -> asyncio.Task），用于查询/取消
#
# **重要**：本表是**进程内**字典，跨 uvicorn worker 不可见。为避免
#   - resume 跑到不同 worker 时双开 worker pool（两倍并发烧钱）
#   - cancel 跑到不同 worker 时无法停掉真在干活的 worker pool
# 部署 X follower batch 流水线时**必须** ``--workers 1``（单 uvicorn worker）。
# 这一约束在启动脚本和文档里明示。
_x_batch_runners: Dict[str, asyncio.Task] = {}


def _on_batch_runner_done(job_id: str) -> Callable[[asyncio.Task], None]:
    """run_job task 完成回调：异常不静默 + 把异常落到 job.error_msg + dict 清理。

    asyncio 默认对 unawaited Task 异常只打 warning 到 stderr；本回调让异常
    显式入库，5 天无人值守期间 client 端轮询能看到 ``status=failed`` + 原因。
    """
    def _cb(task: asyncio.Task) -> None:
        try:
            exc = task.exception()
        except asyncio.CancelledError:
            logger.info("x_followers batch runner cancelled job=%s", job_id)
            with suppress(Exception):
                # 已 cancelled 状态优先保留，否则置为 cancelled
                cur = x_follower_state.get_job(job_id) or {}
                if cur.get("status") not in ("cancelled", "done"):
                    x_follower_state.update_job_status(job_id, "cancelled")
            _x_batch_runners.pop(job_id, None)
            return
        except Exception as e:
            logger.error("error reading runner exception job=%s: %s", job_id, e)
            _x_batch_runners.pop(job_id, None)
            return
        if exc is not None:
            logger.exception(
                "x_followers batch runner CRASHED job=%s: %s", job_id, exc,
                exc_info=exc,
            )
            with suppress(Exception):
                x_follower_state.update_job_status(
                    job_id, "failed",
                    error_msg=f"runner crashed: {type(exc).__name__}: {exc}",
                )
        else:
            logger.info("x_followers batch runner finished job=%s", job_id)
        _x_batch_runners.pop(job_id, None)
    return _cb


def _spawn_batch_runner(
    job_id: str, *, concurrency: int, data_root: str,
    budget_usd: Optional[float],
) -> asyncio.Task:
    """统一 spawn ``run_job`` task，绑定 done callback。"""
    runner = asyncio.create_task(
        x_follower_jobs.run_job(
            job_id, concurrency=concurrency, data_root=data_root,
            budget_usd=budget_usd,
        ),
        name=f"x-batch-{job_id}",
    )
    runner.add_done_callback(_on_batch_runner_done(job_id))
    _x_batch_runners[job_id] = runner
    return runner


async def _resume_running_x_batch_jobs() -> int:
    """服务启动时扫 ``jobs.status='running'``，复活 worker pool。

    步骤：
      1. ``init_state`` 默认数据根，确保 SQLite 已开
      2. ``list_running_jobs`` 拿 running 列表
      3. 逐个 reset stale active task → pending（避免 180s 孤儿真空期）
      4. spawn ``run_job`` task（绑定 done callback）

    若在多 ``out_dir`` 并存的情况下，每个 job 自带 ``out_dir``，按其各自的
    SQLite 重新 init_state（``init_state`` 全局只指向最后一个 root，但写入仍
    走 thread-local connection；本系统下只有一个 root，单 root 用足够）。
    """
    try:
        x_follower_state.init_state(_X_FOLLOWERS_DATA_ROOT)
    except Exception as e:
        logger.warning("x_follower_state.init_state failed on startup: %s", e)
        return 0

    try:
        running = x_follower_state.list_running_jobs()
    except Exception as e:
        logger.warning("list_running_jobs failed on startup: %s", e)
        return 0

    resumed = 0
    for job in running:
        job_id = job["job_id"]
        out_dir = job.get("out_dir") or _X_FOLLOWERS_DATA_ROOT
        try:
            x_follower_state.init_state(out_dir)
            reset_n = x_follower_state.reset_running_to_pending(job_id)
            _spawn_batch_runner(
                job_id,
                concurrency=int(job.get("concurrency") or 5),
                data_root=out_dir,
                budget_usd=job.get("budget_usd"),
            )
            logger.info(
                "auto-resumed x_followers batch job=%s reset_active=%d",
                job_id, reset_n,
            )
            resumed += 1
        except Exception as e:
            logger.error("failed to resume x_followers batch job=%s: %s", job_id, e)
    return resumed


def _normalize_x_followers_targets(raw: Any) -> List[Dict[str, Any]]:
    """把 ``targets`` 字段标准化成 ``[{username, max_count?, subdir?}, ...]``。

    支持输入：
      - ``["a","b"]`` —— 只 username
      - ``[{"username":"a","max_count":50000}, ...]`` —— 带 max_count
      - ``[{"username":"a","subdir":"AI_ML/Europe"}, ...]`` —— 带子目录（按 cell 分组）
      - ``[{"username":"a","subdir":["AI/ML","East Asia"]}, ...]`` —— 多段，自动拼接 + sanitize

    ``subdir`` 由 ``follower_state.create_job`` 在落库前再做一次 sanitize（防 path traversal）。
    """
    if not isinstance(raw, list):
        return []
    out: List[Dict[str, Any]] = []
    for t in raw:
        if isinstance(t, str):
            u = clean_username(t)
            if u:
                out.append({"username": u})
        elif isinstance(t, dict):
            u = clean_username(t.get("username", ""))
            if not u:
                continue
            d: Dict[str, Any] = {"username": u}
            if t.get("max_count") is not None:
                try:
                    d["max_count"] = int(t["max_count"])
                except (TypeError, ValueError):
                    pass
            sub = t.get("subdir")
            if isinstance(sub, (str, list, tuple)) and sub:
                d["subdir"] = sub
            out.append(d)
    return out


@mcp.custom_route("/api/x/followers/batch", methods=["POST"])
async def api_x_followers_batch_submit(request: Request):
    """POST /api/x/followers/batch — 提交一个大体量批量抓取任务（异步执行）。

    Body::

        {
          "targets": [
              "joeroganhq",
              {"username":"oaktree", "max_count": 50000}
          ],
          "max_count":  100000,        // 默认 max_count（target 自带覆盖）
          "concurrency": 5,            // worker 并发数
          "budget_usd": 18.0,          // per-run 预算上限（actor maxTotalChargeUsd）
          "out_dir":    "/data/wx_share/x_followers",
          "meta":       {"src": "seeds_50M_v4_minN3.csv"}
        }

    Response::

        {"job_id": "...", "targets_total": 1483, ...}
    """
    body = await _parse_body(request)
    targets = _normalize_x_followers_targets(
        body.get("targets") or body.get("usernames")
    )
    if not targets:
        return JSONResponse(
            {"error": "targets is required (list of username str or {username,max_count} obj)"},
            status_code=400,
        )

    max_count = int(body.get("max_count", 100000) or 100000)
    concurrency = max(1, int(body.get("concurrency", 5) or 5))
    budget_raw = body.get("budget_usd")
    if budget_raw is None:
        budget_usd: Optional[float] = _X_FOLLOWERS_DEFAULT_BUDGET
    else:
        try:
            budget_usd = float(budget_raw) if budget_raw else None
        except (TypeError, ValueError):
            return JSONResponse({"error": "budget_usd must be a number"}, status_code=400)

    # job-level 总预算硬上限（与 budget_usd 不同：那是 per-actor-run，这是累计总和）
    cap_raw = body.get("budget_cap_usd")
    budget_cap_usd: Optional[float] = None
    if cap_raw is not None:
        try:
            budget_cap_usd = float(cap_raw) if cap_raw else None
        except (TypeError, ValueError):
            return JSONResponse({"error": "budget_cap_usd must be a number"}, status_code=400)

    # items 里程碑列表（int 列表）。到达即触发 mentor jsonl 后台导出
    ms_raw = body.get("milestone_items") or []
    if not isinstance(ms_raw, list):
        return JSONResponse({"error": "milestone_items must be a list"}, status_code=400)
    try:
        milestone_items = sorted({int(x) for x in ms_raw if int(x) > 0})
    except (TypeError, ValueError):
        return JSONResponse({"error": "milestone_items must be list of int"}, status_code=400)

    out_dir = str(body.get("out_dir") or _X_FOLLOWERS_DATA_ROOT)
    meta_in = body.get("meta") if isinstance(body.get("meta"), dict) else {}
    # 把 budget_cap / milestones 写进 meta_json，让 worker_loop / milestone trigger 直接读
    meta: Dict[str, Any] = dict(meta_in or {})
    if budget_cap_usd is not None:
        meta["budget_cap_usd"] = budget_cap_usd
    if milestone_items:
        meta["milestone_items"] = milestone_items
        meta.setdefault("milestones_triggered", [])

    # 预创建数据目录 + 初始化 SQLite
    try:
        os.makedirs(out_dir, exist_ok=True)
    except OSError as e:
        return JSONResponse({"error": f"cannot create out_dir: {e}"}, status_code=400)
    x_follower_state.init_state(out_dir)

    job_id = x_follower_state.create_job(
        targets=targets,
        max_count=max_count,
        concurrency=concurrency,
        budget_usd=budget_usd,
        out_dir=out_dir,
        meta=meta,
    )
    _spawn_batch_runner(
        job_id, concurrency=concurrency, data_root=out_dir,
        budget_usd=budget_usd,
    )
    logger.info(
        "x_followers batch submitted job=%s targets=%d concurrency=%d "
        "budget_per_run=$%s budget_cap=$%s milestones=%s",
        job_id, len(targets), concurrency, budget_usd,
        budget_cap_usd, milestone_items,
    )
    return JSONResponse({
        "job_id": job_id,
        "targets_total": len(targets),
        "max_count": max_count,
        "concurrency": concurrency,
        "budget_usd": budget_usd,
        "budget_cap_usd": budget_cap_usd,
        "milestone_items": milestone_items,
        "out_dir": out_dir,
    })


def _runner_state(job_id: str) -> str:
    runner = _x_batch_runners.get(job_id)
    if runner is None:
        return "absent"
    if runner.done():
        return "done"
    return "running"


@mcp.custom_route("/api/x/followers/batch/{job_id}", methods=["GET"])
async def api_x_followers_batch_get(request: Request):
    """GET /api/x/followers/batch/{job_id} — 当前进度 + 成本。"""
    job_id = request.path_params["job_id"]
    job = x_follower_state.get_job(job_id)
    if not job:
        return JSONResponse({"error": "job not found"}, status_code=404)
    progress = x_follower_state.job_progress(job_id)
    return JSONResponse({
        "job": job, "progress": progress, "runner": _runner_state(job_id),
    })


@mcp.custom_route("/api/x/followers/batch/{job_id}/tasks", methods=["GET"])
async def api_x_followers_batch_tasks(request: Request):
    """GET /api/x/followers/batch/{job_id}/tasks?status=&limit= — 列详细 task。"""
    job_id = request.path_params["job_id"]
    if not x_follower_state.get_job(job_id):
        return JSONResponse({"error": "job not found"}, status_code=404)
    status = request.query_params.get("status") or None
    try:
        limit = int(request.query_params.get("limit") or 0)
    except ValueError:
        limit = 0
    tasks = x_follower_state.list_tasks(job_id, status=status, limit=limit)
    return JSONResponse({"job_id": job_id, "count": len(tasks), "tasks": tasks})


@mcp.custom_route("/api/x/followers/batch/{job_id}/summary", methods=["GET"])
async def api_x_followers_batch_summary(request: Request):
    """GET /api/x/followers/batch/{job_id}/summary — 完整对账。"""
    job_id = request.path_params["job_id"]
    s = x_follower_state.export_summary(job_id)
    if "error" in s:
        return JSONResponse(s, status_code=404)
    s["runner"] = _runner_state(job_id)
    return JSONResponse(s)


@mcp.custom_route("/api/x/followers/batch/{job_id}/stream", methods=["GET"])
async def api_x_followers_batch_stream(request: Request):
    """GET /api/x/followers/batch/{job_id}/stream — SSE 实时进度推送。

    每 2 秒推一次（仅在 progress 有变化时），完成时推一个 ``event: complete``。
    """
    job_id = request.path_params["job_id"]
    if not x_follower_state.get_job(job_id):
        return JSONResponse({"error": "job not found"}, status_code=404)

    async def event_stream():
        last: Optional[Dict[str, Any]] = None
        while True:
            try:
                if await request.is_disconnected():
                    break
            except Exception:
                pass
            progress = x_follower_state.job_progress(job_id)
            runner_st = _runner_state(job_id)
            payload = {
                "job_id": job_id,
                "progress": progress,
                "runner": runner_st,
                "ts": int(time.time()),
            }
            if payload != last:
                yield f"data: {json.dumps(payload, ensure_ascii=False)}\n\n"
                last = payload
            by = progress["by_status"]
            term = sum(
                by.get(s, 0) for s in ("done", "failed", "dead", "cancelled")
            )
            if (
                runner_st in ("done", "absent")
                and term >= progress["total"]
                and progress["total"] > 0
            ):
                yield f"event: complete\ndata: {json.dumps(payload, ensure_ascii=False)}\n\n"
                break
            await asyncio.sleep(2.0)

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )


@mcp.custom_route("/api/x/followers/batch/{job_id}/cancel", methods=["POST"])
async def api_x_followers_batch_cancel(request: Request):
    """POST /api/x/followers/batch/{job_id}/cancel — 取消（worker 停止；已完成的不动）。"""
    job_id = request.path_params["job_id"]
    if not x_follower_state.get_job(job_id):
        return JSONResponse({"error": "job not found"}, status_code=404)
    x_follower_state.update_job_status(job_id, "cancelled")
    runner = _x_batch_runners.get(job_id)
    if runner and not runner.done():
        runner.cancel()
    return JSONResponse({"job_id": job_id, "cancelled": True})


@mcp.custom_route("/api/x/followers/batch/{job_id}/resume", methods=["POST"])
async def api_x_followers_batch_resume(request: Request):
    """POST /api/x/followers/batch/{job_id}/resume — 重启 worker pool 续抓 pending/failed task。

    Body（可选）::

        {
          "budget_cap_usd": 2000.0   // 调高总预算上限（充值后续跑）
                                     // 传 0 或 null 表示移除上限（"无限"）
        }
    """
    job_id = request.path_params["job_id"]
    job = x_follower_state.get_job(job_id)
    if not job:
        return JSONResponse({"error": "job not found"}, status_code=404)
    runner = _x_batch_runners.get(job_id)
    if runner and not runner.done():
        return JSONResponse({"error": "already running"}, status_code=409)

    # 解析 body：允许覆盖 budget_cap_usd（充值续跑场景）
    new_cap_explicit = False
    new_cap: Optional[float] = None
    if (request.headers.get("content-length") or "0") != "0":
        try:
            body = await _parse_body(request)
            if "budget_cap_usd" in body:
                new_cap_explicit = True
                cap_raw = body.get("budget_cap_usd")
                if cap_raw in (0, "0", None, ""):
                    new_cap = None  # 移除上限
                else:
                    new_cap = float(cap_raw)
        except Exception as e:
            logger.warning("resume body parse failed (ignored): %s", e)

    out_dir = job.get("out_dir") or _X_FOLLOWERS_DATA_ROOT
    x_follower_state.init_state(out_dir)

    # 如果调整了 cap，原子地写回 meta_json
    if new_cap_explicit:
        applied = x_follower_state.set_budget_cap(job_id, new_cap)
        logger.info(
            "x_followers batch resume: budget_cap_usd updated to %s for job=%s",
            applied, job_id,
        )

    # 把所有 stale 的 active task 重置为 pending，避免 180s 真空期才触发孤儿 reclaim
    reset_n = x_follower_state.reset_running_to_pending(job_id)
    x_follower_state.update_job_status(job_id, "running")
    _spawn_batch_runner(
        job_id,
        concurrency=int(job.get("concurrency") or 5),
        data_root=out_dir,
        budget_usd=job.get("budget_usd"),
    )

    # 报告新 cap 是什么
    final_job = x_follower_state.get_job(job_id) or {}
    try:
        final_meta = json.loads(final_job.get("meta_json") or "{}") or {}
    except Exception:
        final_meta = {}
    cap_now = final_meta.get("budget_cap_usd")
    logger.info(
        "x_followers batch resumed job=%s reset_active=%d budget_cap=%s",
        job_id, reset_n, cap_now,
    )
    return JSONResponse({
        "job_id": job_id, "resumed": True, "reset_active_tasks": reset_n,
        "budget_cap_usd": cap_now,
    })


@mcp.custom_route("/api/x/followers/batches", methods=["GET"])
async def api_x_followers_batches_list(request: Request):
    """GET /api/x/followers/batches?limit= — 列出最近的 batch jobs。"""
    try:
        limit = int(request.query_params.get("limit") or 50)
    except ValueError:
        limit = 50
    # 没有显式 init 过：返回空
    try:
        items = x_follower_state.list_jobs(limit=limit)
    except Exception:
        items = []
    return JSONResponse({"count": len(items), "items": items})


@mcp.custom_route("/api/x/post", methods=["POST"])
async def api_x_post(request: Request):
    """POST /api/x/post
    Body: {"tweet": "<id|url|username/id>"}
       or {"tweet_id": "..."}
       or {"url": "..."}
    """
    body = await _parse_body(request)
    tweet_input = (
        body.get("tweet")
        or body.get("tweet_id")
        or body.get("url")
        or ""
    )
    if not isinstance(tweet_input, str) or not tweet_input.strip():
        return JSONResponse({"error": "tweet (id/url/username/id) is required"}, status_code=400)
    return await _async_simple(
        lambda: x_get_post(tweet_input.strip()),
        endpoint="/api/x/post",
    )


@mcp.custom_route("/api/x/posts", methods=["POST"])
async def api_x_posts(request: Request):
    """POST /api/x/posts
    Body: {"tweets": ["id1", "url2", "u/id3", ...], "concurrency": 0}
       or {"tweet_ids": [...]}
    """
    body = await _parse_body(request)
    tweets = (
        body.get("tweets")
        or body.get("tweet_ids")
        or []
    )
    if not isinstance(tweets, list) or not tweets:
        return JSONResponse({"error": "tweets (list) is required"}, status_code=400)
    tweets = [str(t).strip() for t in tweets if str(t).strip()]
    if not tweets:
        return JSONResponse({"error": "tweets list is empty"}, status_code=400)
    concurrency = int(body.get("concurrency", 0) or 0)
    return await _async_simple(
        lambda: x_get_posts(tweets, concurrency=concurrency),
        endpoint="/api/x/posts",
    )


# ═════════════════════════════════════════════════════════════════════
#                      REST API — GitHub
# ═════════════════════════════════════════════════════════════════════


_register_post(
    "/api/github/profile",
    _make_username_endpoint(gh_get_profile, "/api/github/profile", pass_max_count=False),
)
_register_post(
    "/api/github/repos",
    _make_username_endpoint(
        gh_get_repos, "/api/github/repos",
        extra_kwargs=lambda b: {"include_forks": bool(b.get("include_forks", False))},
    ),
)
_register_post(
    "/api/github/followers",
    _make_username_endpoint(gh_get_followers, "/api/github/followers"),
)
_register_post(
    "/api/github/following",
    _make_username_endpoint(gh_get_following, "/api/github/following"),
)


# ═════════════════════════════════════════════════════════════════════
#                      REST API — Instagram
# ═════════════════════════════════════════════════════════════════════


_register_post(
    "/api/ins/profile",
    _make_username_endpoint(ins_get_profile, "/api/ins/profile", pass_max_count=False),
)
_register_post(
    "/api/ins/posts",
    _make_username_endpoint(ins_get_posts, "/api/ins/posts"),
)
_register_post(
    "/api/ins/followers",
    _make_username_endpoint(ins_get_followers, "/api/ins/followers"),
)
_register_post(
    "/api/ins/following",
    _make_username_endpoint(ins_get_following, "/api/ins/following"),
)


def _make_profile_batch_endpoint(
    platform: str,
    scraper: Callable[[str], Awaitable[dict]],
    endpoint: str,
):
    """工厂：生成 /api/{platform}/profiles 端点（≤阈值同步、>阈值自动 job）。"""

    async def handler(request: Request):
        t = metrics.TimedHTTP(endpoint, "POST")
        with t:
            body = await _parse_body(request)
            usernames = body.get("usernames", [])
            if not usernames:
                single = _extract_username(body)
                if single:
                    usernames = [single]
            if not isinstance(usernames, list) or not usernames:
                t.set_status(400)
                return JSONResponse(
                    {"error": "usernames (list) or username (str) required"},
                    status_code=400,
                )
            usernames = clean_username_list(usernames)
            if not usernames:
                t.set_status(400)
                return JSONResponse({"error": "usernames list is empty"}, status_code=400)

            concurrency = int(body.get("concurrency", 0) or 0)

            if len(usernames) <= PROFILE_JOB_ASYNC_THRESHOLD:
                sem = asyncio.Semaphore(concurrency or PROFILE_JOB_DEFAULT_CONCURRENCY)

                async def _one(u: str) -> dict:
                    async with sem:
                        return await scraper(u)

                batch_timeout = max(60, len(usernames) * 10)
                try:
                    results = await asyncio.wait_for(
                        asyncio.gather(*[_one(u) for u in usernames]),
                        timeout=batch_timeout,
                    )
                    t.set_status(200)
                    return JSONResponse({
                        "platform": platform,
                        "total": len(usernames),
                        "results": results,
                    })
                except asyncio.TimeoutError:
                    t.set_status(504)
                    return JSONResponse({"error": "timeout"}, status_code=504)
                except Exception as e:
                    t.set_status(500)
                    logger.exception("endpoint %s error", endpoint)
                    return JSONResponse({"error": str(e)}, status_code=500)

            try:
                job_id = await profile_jobs.submit_job(
                    platform, usernames, concurrency=concurrency,
                )
                t.set_status(202)
                return JSONResponse({
                    "job_id": job_id,
                    "platform": platform,
                    "task_type": "profile",
                    "total": len(set(usernames)),
                    "message": "async job submitted; query /api/jobs/{id}",
                }, status_code=202)
            except Exception as e:
                t.set_status(500)
                logger.exception("submit %s job error", platform)
                return JSONResponse({"error": str(e)}, status_code=500)

    handler.__name__ = f"api_{platform}_profiles_batch"
    return handler


_register_post(
    "/api/ins/profiles",
    _make_profile_batch_endpoint("ins", ins_get_profile, "/api/ins/profiles"),
)


# ═════════════════════════════════════════════════════════════════════
#                       REST API — TikTok
# ═════════════════════════════════════════════════════════════════════


def _tiktok_proxy_pool(body: dict) -> dict:
    pool = (body.get("proxy_pool") or "premium").strip().lower()
    if pool not in ("premium", "standard"):
        pool = "premium"
    return {"proxy_pool": pool}


_register_post(
    "/api/tiktok/profile",
    _make_username_endpoint(tiktok_get_profile, "/api/tiktok/profile", pass_max_count=False),
)
_register_post(
    "/api/tiktok/posts",
    _make_username_endpoint(
        tiktok_get_posts, "/api/tiktok/posts",
        extra_kwargs=_tiktok_proxy_pool,
    ),
)
_register_post(
    "/api/tiktok/followers",
    _make_username_endpoint(tiktok_get_followers, "/api/tiktok/followers"),
)
_register_post(
    "/api/tiktok/following",
    _make_username_endpoint(tiktok_get_following, "/api/tiktok/following"),
)

_register_post(
    "/api/tiktok/profiles",
    _make_profile_batch_endpoint("tiktok", tiktok_get_profile, "/api/tiktok/profiles"),
)


# ═════════════════════════════════════════════════════════════════════
#                      REST API — YouTube
# ═════════════════════════════════════════════════════════════════════


def _extract_youtube_target_from_body(body: dict) -> str:
    """从请求 body 里提取频道标识：username / handle / channel / channel_id / url。"""
    for k in ("username", "handle", "channel", "channel_id", "url"):
        v = body.get(k)
        if isinstance(v, str) and v.strip():
            return _clean_youtube_target(v)
    return ""


@mcp.custom_route("/api/youtube/profile", methods=["POST"])
async def api_youtube_profile(request: Request):
    """POST /api/youtube/profile — 单频道 profile。

    Body 支持以下任一字段: ``username`` / ``handle`` / ``channel`` /
    ``channel_id`` / ``url``；值可为 ``@handle``、裸 handle、``UCxxxx``、完整频道 URL。
    """
    body = await _parse_body(request)
    target = _extract_youtube_target_from_body(body)
    if not target:
        return JSONResponse(
            {"error": "username/handle/channel/channel_id/url is required"},
            status_code=400,
        )
    return await _async_simple(
        lambda: youtube_get_profile(target),
        endpoint="/api/youtube/profile",
    )


@mcp.custom_route("/api/youtube/profiles", methods=["POST"])
async def api_youtube_profiles(request: Request):
    """POST /api/youtube/profiles — 批量 profile（≤阈值同步，>阈值自动 job）。

    Body: ``{"usernames": [...], "concurrency": 10}``
       或: ``{"username": "@MrBeast"}``（与单频道兼容）
    """
    t = metrics.TimedHTTP("/api/youtube/profiles", "POST")
    with t:
        body = await _parse_body(request)
        raw = body.get("usernames") or body.get("handles") or body.get("channels") or []
        if not raw:
            single = _extract_youtube_target_from_body(body)
            if single:
                raw = [single]
        if not isinstance(raw, list) or not raw:
            t.set_status(400)
            return JSONResponse(
                {"error": "usernames (list) or username (str) required"},
                status_code=400,
            )
        targets = _clean_youtube_target_list(raw)
        if not targets:
            t.set_status(400)
            return JSONResponse(
                {"error": "usernames list is empty or invalid"}, status_code=400,
            )

        concurrency = int(body.get("concurrency", 0) or 0)

        if len(targets) <= PROFILE_JOB_ASYNC_THRESHOLD:
            sem = asyncio.Semaphore(concurrency or PROFILE_JOB_DEFAULT_CONCURRENCY)

            async def _one(u: str) -> dict:
                async with sem:
                    return await youtube_get_profile(u)

            batch_timeout = max(60, len(targets) * 20)
            try:
                results = await asyncio.wait_for(
                    asyncio.gather(*[_one(u) for u in targets]),
                    timeout=batch_timeout,
                )
                t.set_status(200)
                return JSONResponse({
                    "platform": "youtube",
                    "total": len(targets),
                    "results": results,
                })
            except asyncio.TimeoutError:
                t.set_status(504)
                return JSONResponse({"error": "timeout"}, status_code=504)
            except Exception as e:  # noqa: BLE001
                t.set_status(500)
                logger.exception("/api/youtube/profiles error")
                return JSONResponse({"error": str(e)}, status_code=500)

        try:
            job_id = await profile_jobs.submit_job(
                "youtube", targets, concurrency=concurrency,
            )
            t.set_status(202)
            return JSONResponse({
                "job_id": job_id,
                "platform": "youtube",
                "task_type": "profile",
                "total": len(set(targets)),
                "message": "async job submitted; query /api/jobs/{id}",
            }, status_code=202)
        except Exception as e:  # noqa: BLE001
            t.set_status(500)
            logger.exception("submit youtube profile job error")
            return JSONResponse({"error": str(e)}, status_code=500)


@mcp.custom_route("/api/youtube/post", methods=["POST"])
async def api_youtube_post(request: Request):
    """POST /api/youtube/post — 单条视频详情。

    Body 支持: ``{"video": "<id|url|youtu.be>"}`` / ``{"video_id": "..."}`` /
    ``{"url": "..."}``。
    """
    body = await _parse_body(request)
    video_input = (
        body.get("video")
        or body.get("video_id")
        or body.get("url")
        or ""
    )
    if not isinstance(video_input, str) or not video_input.strip():
        return JSONResponse(
            {"error": "video (id/url) is required"}, status_code=400,
        )
    return await _async_simple(
        lambda: youtube_get_post(video_input.strip()),
        endpoint="/api/youtube/post",
    )


@mcp.custom_route("/api/youtube/posts", methods=["POST"])
async def api_youtube_posts(request: Request):
    """POST /api/youtube/posts — 频道公开视频列表（分页抓取）。

    Body:
        {
            "username": "@MrBeast",     // 频道标识；与 handle/channel/channel_id/url 等价
            "max_count": 0,             // 可选；0 = 抓全部
            "max_pages": 0,             // 可选；0 = 走安全上限
            "videos": ["id1", "..."]    // 可选；若传则视为"批量 watch 详情"而非列表分页
        }
    """
    body = await _parse_body(request)

    videos = body.get("videos") or body.get("video_ids")
    if isinstance(videos, list) and videos:
        cleaned = [str(v).strip() for v in videos if str(v).strip()]
        if not cleaned:
            return JSONResponse({"error": "videos list is empty"}, status_code=400)
        concurrency = int(body.get("concurrency", 0) or 0)
        return await _async_simple(
            lambda: youtube_get_posts_batch(cleaned, concurrency=concurrency),
            endpoint="/api/youtube/posts",
        )

    target = _extract_youtube_target_from_body(body)
    if not target:
        return JSONResponse(
            {"error": "username/handle/channel/channel_id/url or videos (list) is required"},
            status_code=400,
        )
    max_count = int(body.get("max_count", 0) or 0)
    max_pages = int(body.get("max_pages", 0) or 0)
    return await _async_simple(
        lambda: youtube_get_channel_posts(
            target, max_count=max_count, max_pages=max_pages,
        ),
        endpoint="/api/youtube/posts",
    )


# ═════════════════════════════════════════════════════════════════════
#                    REST API — Unified Jobs
# ═════════════════════════════════════════════════════════════════════


@mcp.custom_route("/api/jobs", methods=["POST"])
async def api_create_job(request: Request):
    """POST /api/jobs — 强制创建异步 job。

    Body:
        {
            "platform": "x" | "github" | "ins" | "tiktok" | "youtube",
            "task_type": "profile" | "repos" | "followers" | "following",
                         // x/ins/tiktok/youtube 仅支持 'profile'
            "targets": ["user1", "user2", ...],
                         // youtube 可传 handle / @handle / UC... / 频道 URL
            "concurrency": 5,
            "max_count": 0,            // GitHub list 任务可选
            "include_forks": false     // GitHub repos 任务可选
        }
    """
    t = metrics.TimedHTTP("/api/jobs", "POST")
    with t:
        body = await _parse_body(request)
        platform = (body.get("platform") or "").strip().lower()
        task_type = (body.get("task_type") or "").strip().lower()
        targets = body.get("targets") or body.get("usernames") or []
        if not platform or not task_type or not isinstance(targets, list) or not targets:
            t.set_status(400)
            return JSONResponse(
                {"error": "platform, task_type, targets (list) are required"},
                status_code=400,
            )
        if platform == "youtube":
            targets = _clean_youtube_target_list(targets)
        else:
            targets = clean_username_list(targets)
        if not targets:
            t.set_status(400)
            return JSONResponse({"error": "targets list is empty"}, status_code=400)

        concurrency = int(body.get("concurrency", 0) or 0)

        try:
            if platform == "x":
                if task_type != "profile":
                    t.set_status(400)
                    return JSONResponse(
                        {"error": "X platform only supports task_type='profile'"},
                        status_code=400,
                    )
                job_id = await x_submit_profile_job(targets, concurrency=concurrency or 50)
            elif platform == "github":
                if task_type not in GH_VALID_TASKS:
                    t.set_status(400)
                    return JSONResponse(
                        {"error": f"github task_type must be one of {GH_VALID_TASKS}"},
                        status_code=400,
                    )
                job_id = await gh_submit_job(
                    targets, task_type,
                    concurrency=concurrency,
                    max_count=int(body.get("max_count", 0) or 0),
                    include_forks=bool(body.get("include_forks", False)),
                )
            elif platform in profile_jobs.supported_platforms():
                if task_type != "profile":
                    t.set_status(400)
                    return JSONResponse(
                        {"error": f"{platform} only supports task_type='profile'"},
                        status_code=400,
                    )
                job_id = await profile_jobs.submit_job(
                    platform, targets, concurrency=concurrency,
                )
            else:
                t.set_status(400)
                return JSONResponse({"error": f"unknown platform: {platform}"}, status_code=400)
        except Exception as e:
            t.set_status(500)
            return JSONResponse({"error": str(e)}, status_code=500)

        t.set_status(202)
        return JSONResponse({
            "job_id": job_id,
            "platform": platform,
            "task_type": task_type,
            "total": len(set(targets)),
            "message": "async job submitted",
        }, status_code=202)


@mcp.custom_route("/api/jobs", methods=["GET"])
async def api_list_jobs(request: Request):
    """GET /api/jobs?platform=&task_type=&status=&limit="""
    t = metrics.TimedHTTP("/api/jobs", "GET")
    with t:
        platform = request.query_params.get("platform")
        task_type = request.query_params.get("task_type")
        status = request.query_params.get("status")
        limit = int(request.query_params.get("limit", "50"))
        jobs = await db.list_jobs(
            status=status, platform=platform,
            task_type=task_type, limit=limit,
        )
        t.set_status(200)
        return JSONResponse([_serialize_job(j) for j in jobs])


@mcp.custom_route("/api/jobs/{job_id}", methods=["GET"])
async def api_get_job(request: Request):
    t = metrics.TimedHTTP("/api/jobs/{id}", "GET")
    with t:
        job_id = request.path_params["job_id"]
        job = await db.get_job(job_id)
        if not job:
            t.set_status(404)
            return JSONResponse({"error": "job not found"}, status_code=404)
        t.set_status(200)
        return JSONResponse(_serialize_job(job))


@mcp.custom_route("/api/jobs/{job_id}/results", methods=["GET"])
async def api_job_results(request: Request):
    """GET /api/jobs/{id}/results?skip=0&limit=100[&target=username]

    - X profile job:        profile_results（usernames + profile）
    - IG / TikTok profile:  social_profile_results（同结构）
    - GitHub job:           不带 target → per-target 状态；带 target → list items。
    """
    t = metrics.TimedHTTP("/api/jobs/{id}/results", "GET")
    with t:
        job_id = request.path_params["job_id"]
        job = await db.get_job(job_id)
        if not job:
            t.set_status(404)
            return JSONResponse({"error": "job not found"}, status_code=404)
        skip = int(request.query_params.get("skip", "0"))
        limit = int(request.query_params.get("limit", "100"))
        platform = job.get("platform", "x")
        target = request.query_params.get("target")

        if platform == "x":
            results = await db.get_job_results(job_id, skip=skip, limit=limit)
            total_results = await db.count_job_results(job_id)
            for r in results:
                if isinstance(r.get("fetched_at"), datetime):
                    r["fetched_at"] = r["fetched_at"].isoformat()
            t.set_status(200)
            return JSONResponse({
                "job_id": job_id,
                "platform": "x",
                "skip": skip, "limit": limit,
                "total_results": total_results,
                "results": results,
            })

        if platform in db.SOCIAL_PROFILE_PLATFORMS:
            results = await db.get_social_profile_results(
                job_id, platform, skip=skip, limit=limit,
            )
            total_results = await db.count_social_profile_results(job_id, platform)
            for r in results:
                if isinstance(r.get("fetched_at"), datetime):
                    r["fetched_at"] = r["fetched_at"].isoformat()
            t.set_status(200)
            return JSONResponse({
                "job_id": job_id,
                "platform": platform,
                "task_type": "profile",
                "skip": skip, "limit": limit,
                "total_results": total_results,
                "results": results,
            })

        # GitHub
        if target:
            items = await db.get_github_list_items(job_id, target, skip=skip, limit=limit)
            total = await db.count_github_list_items(job_id, target)
            t.set_status(200)
            return JSONResponse({
                "job_id": job_id,
                "platform": "github",
                "task_type": job.get("task_type"),
                "target": target,
                "skip": skip, "limit": limit,
                "total_items": total,
                "items": items,
            })
        else:
            results = await db.get_github_results(job_id, skip=skip, limit=limit)
            total_results = await db.count_github_results(job_id)
            for r in results:
                if isinstance(r.get("fetched_at"), datetime):
                    r["fetched_at"] = r["fetched_at"].isoformat()
            t.set_status(200)
            return JSONResponse({
                "job_id": job_id,
                "platform": "github",
                "task_type": job.get("task_type"),
                "skip": skip, "limit": limit,
                "total_results": total_results,
                "results": results,
            })


@mcp.custom_route("/api/jobs/{job_id}/cancel", methods=["POST"])
async def api_cancel_job(request: Request):
    """POST /api/jobs/{id}/cancel — 取消运行中的 job（仅本 worker 拥有的）。"""
    t = metrics.TimedHTTP("/api/jobs/{id}/cancel", "POST")
    with t:
        job_id = request.path_params["job_id"]
        cancelled = (
            x_cancel_profile_job(job_id)
            or gh_cancel_job(job_id)
            or profile_jobs.cancel_job(job_id)
        )
        if cancelled:
            t.set_status(200)
            return JSONResponse({"job_id": job_id, "message": "cancel signal sent"})
        job = await db.get_job(job_id)
        if not job:
            t.set_status(404)
            return JSONResponse({"error": "job not found"}, status_code=404)
        t.set_status(200)
        return JSONResponse({
            "job_id": job_id,
            "status": job["status"],
            "owner": job.get("owner"),
            "message": f"job not running on this worker (owner={job.get('owner')})",
        })


@mcp.custom_route("/api/jobs/{job_id}/stream", methods=["GET"])
async def api_job_stream(request: Request):
    """GET /api/jobs/{id}/stream — SSE 实时推送结果（progress + results）。"""
    job_id = request.path_params["job_id"]
    job = await db.get_job(job_id)
    if not job:
        return JSONResponse({"error": "job not found"}, status_code=404)

    platform = job.get("platform", "x")

    async def event_generator():
        current_job = await db.get_job(job_id)
        if current_job:
            progress = {
                "type": "progress",
                "platform": current_job.get("platform"),
                "task_type": current_job.get("task_type"),
                "status": current_job["status"],
                "total": current_job["total"],
                "done": current_job["done"],
                "failed": current_job["failed"],
            }
            yield f"event: progress\ndata: {json.dumps(progress)}\n\n"
            if current_job["status"] in ("completed", "failed"):
                yield f"event: done\ndata: {json.dumps({'status': current_job['status']})}\n\n"
                return

        # 选 watch 函数
        if platform == "x":
            def _watch(jid: str):
                return db.watch_job_results(jid)
        elif platform in db.SOCIAL_PROFILE_PLATFORMS:
            def _watch(jid: str, _p=platform):
                return db.watch_social_profile_results(jid, _p)
        else:  # github
            def _watch(jid: str):
                return db.watch_github_results(jid)
        watch_fn = _watch

        change_stream_failed = False
        try:
            stream_iter = watch_fn(job_id).__aiter__()
        except Exception as e:
            logger.info("change streams not available, falling back to polling: %s", e)
            change_stream_failed = True

        if not change_stream_failed:
            try:
                last_progress_check = time.monotonic()
                while True:
                    try:
                        doc = await asyncio.wait_for(stream_iter.__anext__(), timeout=2.0)
                        if isinstance(doc.get("fetched_at"), datetime):
                            doc["fetched_at"] = doc["fetched_at"].isoformat()
                        yield f"data: {json.dumps(doc, ensure_ascii=False)}\n\n"
                    except asyncio.TimeoutError:
                        pass  # 没新数据，下面去查 progress
                    except StopAsyncIteration:
                        break

                    if time.monotonic() - last_progress_check >= 2.0:
                        last_progress_check = time.monotonic()
                        current_job = await db.get_job(job_id)
                        if current_job:
                            progress = {
                                "type": "progress",
                                "status": current_job["status"],
                                "total": current_job["total"],
                                "done": current_job["done"],
                                "failed": current_job["failed"],
                            }
                            yield f"event: progress\ndata: {json.dumps(progress)}\n\n"
                            if current_job["status"] in ("completed", "failed"):
                                yield f"event: done\ndata: {json.dumps({'status': current_job['status']})}\n\n"
                                return
                return
            except Exception as e:
                logger.warning("change stream loop failed (fallback to polling): %s", e)

        # ── Polling fallback ──
        cursor = datetime.now(timezone.utc)
        if platform == "x":
            async def _get_new(jid, after, limit=100):
                return await db.get_new_results_since(jid, after, limit=limit)
        elif platform in db.SOCIAL_PROFILE_PLATFORMS:
            async def _get_new(jid, after, limit=100, _p=platform):
                return await db.get_new_social_results_since(jid, _p, after, limit=limit)
        else:
            async def _get_new(jid, after, limit=100):
                return await db.get_new_github_results_since(jid, after, limit=limit)
        get_new_fn = _get_new
        while True:
            current_job = await db.get_job(job_id)
            if not current_job:
                yield "event: error\ndata: job not found\n\n"
                break
            new_results = await get_new_fn(job_id, cursor, 100)
            for r in new_results:
                if isinstance(r.get("fetched_at"), datetime):
                    cursor = r["fetched_at"]
                    r["fetched_at"] = r["fetched_at"].isoformat()
                yield f"data: {json.dumps(r, ensure_ascii=False)}\n\n"
            progress = {
                "type": "progress",
                "status": current_job["status"],
                "total": current_job["total"],
                "done": current_job["done"],
                "failed": current_job["failed"],
            }
            yield f"event: progress\ndata: {json.dumps(progress)}\n\n"
            if current_job["status"] in ("completed", "failed"):
                yield f"event: done\ndata: {json.dumps({'status': current_job['status']})}\n\n"
                break
            await asyncio.sleep(2)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


# ═════════════════════════════════════════════════════════════════════
#                   App setup (CORS + Auth)
# ═════════════════════════════════════════════════════════════════════


_starlette_app = mcp.http_app()

_cors_origins = [o.strip() for o in os.getenv("CORS_ALLOWED_ORIGINS", "*").split(",")]

_starlette_app.add_middleware(
    CORSMiddleware,
    allow_origins=_cors_origins,
    allow_methods=["*"],
    allow_headers=["*"],
)


class _AuthMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        request = Request(scope, receive)
        path = request.url.path
        if path == "/health" or (path == "/metrics" and METRICS_PUBLIC) or _check_auth(request):
            await self.app(scope, receive, send)
            return
        logger.warning("unauthorized request path=%s", path)
        resp = JSONResponse({"error": "unauthorized"}, status_code=401)
        await resp(scope, receive, send)


_starlette_app.add_middleware(_AuthMiddleware)

app = _starlette_app


if __name__ == "__main__":
    mcp.run(transport="http", host="0.0.0.0", port=22222)
