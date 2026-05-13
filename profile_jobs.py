"""通用 Profile Job 引擎 — 适配任意只需 username → profile 的 scraper。

当前接入：Instagram、TikTok。X profile 仍走 ``x.scrape_profile``（保留历史实现以
兼容现有 cache / metrics）。

特性：
  * 异步 worker pool（Semaphore 控制并发）
  * 心跳 / 失主自动放弃
  * 断点续抓（基于 ``social_profile_results`` 已成功的 username 集合）
  * 缓存命中（``social_profile_cache``，TTL 由 ``SOCIAL_PROFILE_CACHE_TTL`` 控制）
  * 批量持久化（合并写入，降低 Mongo 压力）
  * crash recovery：``resume_interrupted_jobs`` + ``claim_and_run_if_profile``
  * 与 server.py 的 cancel / orphan 路由完全兼容
"""

from __future__ import annotations

import asyncio
import logging
import os
import time
from typing import Any, Awaitable, Callable, Dict, List, Optional

import db

logger = logging.getLogger("social_enrich.profile_jobs")

# scraper 形如 ``async def f(username: str) -> {username, profile, success, error, ...}``
ScraperFn = Callable[[str], Awaitable[Dict[str, Any]]]


# ───────────────── tunables ─────────────────

DEFAULT_CONCURRENCY: int = int(os.getenv("PROFILE_JOB_CONCURRENCY", "10"))
JOB_HEARTBEAT_INTERVAL: int = int(os.getenv("JOB_HEARTBEAT_INTERVAL", "15"))
JOB_BULK_FLUSH_SIZE: int = int(os.getenv("PROFILE_JOB_BULK_FLUSH_SIZE", "20"))
JOB_BULK_FLUSH_INTERVAL: float = float(os.getenv("PROFILE_JOB_BULK_FLUSH_INTERVAL", "1.0"))
ASYNC_JOB_THRESHOLD: int = int(os.getenv("PROFILE_JOB_ASYNC_THRESHOLD", "5"))


# ───────────────── registry ─────────────────

_SCRAPERS: Dict[str, ScraperFn] = {}
_running_jobs: Dict[str, asyncio.Task] = {}


def register_scraper(platform: str, fn: ScraperFn) -> None:
    _SCRAPERS[platform] = fn
    logger.info("profile_jobs: registered scraper for platform=%s", platform)


def supported_platforms() -> List[str]:
    return sorted(_SCRAPERS)


def is_supported(platform: str) -> bool:
    return platform in _SCRAPERS


# ───────────────── helpers ─────────────────


async def _heartbeat_loop(job_id: str, interval: int) -> None:
    while True:
        try:
            await asyncio.sleep(interval)
            ok = await db.heartbeat_job(job_id)
            if not ok:
                logger.warning("profile job %s lost ownership; aborting", job_id)
                cur = asyncio.current_task()
                if cur:
                    cur.cancel()
                return
        except asyncio.CancelledError:
            return
        except Exception as e:  # noqa: BLE001
            logger.error("heartbeat error for job %s: %s", job_id, e)


async def _bulk_writer(
    platform: str,
    job_id: str,
    queue: "asyncio.Queue[Optional[Dict[str, Any]]]",
    flush_size: int,
    flush_interval: float,
) -> None:
    """聚合 worker 产出并以 bulk_write 落库 + 缓存。"""
    buffer: List[Dict[str, Any]] = []
    last_flush = time.monotonic()

    async def flush() -> None:
        nonlocal buffer, last_flush
        if not buffer:
            return
        items, buffer = buffer, []
        last_flush = time.monotonic()
        try:
            await db.save_social_profile_results_bulk(platform, job_id, items)
        except Exception as e:  # noqa: BLE001
            logger.error("bulk write failed job=%s platform=%s err=%s", job_id, platform, e)

        cache_items = [
            {"username": it["username"], "profile": it["profile"]}
            for it in items
            if it.get("profile") and not it.get("from_cache")
        ]
        if cache_items:
            try:
                # 通用 cache 没有 bulk helper：逐条 upsert（量已被聚合限制）
                for ci in cache_items:
                    await db.set_cached_social_profile(platform, ci["username"], ci["profile"])
            except Exception as e:  # noqa: BLE001
                logger.warning("cache write failed job=%s err=%s", job_id, e)

        success = sum(1 for it in items if it.get("profile"))
        failed = len(items) - success
        try:
            await db.increment_job_progress(job_id, success_delta=success, fail_delta=failed)
        except Exception as e:  # noqa: BLE001
            logger.error("increment progress failed job=%s err=%s", job_id, e)

    while True:
        timeout = max(0.05, flush_interval - (time.monotonic() - last_flush))
        try:
            item = await asyncio.wait_for(queue.get(), timeout=timeout)
        except asyncio.TimeoutError:
            await flush()
            continue
        except asyncio.CancelledError:
            await flush()
            return
        if item is None:
            await flush()
            return
        buffer.append(item)
        if len(buffer) >= flush_size or (time.monotonic() - last_flush) >= flush_interval:
            await flush()


# ───────────────── core run loop ─────────────────


async def run_job(job_id: str) -> None:
    """后台执行 profile job。"""
    try:
        from metrics import record_job_event, inc_active_jobs
    except ImportError:  # pragma: no cover
        def record_job_event(*_a, **_kw): return None
        def inc_active_jobs(*_a, **_kw): return None

    heartbeat_task: Optional[asyncio.Task] = None
    writer_task: Optional[asyncio.Task] = None
    platform_for_metrics: Optional[str] = None

    try:
        job = await db.get_job(job_id)
        if not job:
            logger.error("profile run_job: job %s not found", job_id)
            return

        platform = job.get("platform")
        if platform not in _SCRAPERS:
            await db.update_job(
                job_id,
                status="failed",
                error=f"no scraper registered for platform={platform}",
                completed_at=db._utcnow(),
            )
            logger.error("profile run_job: no scraper for platform=%s", platform)
            return

        scraper = _SCRAPERS[platform]
        platform_for_metrics = platform
        inc_active_jobs(platform, 1)
        record_job_event(platform, "started")

        usernames: List[str] = job.get("targets") or []
        conc: int = job.get("concurrency") or DEFAULT_CONCURRENCY
        total = job.get("total") or len(usernames)

        logger.info(
            "profile job %s started: platform=%s total=%d concurrency=%d",
            job_id, platform, total, conc,
        )

        # 断点续抓
        completed = await db.get_completed_social_targets(platform, job_id)
        pending = [u for u in usernames if u not in completed]
        if completed:
            logger.info(
                "profile job %s resuming: %d already done, %d pending",
                job_id, len(completed), len(pending),
            )
            await db.update_job(job_id, done=len(completed))

        if not pending:
            await db.update_job(
                job_id, status="completed", completed_at=db._utcnow(),
            )
            record_job_event(platform, "completed")
            logger.info("profile job %s already completed (no pending)", job_id)
            return

        heartbeat_task = asyncio.create_task(_heartbeat_loop(job_id, JOB_HEARTBEAT_INTERVAL))

        # 缓存命中
        cached_map = await db.get_cached_social_profiles_bulk(platform, pending)
        if cached_map:
            logger.info(
                "profile job %s cache hit: %d/%d", job_id, len(cached_map), len(pending),
            )

        buffer_queue: "asyncio.Queue[Optional[Dict[str, Any]]]" = asyncio.Queue(
            maxsize=JOB_BULK_FLUSH_SIZE * 4,
        )
        writer_task = asyncio.create_task(
            _bulk_writer(
                platform, job_id, buffer_queue,
                JOB_BULK_FLUSH_SIZE, JOB_BULK_FLUSH_INTERVAL,
            )
        )

        sem = asyncio.Semaphore(conc)

        async def _worker(username: str) -> None:
            async with sem:
                profile = None
                error: Optional[str] = None
                from_cache = False
                cached = cached_map.get(username)
                if cached:
                    profile = cached
                    from_cache = True
                else:
                    try:
                        result = await scraper(username)
                        if isinstance(result, dict) and result.get("success") is True and result.get("profile"):
                            profile = result["profile"]
                        else:
                            error = (
                                (result.get("error") if isinstance(result, dict) else None)
                                or "scraper returned no profile"
                            )
                    except asyncio.CancelledError:
                        raise
                    except Exception as e:  # noqa: BLE001
                        error = str(e)
                        logger.warning(
                            "profile job %s username=%s scraper error: %s",
                            job_id, username, e,
                        )
                await buffer_queue.put({
                    "username": username,
                    "profile": profile,
                    "error": error,
                    "from_cache": from_cache,
                })

        try:
            await asyncio.gather(*[_worker(u) for u in pending])
        finally:
            await buffer_queue.put(None)
            if writer_task:
                try:
                    await writer_task
                except (asyncio.CancelledError, Exception):
                    pass
                writer_task = None

        await db.update_job(job_id, status="completed", completed_at=db._utcnow())
        record_job_event(platform, "completed")
        logger.info("profile job %s completed: total=%d", job_id, total)

    except asyncio.CancelledError:
        await db.update_job(
            job_id, status="failed", error="cancelled", completed_at=db._utcnow(),
        )
        if platform_for_metrics:
            record_job_event(platform_for_metrics, "cancelled")
        logger.warning("profile job %s cancelled", job_id)
        raise
    except Exception as e:  # noqa: BLE001
        try:
            await db.update_job(
                job_id, status="failed", error=str(e), completed_at=db._utcnow(),
            )
        except Exception:
            pass
        if platform_for_metrics:
            record_job_event(platform_for_metrics, "failed")
        logger.error("profile job %s failed: %s", job_id, e)
    finally:
        if heartbeat_task and not heartbeat_task.done():
            heartbeat_task.cancel()
            try:
                await heartbeat_task
            except (asyncio.CancelledError, Exception):
                pass
        if writer_task and not writer_task.done():
            writer_task.cancel()
            try:
                await writer_task
            except (asyncio.CancelledError, Exception):
                pass
        _running_jobs.pop(job_id, None)
        if platform_for_metrics:
            inc_active_jobs(platform_for_metrics, -1)


# ───────────────── public API ─────────────────


async def submit_job(
    platform: str,
    usernames: List[str],
    *,
    concurrency: int = 0,
) -> str:
    """提交一个通用 profile job，返回 job_id。"""
    if platform not in _SCRAPERS:
        raise ValueError(
            f"no scraper registered for platform={platform!r}; "
            f"supported={supported_platforms()}"
        )
    try:
        from metrics import record_job_event
    except ImportError:  # pragma: no cover
        def record_job_event(*_a, **_kw): return None

    conc = concurrency if concurrency > 0 else DEFAULT_CONCURRENCY
    seen: set = set()
    deduped: List[str] = []
    for u in usernames:
        u = (u or "").replace("@", "").strip()
        if u and u not in seen:
            seen.add(u)
            deduped.append(u)

    job_id = await db.create_job(
        deduped, conc, platform=platform, task_type="profile",
    )
    record_job_event(platform, "created")
    if await db.claim_job(job_id):
        task = asyncio.create_task(run_job(job_id))
        _running_jobs[job_id] = task
    return job_id


def cancel_job(job_id: str) -> bool:
    task = _running_jobs.get(job_id)
    if task and not task.done():
        task.cancel()
        return True
    return False


async def resume_interrupted_jobs() -> int:
    """启动时：恢复本 worker 之前拥有的 IG / TikTok / 其它通用 profile job。"""
    resumed = 0
    my_jobs = await db.find_my_jobs()
    for job in my_jobs:
        if job.get("task_type") != "profile":
            continue
        platform = job.get("platform")
        if platform not in _SCRAPERS:
            continue
        job_id = job["_id"]
        if job_id in _running_jobs:
            continue
        logger.info("resuming own profile job: id=%s platform=%s", job_id, platform)
        task = asyncio.create_task(run_job(job_id))
        _running_jobs[job_id] = task
        resumed += 1
    return resumed


async def claim_and_run_if_profile(job_doc: Dict[str, Any]) -> bool:
    """供 server 路由器调用：若是已注册平台的 profile job，启动并返回 True。"""
    if job_doc.get("task_type") != "profile":
        return False
    platform = job_doc.get("platform")
    if platform not in _SCRAPERS:
        return False
    job_id = job_doc["_id"]
    if job_id in _running_jobs:
        return False
    task = asyncio.create_task(run_job(job_id))
    _running_jobs[job_id] = task
    return True
