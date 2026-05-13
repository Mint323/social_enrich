"""
GitHub 统一 Job 引擎 — 4 种 task_type 共用 worker pool + MongoDB 持久化。

task_type:
    profile     — 一个 target = 一个用户的 profile + readme + social
    repos       — 一个 target = 一个用户的全部 source 仓库（流式落库）
    followers   — 一个 target = 一个用户的全部 follower 列表（流式落库）
    following   — 一个 target = 一个用户的全部 following 列表（流式落库）

特性：
- 多 worker 协作（claim_job / heartbeat / orphan claimer）
- 断点续抓（按 target 粒度跳过已完成的）
- 流式 list items 写入（避免 BSON 16MB 限制 + 内存爆炸）
- per-target progress 实时可查
- TTL 缓存（profile）
"""

import asyncio
import logging
import os
import time
from typing import Any, Dict, List, Optional

import httpx

from .http_client import AdaptiveConcurrency
from .scrape_followers import get_followers as _svc_followers
from .scrape_following import get_following as _svc_following
from .scrape_profile import get_profile as _svc_profile
from .scrape_repos import get_repos as _svc_repos

logger = logging.getLogger("social_enrich.github")

PLATFORM = "github"

DEFAULT_CONCURRENCY: int = int(os.getenv("GITHUB_JOB_CONCURRENCY", "5"))
JOB_HEARTBEAT_INTERVAL: int = int(os.getenv("JOB_HEARTBEAT_INTERVAL", "15"))
ASYNC_JOB_THRESHOLD: int = int(os.getenv("GITHUB_ASYNC_JOB_THRESHOLD", "5"))
LIST_FLUSH_BATCH: int = int(os.getenv("GITHUB_LIST_FLUSH_BATCH", "200"))

VALID_TASKS = ("profile", "repos", "followers", "following")

_running_jobs: Dict[str, asyncio.Task] = {}


# ───────────────── 心跳 ─────────────────


async def _heartbeat_loop(job_id: str, interval: int) -> None:
    import db
    while True:
        try:
            await asyncio.sleep(interval)
            ok = await db.heartbeat_job(job_id)
            if not ok:
                logger.warning("github job %s lost ownership; aborting", job_id)
                cur = asyncio.current_task()
                if cur:
                    cur.cancel()
                return
        except asyncio.CancelledError:
            return
        except Exception as e:
            logger.error("heartbeat error for github job %s: %s", job_id, e)


# ───────────────── 单 target 处理 ─────────────────


async def _process_target_profile(
    job_id: str,
    target: str,
    client: httpx.AsyncClient,
    adaptive: AdaptiveConcurrency,
) -> Dict[str, Any]:
    import db
    cached = await db.get_cached_github(target, "profile")
    if cached:
        try:
            from metrics import record_github_task
            record_github_task("profile", "cache_hit")
        except ImportError:
            pass
        await db.upsert_github_target(
            job_id, target,
            task_type="profile",
            status="success",
            payload=cached,
            count=1,
        )
        return {"status": "success", "from_cache": True}

    result = await _svc_profile(target, client=client, adaptive=adaptive)
    if result["success"]:
        await db.upsert_github_target(
            job_id, target,
            task_type="profile",
            status="success",
            payload={
                "profile": result["profile"],
                "readme": result["readme"],
                "social_accounts": result["social_accounts"],
            },
            count=1,
        )
        await db.set_cached_github(target, "profile", {
            "profile": result["profile"],
            "readme": result["readme"],
            "social_accounts": result["social_accounts"],
        })
        try:
            from metrics import record_github_task
            record_github_task("profile", "success")
        except ImportError:
            pass
        return {"status": "success"}
    else:
        await db.upsert_github_target(
            job_id, target,
            task_type="profile",
            status="failed",
            payload=None,
            count=0,
            error=result.get("error"),
        )
        try:
            from metrics import record_github_task
            record_github_task("profile", "failed")
        except ImportError:
            pass
        return {"status": "failed", "error": result.get("error")}


async def _process_target_list(
    job_id: str,
    target: str,
    task_type: str,
    client: httpx.AsyncClient,
    adaptive: AdaptiveConcurrency,
    *,
    max_count: int = 0,
    include_forks: bool = False,
) -> Dict[str, Any]:
    """处理 list 类型（repos / followers / following）— 流式落库。"""
    import db

    # 续传：从已落库的 idx 之后接着写
    existing_count = await db.count_github_list_items(job_id, target)

    async def _on_page(items: List[Dict[str, Any]], start_idx: int) -> None:
        # batch flush 由 svc 内部按页给我们，这里直接落库
        await db.save_github_list_items_bulk(
            job_id, target, items, start_idx=start_idx,
        )

    try:
        if task_type == "repos":
            r = await _svc_repos(
                target,
                max_count=max_count,
                include_forks=include_forks,
                client=client,
                adaptive=adaptive,
                on_page=_on_page,
                start_idx=existing_count,
            )
            count = r["repos_count"]
            success = r["success"]
            error = r.get("error")
        elif task_type == "followers":
            r = await _svc_followers(
                target,
                max_count=max_count,
                client=client,
                adaptive=adaptive,
                on_page=_on_page,
                start_idx=existing_count,
                accumulate=False,
            )
            count = await db.count_github_list_items(job_id, target)
            success = r["success"]
            error = r.get("error")
        elif task_type == "following":
            r = await _svc_following(
                target,
                max_count=max_count,
                client=client,
                adaptive=adaptive,
                on_page=_on_page,
                start_idx=existing_count,
                accumulate=False,
            )
            count = await db.count_github_list_items(job_id, target)
            success = r["success"]
            error = r.get("error")
        else:
            raise ValueError(f"invalid task_type: {task_type}")

        await db.upsert_github_target(
            job_id, target,
            task_type=task_type,
            status="success" if success else "failed",
            payload=None,  # 列表数据在 github_list_items 里
            count=count,
            error=error,
        )
        try:
            from metrics import record_github_task
            record_github_task(task_type, "success" if success else "failed")
        except ImportError:
            pass
        return {"status": "success" if success else "failed", "count": count, "error": error}
    except Exception as e:
        logger.error("process_target_list failed job=%s target=%s task=%s err=%s",
                     job_id, target, task_type, e)
        await db.upsert_github_target(
            job_id, target,
            task_type=task_type,
            status="failed",
            payload=None,
            count=existing_count,
            error=str(e),
        )
        try:
            from metrics import record_github_task
            record_github_task(task_type, "failed")
        except ImportError:
            pass
        return {"status": "failed", "error": str(e)}


# ───────────────── Job 主循环 ─────────────────


async def run_job(job_id: str) -> None:
    """后台执行 GitHub job：worker pool + 心跳 + 断点续传 + 流式落库。"""
    import db
    try:
        from metrics import record_job_event, inc_active_jobs
    except ImportError:
        record_job_event = inc_active_jobs = lambda *a, **kw: None

    inc_active_jobs(PLATFORM, 1)
    record_job_event(PLATFORM, "started")
    heartbeat_task: Optional[asyncio.Task] = None

    try:
        job = await db.get_job(job_id)
        if not job:
            logger.error("github run_job: job %s not found", job_id)
            return

        targets = job.get("targets") or []
        task_type = job.get("task_type")
        params = job.get("params") or {}
        conc = job.get("concurrency") or DEFAULT_CONCURRENCY
        total = job.get("total", len(targets))

        if task_type not in VALID_TASKS:
            await db.update_job(job_id, status="failed",
                                error=f"invalid task_type: {task_type}",
                                completed_at=db._utcnow())
            record_job_event(PLATFORM, "failed")
            return

        max_count = int(params.get("max_count", 0) or 0)
        include_forks = bool(params.get("include_forks", False))

        logger.info(
            "github job %s started: task=%s total=%d concurrency=%d",
            job_id, task_type, total, conc,
        )

        # 断点续抓
        completed = await db.get_completed_github_targets(job_id)
        pending = [t for t in targets if t not in completed]
        if completed:
            logger.info(
                "github job %s resuming: %d already done, %d pending",
                job_id, len(completed), len(pending),
            )
            await db.update_job(job_id, done=len(completed))

        if not pending:
            await db.update_job(job_id, status="completed", completed_at=db._utcnow())
            record_job_event(PLATFORM, "completed")
            logger.info("github job %s already completed", job_id)
            return

        heartbeat_task = asyncio.create_task(_heartbeat_loop(job_id, JOB_HEARTBEAT_INTERVAL))

        adaptive = AdaptiveConcurrency(initial=conc, max_conc=conc, name="github")
        # 单 worker 内部会触发多个并发 GitHub API 调用，限制连接池足够
        limits = httpx.Limits(
            max_connections=max(conc * 4, 20),
            max_keepalive_connections=max(conc * 4, 20),
        )

        work_queue: asyncio.Queue[Optional[str]] = asyncio.Queue()
        for t in pending:
            work_queue.put_nowait(t)
        for _ in range(conc):
            work_queue.put_nowait(None)

        async with httpx.AsyncClient(limits=limits) as client:

            async def _worker() -> None:
                while True:
                    target = await work_queue.get()
                    if target is None:
                        work_queue.task_done()
                        return
                    try:
                        if task_type == "profile":
                            r = await _process_target_profile(
                                job_id, target, client, adaptive,
                            )
                        else:
                            r = await _process_target_list(
                                job_id, target, task_type, client, adaptive,
                                max_count=max_count,
                                include_forks=include_forks,
                            )
                        # 更新 job 进度（per-target）
                        if r["status"] == "success":
                            await db.increment_job_progress(job_id, success_delta=1)
                        else:
                            await db.increment_job_progress(job_id, fail_delta=1)
                    except asyncio.CancelledError:
                        raise
                    except Exception as e:
                        logger.error(
                            "github job %s target %s exception: %s",
                            job_id, target, e,
                        )
                        await db.increment_job_progress(job_id, fail_delta=1)
                    finally:
                        work_queue.task_done()

            workers = [asyncio.create_task(_worker()) for _ in range(conc)]
            await asyncio.gather(*workers)

        await db.update_job(job_id, status="completed", completed_at=db._utcnow())
        record_job_event(PLATFORM, "completed")
        logger.info("github job %s completed: total=%d", job_id, total)

    except asyncio.CancelledError:
        await db.update_job(job_id, status="failed", error="cancelled", completed_at=db._utcnow())
        record_job_event(PLATFORM, "cancelled")
        logger.warning("github job %s cancelled", job_id)
        raise
    except Exception as e:
        try:
            await db.update_job(job_id, status="failed", error=str(e), completed_at=db._utcnow())
        except Exception:
            pass
        record_job_event(PLATFORM, "failed")
        logger.error("github job %s failed: %s", job_id, e)
    finally:
        if heartbeat_task and not heartbeat_task.done():
            heartbeat_task.cancel()
            try:
                await heartbeat_task
            except (asyncio.CancelledError, Exception):
                pass
        _running_jobs.pop(job_id, None)
        inc_active_jobs(PLATFORM, -1)


# ───────────────── 提交 / 取消 / 恢复 ─────────────────


async def submit_job(
    targets: List[str],
    task_type: str,
    *,
    concurrency: int = 0,
    max_count: int = 0,
    include_forks: bool = False,
) -> str:
    """提交 GitHub 异步 job。"""
    import db
    try:
        from metrics import record_job_event
    except ImportError:
        record_job_event = lambda *a, **kw: None

    if task_type not in VALID_TASKS:
        raise ValueError(f"invalid task_type: {task_type} (must be one of {VALID_TASKS})")

    conc = concurrency if concurrency > 0 else DEFAULT_CONCURRENCY
    seen = set()
    deduped = []
    for t in targets:
        t = t.replace("@", "").strip()
        if t and t not in seen:
            seen.add(t)
            deduped.append(t)

    job_id = await db.create_job(
        deduped, conc,
        platform=PLATFORM,
        task_type=task_type,
        params={"max_count": max_count, "include_forks": include_forks},
    )
    record_job_event(PLATFORM, "created")
    claimed = await db.claim_job(job_id)
    if claimed:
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
    """启动时恢复本 worker 之前拥有的 GitHub running job。"""
    import db
    resumed = 0
    my_jobs = await db.find_my_jobs()
    for job in my_jobs:
        if job.get("platform") != PLATFORM:
            continue
        job_id = job["_id"]
        if job_id in _running_jobs:
            continue
        logger.info("resuming own GitHub job: %s (task=%s)", job_id, job.get("task_type"))
        task = asyncio.create_task(run_job(job_id))
        _running_jobs[job_id] = task
        resumed += 1
    return resumed


async def claim_and_run_if_github(job_doc: Dict[str, Any]) -> bool:
    """orphan claimer 调用：如果 job 是 github 平台则本 worker 启动。"""
    if job_doc.get("platform") != PLATFORM:
        return False
    job_id = job_doc["_id"]
    if job_id in _running_jobs:
        return False
    task = asyncio.create_task(run_job(job_id))
    _running_jobs[job_id] = task
    return True
