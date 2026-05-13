"""
社媒 enrich — 统一 MongoDB 层（支持 X / GitHub / Instagram / TikTok 四个平台的 Job 系统）。

Collections:
    jobs                       — 多平台 job 生命周期 + 分布式锁
    profile_results            — X 平台 profile 任务结果（保留 scrape_x 兼容）
    profile_cache              — X profile TTL 缓存
    github_results             — GitHub 任务的 per-target 状态/payload
    github_list_items          — GitHub list 类任务（followers/following/repos）的逐项流式落库
    github_cache               — GitHub TTL 缓存（暂用于 profile）
    social_profile_results     — 通用 profile 任务结果（platform 维度区分；目前用于 IG / TikTok）
    social_profile_cache       — 通用 profile TTL 缓存（_id = "platform:username"）

多 worker 安全：jobs 使用原子 findOneAndUpdate 进行所有权切换。
"""

import asyncio
import logging
import os
import socket
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, AsyncIterator, Dict, List, Literal, Optional, Set

from dotenv import load_dotenv
from motor.motor_asyncio import AsyncIOMotorClient, AsyncIOMotorDatabase

_PROJECT_ROOT = Path(__file__).resolve().parent
load_dotenv(_PROJECT_ROOT / ".env")

logger = logging.getLogger("social_enrich")

_client: Optional[AsyncIOMotorClient] = None
_db: Optional[AsyncIOMotorDatabase] = None

MONGODB_URI: str = os.getenv("MONGODB_URI", "mongodb://127.0.0.1:27017/")
MONGODB_DATABASE: str = os.getenv("MONGODB_DATABASE", "social_enrich")
PROFILE_CACHE_TTL: int = int(os.getenv("PROFILE_CACHE_TTL", "3600"))
GITHUB_CACHE_TTL: int = int(os.getenv("GITHUB_CACHE_TTL", "3600"))
SOCIAL_PROFILE_CACHE_TTL: int = int(os.getenv("SOCIAL_PROFILE_CACHE_TTL", "3600"))
JOB_HEARTBEAT_TIMEOUT: int = int(os.getenv("JOB_HEARTBEAT_TIMEOUT", "60"))

WORKER_ID = f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:6]}"

Platform = Literal["x", "github", "ins", "tiktok"]
GithubTaskType = Literal["profile", "repos", "followers", "following"]

# 走通用 profile job 引擎的平台
SOCIAL_PROFILE_PLATFORMS: tuple = ("ins", "tiktok", "youtube")


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


# ───────────────── Bootstrap ─────────────────


async def init_db() -> AsyncIOMotorDatabase:
    """初始化 Motor 客户端并创建索引（server startup 调用）。"""
    global _client, _db
    uri = MONGODB_URI or os.getenv("MONGODB_URI", "mongodb://127.0.0.1:27017/")
    db_name = MONGODB_DATABASE or os.getenv("MONGODB_DATABASE", "social_enrich")
    _client = AsyncIOMotorClient(uri)
    _db = _client[db_name]
    logger.info(
        "MongoDB connected: %s / %s (worker=%s)",
        uri.split("@")[-1], db_name, WORKER_ID,
    )

    # jobs (multi-platform)
    await _db.jobs.create_index([("status", 1), ("created_at", -1)], background=True)
    await _db.jobs.create_index([("status", 1), ("heartbeat_at", 1)], background=True)
    await _db.jobs.create_index([("platform", 1), ("task_type", 1), ("status", 1)], background=True)

    # X profile results (kept for compatibility)
    await _db.profile_results.create_index(
        [("job_id", 1), ("username", 1)], unique=True, background=True,
    )
    await _db.profile_results.create_index([("job_id", 1), ("status", 1)], background=True)
    await _db.profile_results.create_index([("job_id", 1), ("fetched_at", 1)], background=True)
    await _db.profile_cache.create_index(
        "cached_at", expireAfterSeconds=PROFILE_CACHE_TTL, background=True,
    )

    # GitHub results
    await _db.github_results.create_index(
        [("job_id", 1), ("target_username", 1)], unique=True, background=True,
    )
    await _db.github_results.create_index([("job_id", 1), ("status", 1)], background=True)
    await _db.github_results.create_index([("job_id", 1), ("fetched_at", 1)], background=True)
    await _db.github_list_items.create_index(
        [("job_id", 1), ("target_username", 1), ("idx", 1)],
        unique=True, background=True,
    )
    await _db.github_list_items.create_index(
        [("job_id", 1), ("target_username", 1)], background=True,
    )
    await _db.github_cache.create_index(
        "cached_at", expireAfterSeconds=GITHUB_CACHE_TTL, background=True,
    )

    # 通用 profile（IG / TikTok / 未来平台）
    await _db.social_profile_results.create_index(
        [("job_id", 1), ("platform", 1), ("username", 1)],
        unique=True, background=True,
    )
    await _db.social_profile_results.create_index(
        [("job_id", 1), ("status", 1)], background=True,
    )
    await _db.social_profile_results.create_index(
        [("job_id", 1), ("fetched_at", 1)], background=True,
    )
    await _db.social_profile_cache.create_index(
        "cached_at", expireAfterSeconds=SOCIAL_PROFILE_CACHE_TTL, background=True,
    )

    logger.info(
        "MongoDB indexes ensured "
        "(profile_cache TTL=%ds github_cache TTL=%ds social_profile_cache TTL=%ds)",
        PROFILE_CACHE_TTL, GITHUB_CACHE_TTL, SOCIAL_PROFILE_CACHE_TTL,
    )
    return _db


def get_db() -> AsyncIOMotorDatabase:
    if _db is None:
        raise RuntimeError("Database not initialized. Call init_db() first.")
    return _db


async def close_db() -> None:
    global _client, _db
    if _client:
        _client.close()
        _client = None
        _db = None


# ═════════════════════════════════════════════════════════════════════
#                              JOBS
# ═════════════════════════════════════════════════════════════════════


async def create_job(
    targets: List[str],
    concurrency: int,
    *,
    platform: Platform,
    task_type: str,
    params: Optional[Dict[str, Any]] = None,
) -> str:
    """创建 job，返回 job_id。targets 已去重。"""
    job_id = f"job_{uuid.uuid4().hex[:12]}"
    doc = {
        "_id": job_id,
        "platform": platform,
        "task_type": task_type,
        "status": "submitted",
        "targets": targets,
        "total": len(targets),
        "done": 0,
        "failed": 0,
        "concurrency": concurrency,
        "params": params or {},
        "owner": None,
        "heartbeat_at": None,
        "created_at": _utcnow(),
        "started_at": None,
        "completed_at": None,
        "error": None,
    }
    await get_db().jobs.insert_one(doc)
    logger.info(
        "job created: %s platform=%s task=%s total=%d concurrency=%d",
        job_id, platform, task_type, len(targets), concurrency,
    )
    return job_id


async def get_job(job_id: str) -> Optional[Dict[str, Any]]:
    return await get_db().jobs.find_one({"_id": job_id})


async def list_jobs(
    *,
    status: Optional[str] = None,
    platform: Optional[Platform] = None,
    task_type: Optional[str] = None,
    limit: int = 50,
) -> List[Dict[str, Any]]:
    query: Dict[str, Any] = {}
    if status:
        query["status"] = status
    if platform:
        query["platform"] = platform
    if task_type:
        query["task_type"] = task_type
    cursor = get_db().jobs.find(query).sort("created_at", -1).limit(limit)
    return await cursor.to_list(length=limit)


async def update_job(job_id: str, **fields) -> None:
    await get_db().jobs.update_one({"_id": job_id}, {"$set": fields})


async def increment_job_progress(job_id: str, success_delta: int = 0, fail_delta: int = 0) -> None:
    inc: Dict[str, int] = {}
    if success_delta or fail_delta:
        inc["done"] = success_delta + fail_delta
    if fail_delta:
        inc["failed"] = fail_delta
    if not inc:
        return
    await get_db().jobs.update_one({"_id": job_id}, {"$inc": inc})


async def claim_job(job_id: str) -> bool:
    res = await get_db().jobs.find_one_and_update(
        {"_id": job_id, "status": "submitted"},
        {"$set": {
            "status": "running",
            "owner": WORKER_ID,
            "started_at": _utcnow(),
            "heartbeat_at": _utcnow(),
        }},
    )
    return res is not None


async def claim_orphaned_job() -> Optional[Dict[str, Any]]:
    cutoff = _utcnow() - timedelta(seconds=JOB_HEARTBEAT_TIMEOUT)
    return await get_db().jobs.find_one_and_update(
        {
            "status": "running",
            "$or": [
                {"heartbeat_at": {"$lt": cutoff}},
                {"heartbeat_at": None},
            ],
        },
        {"$set": {"owner": WORKER_ID, "heartbeat_at": _utcnow()}},
        return_document=True,
    )


async def claim_next_submitted_job() -> Optional[Dict[str, Any]]:
    return await get_db().jobs.find_one_and_update(
        {"status": "submitted"},
        {"$set": {
            "status": "running",
            "owner": WORKER_ID,
            "started_at": _utcnow(),
            "heartbeat_at": _utcnow(),
        }},
        sort=[("created_at", 1)],
        return_document=True,
    )


async def heartbeat_job(job_id: str) -> bool:
    res = await get_db().jobs.update_one(
        {"_id": job_id, "owner": WORKER_ID},
        {"$set": {"heartbeat_at": _utcnow()}},
    )
    return res.modified_count > 0


async def find_my_jobs() -> List[Dict[str, Any]]:
    cursor = get_db().jobs.find({"status": "running", "owner": WORKER_ID}).sort("created_at", 1)
    return await cursor.to_list(length=1000)


# ═════════════════════════════════════════════════════════════════════
#                  X PROFILE RESULTS (legacy, kept for X)
# ═════════════════════════════════════════════════════════════════════


async def save_profile_result(
    job_id: str,
    username: str,
    profile: Optional[Dict] = None,
    error: Optional[str] = None,
) -> None:
    status = "success" if profile else "failed"
    await get_db().profile_results.update_one(
        {"job_id": job_id, "username": username},
        {"$set": {
            "status": status,
            "profile": profile,
            "error": error,
            "fetched_at": _utcnow(),
        }},
        upsert=True,
    )


async def save_profile_results_bulk(
    job_id: str,
    items: List[Dict[str, Any]],
) -> None:
    if not items:
        return
    from pymongo import UpdateOne
    now = _utcnow()
    ops = []
    for it in items:
        username = it["username"]
        profile = it.get("profile")
        error = it.get("error")
        status = "success" if profile else "failed"
        ops.append(
            UpdateOne(
                {"job_id": job_id, "username": username},
                {"$set": {
                    "status": status,
                    "profile": profile,
                    "error": error,
                    "fetched_at": now,
                }},
                upsert=True,
            )
        )
    await get_db().profile_results.bulk_write(ops, ordered=False)


async def get_completed_usernames(job_id: str) -> Set[str]:
    cursor = get_db().profile_results.find(
        {"job_id": job_id}, {"username": 1, "_id": 0},
    )
    docs = await cursor.to_list(length=None)
    return {d["username"] for d in docs}


async def get_job_results(
    job_id: str,
    skip: int = 0,
    limit: int = 100,
) -> List[Dict[str, Any]]:
    """X 平台：分页拉 profile 结果。"""
    cursor = (
        get_db()
        .profile_results.find({"job_id": job_id}, {"_id": 0})
        .skip(skip)
        .limit(limit)
    )
    return await cursor.to_list(length=limit)


async def count_job_results(job_id: str) -> int:
    return await get_db().profile_results.count_documents({"job_id": job_id})


async def get_new_results_since(
    job_id: str,
    after: datetime,
    limit: int = 100,
) -> List[Dict[str, Any]]:
    cursor = (
        get_db()
        .profile_results.find(
            {"job_id": job_id, "fetched_at": {"$gt": after}},
            {"_id": 0},
        )
        .sort("fetched_at", 1)
        .limit(limit)
    )
    return await cursor.to_list(length=limit)


async def watch_job_results(job_id: str) -> AsyncIterator[Dict[str, Any]]:
    pipeline = [
        {"$match": {
            "operationType": {"$in": ["insert", "update"]},
            "fullDocument.job_id": job_id,
        }},
    ]
    async with get_db().profile_results.watch(
        pipeline, full_document="updateLookup",
    ) as stream:
        async for change in stream:
            doc = change.get("fullDocument")
            if doc:
                doc.pop("_id", None)
                yield doc


# ═════════════════════════════════════════════════════════════════════
#                       X PROFILE CACHE
# ═════════════════════════════════════════════════════════════════════


async def get_cached_profile(username: str) -> Optional[Dict[str, Any]]:
    doc = await get_db().profile_cache.find_one({"_id": username})
    return doc.get("profile") if doc else None


async def set_cached_profile(username: str, profile: Dict[str, Any]) -> None:
    await get_db().profile_cache.update_one(
        {"_id": username},
        {"$set": {"profile": profile, "cached_at": _utcnow()}},
        upsert=True,
    )


async def get_cached_profiles_bulk(usernames: List[str]) -> Dict[str, Dict[str, Any]]:
    if not usernames:
        return {}
    cursor = get_db().profile_cache.find({"_id": {"$in": usernames}})
    out: Dict[str, Dict[str, Any]] = {}
    async for doc in cursor:
        if doc.get("profile"):
            out[doc["_id"]] = doc["profile"]
    return out


async def set_cached_profiles_bulk(items: List[Dict[str, Any]]) -> None:
    if not items:
        return
    from pymongo import UpdateOne
    now = _utcnow()
    ops = [
        UpdateOne(
            {"_id": it["username"]},
            {"$set": {"profile": it["profile"], "cached_at": now}},
            upsert=True,
        )
        for it in items if it.get("profile")
    ]
    if ops:
        await get_db().profile_cache.bulk_write(ops, ordered=False)


# ═════════════════════════════════════════════════════════════════════
#                       GITHUB RESULTS (per target)
# ═════════════════════════════════════════════════════════════════════


async def upsert_github_target(
    job_id: str,
    target_username: str,
    *,
    task_type: str,
    status: str,
    payload: Optional[Dict[str, Any]] = None,
    count: int = 0,
    error: Optional[str] = None,
) -> None:
    """更新某个 GitHub target 的整体状态（profile / repos / followers / following 通用）。"""
    await get_db().github_results.update_one(
        {"job_id": job_id, "target_username": target_username},
        {"$set": {
            "task_type": task_type,
            "status": status,
            "payload": payload,
            "count": count,
            "error": error,
            "fetched_at": _utcnow(),
        }},
        upsert=True,
    )


async def get_completed_github_targets(job_id: str) -> Set[str]:
    """断点续抓：返回该 job 已成功完成的 target_username 集合。"""
    cursor = get_db().github_results.find(
        {"job_id": job_id, "status": "success"},
        {"target_username": 1, "_id": 0},
    )
    docs = await cursor.to_list(length=None)
    return {d["target_username"] for d in docs}


async def get_github_results(
    job_id: str,
    *,
    skip: int = 0,
    limit: int = 100,
) -> List[Dict[str, Any]]:
    cursor = (
        get_db()
        .github_results.find({"job_id": job_id}, {"_id": 0})
        .sort("fetched_at", 1)
        .skip(skip)
        .limit(limit)
    )
    return await cursor.to_list(length=limit)


async def count_github_results(job_id: str) -> int:
    return await get_db().github_results.count_documents({"job_id": job_id})


async def get_new_github_results_since(
    job_id: str,
    after: datetime,
    limit: int = 100,
) -> List[Dict[str, Any]]:
    cursor = (
        get_db()
        .github_results.find(
            {"job_id": job_id, "fetched_at": {"$gt": after}},
            {"_id": 0},
        )
        .sort("fetched_at", 1)
        .limit(limit)
    )
    return await cursor.to_list(length=limit)


# ═════════════════════════════════════════════════════════════════════
#                  GITHUB LIST ITEMS (followers / following / repos 流式落库)
# ═════════════════════════════════════════════════════════════════════


async def save_github_list_items_bulk(
    job_id: str,
    target_username: str,
    items: List[Dict[str, Any]],
    *,
    start_idx: int,
) -> int:
    """批量插入 list items，按 idx 编号，避免单 doc 超 16MB 限制。

    items 中每条已是 dict；start_idx 是当前批次的起始全局 idx（实现去重 + 续传）。
    返回成功插入条数。
    """
    if not items:
        return 0
    from pymongo import UpdateOne
    ops = []
    for offset, item in enumerate(items):
        idx = start_idx + offset
        ops.append(
            UpdateOne(
                {"job_id": job_id, "target_username": target_username, "idx": idx},
                {"$set": {
                    "job_id": job_id,
                    "target_username": target_username,
                    "idx": idx,
                    "item": item,
                }},
                upsert=True,
            )
        )
    res = await get_db().github_list_items.bulk_write(ops, ordered=False)
    return (res.upserted_count or 0) + (res.modified_count or 0)


async def count_github_list_items(job_id: str, target_username: str) -> int:
    return await get_db().github_list_items.count_documents(
        {"job_id": job_id, "target_username": target_username}
    )


async def get_github_list_items(
    job_id: str,
    target_username: str,
    *,
    skip: int = 0,
    limit: int = 100,
) -> List[Dict[str, Any]]:
    cursor = (
        get_db()
        .github_list_items.find(
            {"job_id": job_id, "target_username": target_username},
            {"_id": 0},
        )
        .sort("idx", 1)
        .skip(skip)
        .limit(limit)
    )
    docs = await cursor.to_list(length=limit)
    return docs


async def watch_github_results(job_id: str) -> AsyncIterator[Dict[str, Any]]:
    """Mongo Change Streams 订阅 GitHub job 的 target 状态变更。"""
    pipeline = [
        {"$match": {
            "operationType": {"$in": ["insert", "update"]},
            "fullDocument.job_id": job_id,
        }},
    ]
    async with get_db().github_results.watch(
        pipeline, full_document="updateLookup",
    ) as stream:
        async for change in stream:
            doc = change.get("fullDocument")
            if doc:
                doc.pop("_id", None)
                yield doc


# ═════════════════════════════════════════════════════════════════════
#                       GITHUB CACHE
# ═════════════════════════════════════════════════════════════════════


async def get_cached_github(target: str, task_type: str) -> Optional[Dict[str, Any]]:
    doc = await get_db().github_cache.find_one({"_id": f"{task_type}:{target}"})
    return doc.get("payload") if doc else None


async def set_cached_github(target: str, task_type: str, payload: Dict[str, Any]) -> None:
    await get_db().github_cache.update_one(
        {"_id": f"{task_type}:{target}"},
        {"$set": {"payload": payload, "cached_at": _utcnow()}},
        upsert=True,
    )


# ═════════════════════════════════════════════════════════════════════
#       SOCIAL PROFILE RESULTS / CACHE （通用：IG / TikTok / ...）
# ═════════════════════════════════════════════════════════════════════


async def save_social_profile_result(
    platform: str,
    job_id: str,
    username: str,
    *,
    profile: Optional[Dict[str, Any]] = None,
    error: Optional[str] = None,
) -> None:
    status = "success" if profile else "failed"
    await get_db().social_profile_results.update_one(
        {"job_id": job_id, "platform": platform, "username": username},
        {"$set": {
            "job_id": job_id,
            "platform": platform,
            "username": username,
            "status": status,
            "profile": profile,
            "error": error,
            "fetched_at": _utcnow(),
        }},
        upsert=True,
    )


async def save_social_profile_results_bulk(
    platform: str,
    job_id: str,
    items: List[Dict[str, Any]],
) -> None:
    if not items:
        return
    from pymongo import UpdateOne
    now = _utcnow()
    ops = []
    for it in items:
        username = it["username"]
        profile = it.get("profile")
        error = it.get("error")
        status = "success" if profile else "failed"
        ops.append(
            UpdateOne(
                {"job_id": job_id, "platform": platform, "username": username},
                {"$set": {
                    "job_id": job_id,
                    "platform": platform,
                    "username": username,
                    "status": status,
                    "profile": profile,
                    "error": error,
                    "fetched_at": now,
                }},
                upsert=True,
            )
        )
    await get_db().social_profile_results.bulk_write(ops, ordered=False)


async def get_completed_social_targets(platform: str, job_id: str) -> Set[str]:
    """断点续抓：返回该 job 已成功完成的 username 集合。"""
    cursor = get_db().social_profile_results.find(
        {"job_id": job_id, "platform": platform, "status": "success"},
        {"username": 1, "_id": 0},
    )
    docs = await cursor.to_list(length=None)
    return {d["username"] for d in docs}


async def get_social_profile_results(
    job_id: str,
    platform: str,
    *,
    skip: int = 0,
    limit: int = 100,
) -> List[Dict[str, Any]]:
    cursor = (
        get_db()
        .social_profile_results.find(
            {"job_id": job_id, "platform": platform},
            {"_id": 0},
        )
        .sort("fetched_at", 1)
        .skip(skip)
        .limit(limit)
    )
    return await cursor.to_list(length=limit)


async def count_social_profile_results(
    job_id: str,
    platform: str,
    *,
    status: Optional[str] = None,
) -> int:
    q: Dict[str, Any] = {"job_id": job_id, "platform": platform}
    if status:
        q["status"] = status
    return await get_db().social_profile_results.count_documents(q)


async def get_new_social_results_since(
    job_id: str,
    platform: str,
    after: datetime,
    limit: int = 100,
) -> List[Dict[str, Any]]:
    cursor = (
        get_db()
        .social_profile_results.find(
            {
                "job_id": job_id,
                "platform": platform,
                "fetched_at": {"$gt": after},
            },
            {"_id": 0},
        )
        .sort("fetched_at", 1)
        .limit(limit)
    )
    return await cursor.to_list(length=limit)


async def watch_social_profile_results(
    job_id: str,
    platform: str,
) -> AsyncIterator[Dict[str, Any]]:
    pipeline = [
        {"$match": {
            "operationType": {"$in": ["insert", "update"]},
            "fullDocument.job_id": job_id,
            "fullDocument.platform": platform,
        }},
    ]
    async with get_db().social_profile_results.watch(
        pipeline, full_document="updateLookup",
    ) as stream:
        async for change in stream:
            doc = change.get("fullDocument")
            if doc:
                doc.pop("_id", None)
                yield doc


async def get_cached_social_profile(
    platform: str, username: str,
) -> Optional[Dict[str, Any]]:
    doc = await get_db().social_profile_cache.find_one(
        {"_id": f"{platform}:{username}"}
    )
    return doc.get("profile") if doc else None


async def set_cached_social_profile(
    platform: str, username: str, profile: Dict[str, Any],
) -> None:
    await get_db().social_profile_cache.update_one(
        {"_id": f"{platform}:{username}"},
        {"$set": {
            "platform": platform,
            "username": username,
            "profile": profile,
            "cached_at": _utcnow(),
        }},
        upsert=True,
    )


async def get_cached_social_profiles_bulk(
    platform: str, usernames: List[str],
) -> Dict[str, Dict[str, Any]]:
    if not usernames:
        return {}
    ids = [f"{platform}:{u}" for u in usernames]
    cursor = get_db().social_profile_cache.find({"_id": {"$in": ids}})
    out: Dict[str, Dict[str, Any]] = {}
    prefix = f"{platform}:"
    async for doc in cursor:
        if doc.get("profile"):
            uid = doc["_id"]
            if uid.startswith(prefix):
                out[uid[len(prefix):]] = doc["profile"]
    return out
