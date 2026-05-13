"""GitHub Followers Scraper（async）— 全部 follower 列表。

支持流式 on_page 回调，便于 job 模式下边抓边落库（避免 OOM）。
"""

import logging
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Dict, List, Optional

import httpx

from .http_client import GITHUB_API_BASE, AdaptiveConcurrency, scrape_get

logger = logging.getLogger("social_enrich.github")

PageCallback = Callable[[List[Dict[str, Any]], int], Awaitable[None]]


def _normalize_user(u: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "login": u.get("login"),
        "id": u.get("id"),
        "html_url": u.get("html_url"),
        "avatar_url": u.get("avatar_url"),
        "type": u.get("type"),
    }


async def _list_paginated_users(
    username: str,
    client: httpx.AsyncClient,
    *,
    label: str,
    api_path: str,
    max_count: int = 0,
    adaptive: Optional[AdaptiveConcurrency] = None,
    on_page: Optional[PageCallback] = None,
    start_idx: int = 0,
    accumulate: bool = True,
) -> List[Dict[str, Any]]:
    """通用分页抓取：用于 followers / following。

    accumulate=False 时不在内存里堆全部结果（用于流式 job，避免 OOM）。
    """
    per_page = 100
    page = 1
    consecutive_errors = 0
    accumulated: List[Dict[str, Any]] = []
    accumulated_idx = start_idx
    url = f"{GITHUB_API_BASE}{api_path}"
    headers = {"Accept": "application/vnd.github+json"}

    while True:
        if max_count and (accumulated_idx - start_idx) >= max_count:
            break
        params = {"per_page": per_page, "page": page}
        try:
            resp, should_stop = await scrape_get(
                url, headers=headers, params=params,
                client=client, adaptive=adaptive,
            )
            if should_stop:
                break
            users = resp.json()
            if not isinstance(users, list) or not users:
                break

            page_items: List[Dict[str, Any]] = []
            for u in users:
                page_items.append(_normalize_user(u))
                if max_count and (accumulated_idx - start_idx + len(page_items)) >= max_count:
                    break

            if accumulate:
                accumulated.extend(page_items)
            if on_page and page_items:
                await on_page(page_items, accumulated_idx)
            accumulated_idx += len(page_items)

            logger.info(
                "  %s [%s] page %d: +%d (累计 %d)",
                label, username, page, len(page_items), accumulated_idx - start_idx,
            )

            consecutive_errors = 0
            if len(users) < per_page:
                break
            page += 1
        except Exception as e:
            consecutive_errors += 1
            logger.error(
                "%s [%s] page=%d 失败 (连续错误 %d): %s",
                label, username, page, consecutive_errors, e,
            )
            if consecutive_errors >= 3:
                logger.error(
                    "  %s [%s] 连续 %d 次失败，停止翻页（已收集 %d 条）",
                    label, username, consecutive_errors, accumulated_idx - start_idx,
                )
                break

    if max_count and accumulate and len(accumulated) > max_count:
        accumulated = accumulated[:max_count]
    return accumulated


async def get_followers(
    username: str,
    max_count: int = 0,
    *,
    client: Optional[httpx.AsyncClient] = None,
    adaptive: Optional[AdaptiveConcurrency] = None,
    on_page: Optional[PageCallback] = None,
    start_idx: int = 0,
    accumulate: bool = True,
) -> Dict[str, Any]:
    """获取用户全部 followers；max_count=0 表示全部。"""
    result: Dict[str, Any] = {
        "username": username,
        "followers": [],
        "followers_count": 0,
        "success": False,
        "error": None,
        "fetched_at": datetime.now(timezone.utc).isoformat(),
    }
    logger.info("get_followers username=%s max=%s", username, max_count or "all")

    own_client = False
    if client is None:
        client = httpx.AsyncClient(limits=httpx.Limits(max_connections=4))
        own_client = True

    try:
        users = await _list_paginated_users(
            username, client,
            label="followers",
            api_path=f"/users/{username}/followers",
            max_count=max_count,
            adaptive=adaptive,
            on_page=on_page,
            start_idx=start_idx,
            accumulate=accumulate,
        )
        result["followers"] = users if accumulate else []
        result["followers_count"] = len(users) if accumulate else None
        result["success"] = True
    except Exception as e:
        logger.error("get_followers failed username=%s error=%s", username, e)
        result["error"] = str(e)
    finally:
        if own_client:
            await client.aclose()

    return result
