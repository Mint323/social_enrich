"""GitHub Following Scraper（async）— 全部 following 列表。"""

import logging
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Dict, List, Optional

import httpx

from .http_client import AdaptiveConcurrency
from .scrape_followers import _list_paginated_users  # 复用通用分页

logger = logging.getLogger("social_enrich.github")

PageCallback = Callable[[List[Dict[str, Any]], int], Awaitable[None]]


async def get_following(
    username: str,
    max_count: int = 0,
    *,
    client: Optional[httpx.AsyncClient] = None,
    adaptive: Optional[AdaptiveConcurrency] = None,
    on_page: Optional[PageCallback] = None,
    start_idx: int = 0,
    accumulate: bool = True,
) -> Dict[str, Any]:
    """获取用户全部 following；max_count=0 表示全部。"""
    result: Dict[str, Any] = {
        "username": username,
        "following": [],
        "following_count": 0,
        "success": False,
        "error": None,
        "fetched_at": datetime.now(timezone.utc).isoformat(),
    }
    logger.info("get_following username=%s max=%s", username, max_count or "all")

    own_client = False
    if client is None:
        client = httpx.AsyncClient(limits=httpx.Limits(max_connections=4))
        own_client = True

    try:
        users = await _list_paginated_users(
            username, client,
            label="following",
            api_path=f"/users/{username}/following",
            max_count=max_count,
            adaptive=adaptive,
            on_page=on_page,
            start_idx=start_idx,
            accumulate=accumulate,
        )
        result["following"] = users if accumulate else []
        result["following_count"] = len(users) if accumulate else None
        result["success"] = True
    except Exception as e:
        logger.error("get_following failed username=%s error=%s", username, e)
        result["error"] = str(e)
    finally:
        if own_client:
            await client.aclose()

    return result
