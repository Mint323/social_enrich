"""TikTok Followers & Following List Scraper（async）— 通过 Apify actor 抓取。

Apify actor: scraping_solutions/tiktok-followers-following-scraper
"""

import logging
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from .apify_client import run_actor

logger = logging.getLogger("social_enrich.tiktok")

ACTOR_ID = "scraping_solutions/tiktok-followers-following-scraper"


def _utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


async def get_followers(
    username: str,
    max_count: int = 0,
) -> Dict[str, Any]:
    """获取 TikTok 用户的 followers 列表。

    Args:
        username: TikTok 用户名（不带 @）。
        max_count: 最大返回数量，0 = 全部。
                   注：actor 仍按全量爬取计费，此参数仅截断本地返回。
    """
    result: Dict[str, Any] = {
        "username": username,
        "followers": [],
        "followers_count": 0,
        "success": False,
        "error": None,
        "fetched_at": _utcnow_iso(),
    }

    payload: Dict[str, Any] = {
        "Account": [username],
        "dataToScrape": "Followers",
    }
    if max_count and max_count > 0:
        payload["resultsLimit"] = max_count
        payload["maxItems"] = max_count

    logger.info(
        "get_followers username=%s max=%s", username, max_count or "all",
    )

    try:
        items = await run_actor(ACTOR_ID, payload, timeout=300)
        items = items if isinstance(items, list) else []
        if max_count and len(items) > max_count:
            items = items[:max_count]
        result["followers"] = items
        result["followers_count"] = len(items)
        result["success"] = True
    except Exception as e:
        logger.error("get_followers failed username=%s error=%s", username, e)
        result["error"] = str(e)

    return result


async def get_following(
    username: str,
    max_count: int = 0,
) -> Dict[str, Any]:
    """获取 TikTok 用户的 following 列表。

    Args:
        username: TikTok 用户名（不带 @）。
        max_count: 最大返回数量，0 = 全部。
                   注：actor 仍按全量爬取计费，此参数仅截断本地返回。
    """
    result: Dict[str, Any] = {
        "username": username,
        "following": [],
        "following_count": 0,
        "success": False,
        "error": None,
        "fetched_at": _utcnow_iso(),
    }

    payload: Dict[str, Any] = {
        "Account": [username],
        "dataToScrape": "Followings",
    }
    if max_count and max_count > 0:
        payload["resultsLimit"] = max_count
        payload["maxItems"] = max_count

    logger.info(
        "get_following username=%s max=%s", username, max_count or "all",
    )

    try:
        items = await run_actor(ACTOR_ID, payload, timeout=300)
        items = items if isinstance(items, list) else []
        if max_count and len(items) > max_count:
            items = items[:max_count]
        result["following"] = items
        result["following_count"] = len(items)
        result["success"] = True
    except Exception as e:
        logger.error("get_following failed username=%s error=%s", username, e)
        result["error"] = str(e)

    return result
