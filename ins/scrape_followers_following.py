"""
Instagram Followers & Following List Scraper（async）— 通过 Apify actor 抓取。

Apify actor: scraping_solutions~instagram-scraper-followers-following-no-cookies
注意：Apify 强制 resultsLimit >= 100，本地代码会截断到精确的 max_count。
"""

import logging
from datetime import datetime, timezone
from typing import Any, Dict

from .apify_client import run_actor

logger = logging.getLogger("social_enrich.ins")

ACTOR_ID = "scraping_solutions~instagram-scraper-followers-following-no-cookies"
APIFY_MIN_LIMIT = 100
APIFY_DEFAULT_MAX = 500_000


async def get_followers(username: str, max_count: int = 0) -> Dict[str, Any]:
    """获取 Instagram 用户粉丝列表。

    Args:
        username: Instagram 用户名（不带 @）。
        max_count: 最大粉丝数，0 表示全部。
    """
    result: Dict[str, Any] = {
        "username": username,
        "followers": [],
        "followers_count": 0,
        "success": False,
        "error": None,
        "fetched_at": datetime.now(timezone.utc).isoformat(),
    }

    apify_limit = max(max_count, APIFY_MIN_LIMIT) if max_count > 0 else APIFY_DEFAULT_MAX

    payload = {
        "Account": [username],
        "resultsLimit": apify_limit,
        "dataToScrape": "Followers",
    }

    logger.info("get_followers username=%s max=%s", username, max_count or "all")

    try:
        items = await run_actor(ACTOR_ID, payload, timeout=300)
        followers = items if isinstance(items, list) else []
        if max_count > 0:
            followers = followers[:max_count]
        result["followers"] = followers
        result["followers_count"] = len(followers)
        result["success"] = True
    except Exception as e:
        logger.error("get_followers failed username=%s error=%s", username, e)
        result["error"] = str(e)

    return result


async def get_following(username: str, max_count: int = 0) -> Dict[str, Any]:
    """获取 Instagram 用户关注列表。

    Args:
        username: Instagram 用户名（不带 @）。
        max_count: 最大关注数，0 表示全部。
    """
    result: Dict[str, Any] = {
        "username": username,
        "following": [],
        "following_count": 0,
        "success": False,
        "error": None,
        "fetched_at": datetime.now(timezone.utc).isoformat(),
    }

    apify_limit = max(max_count, APIFY_MIN_LIMIT) if max_count > 0 else APIFY_DEFAULT_MAX

    payload = {
        "Account": [username],
        "resultsLimit": apify_limit,
        "dataToScrape": "Followings",
    }

    logger.info("get_following username=%s max=%s", username, max_count or "all")

    try:
        items = await run_actor(ACTOR_ID, payload, timeout=300)
        following = items if isinstance(items, list) else []
        if max_count > 0:
            following = following[:max_count]
        result["following"] = following
        result["following_count"] = len(following)
        result["success"] = True
    except Exception as e:
        logger.error("get_following failed username=%s error=%s", username, e)
        result["error"] = str(e)

    return result
