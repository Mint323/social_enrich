"""
X (Twitter) Tweets Scraper — 通过 Apify ScrapeBadger API 获取用户推文。
"""

import logging
from typing import Any, Dict

from .apify_client import run_actor, utcnow_iso

logger = logging.getLogger("social_enrich.x")

ACTOR_ID = "scrape.badger~twitter-user-scraper"


async def get_latest_tweets(username: str, max_results: int = 0) -> Dict[str, Any]:
    """Get user's latest tweets. max_results=0 means all."""
    effective_max = max_results if max_results > 0 else 999_999_999
    result: Dict[str, Any] = {
        "username": username,
        "tweets": [],
        "tweet_count": 0,
        "success": False,
        "error": None,
        "fetched_at": utcnow_iso(),
    }
    logger.info("get_latest_tweets username=%s max_results=%s", username, max_results or "all")
    try:
        items = await run_actor(
            ACTOR_ID,
            {"mode": "Get User Latest Tweets", "username": username, "max_results": effective_max},
            timeout=180,
        )
        result["tweets"] = items if isinstance(items, list) else []
        result["tweet_count"] = len(result["tweets"])
        result["success"] = True
    except Exception as e:
        logger.error("get_latest_tweets failed username=%s error=%s", username, e)
        result["error"] = str(e)
    return result
