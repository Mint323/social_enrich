"""
X (Twitter) Followers & Following List Scraper via Apify KaitoEasyAPI.
"""

import logging
from typing import Any, Dict

from .apify_client import run_actor, utcnow_iso

logger = logging.getLogger("social_enrich.x")

ACTOR_ID = "kaitoeasyapi~premium-x-follower-scraper-following-data"


async def get_followers(username: str, max_count: int = 0) -> Dict[str, Any]:
    """Get followers for a given username. max_count=0 means all."""
    effective_max = max_count if max_count > 0 else 999_999_999
    result: Dict[str, Any] = {
        "username": username,
        "followers": [],
        "followers_count": 0,
        "success": False,
        "error": None,
        "fetched_at": utcnow_iso(),
    }
    payload = {
        "user_names": [username],
        "user_ids": [],
        "getFollowers": True,
        "getFollowing": False,
        "maxFollowers": effective_max,
        "maxFollowings": 200,
    }
    logger.info("get_followers username=%s max=%s", username, max_count or "all")
    try:
        items = await run_actor(ACTOR_ID, payload, timeout=1200)
        result["followers"] = items if isinstance(items, list) else []
        result["followers_count"] = len(result["followers"])
        result["success"] = True
    except Exception as e:
        logger.error("get_followers failed username=%s error=%s", username, e)
        result["error"] = str(e)
    return result


async def get_following(username: str, max_count: int = 0) -> Dict[str, Any]:
    """Get following for a given username. max_count=0 means all."""
    effective_max = max_count if max_count > 0 else 999_999_999
    result: Dict[str, Any] = {
        "username": username,
        "following": [],
        "following_count": 0,
        "success": False,
        "error": None,
        "fetched_at": utcnow_iso(),
    }
    payload = {
        "user_names": [username],
        "user_ids": [],
        "getFollowers": False,
        "getFollowing": True,
        "maxFollowers": 200,
        "maxFollowings": effective_max,
    }
    logger.info("get_following username=%s max=%s", username, max_count or "all")
    try:
        items = await run_actor(ACTOR_ID, payload, timeout=1200)
        result["following"] = items if isinstance(items, list) else []
        result["following_count"] = len(result["following"])
        result["success"] = True
    except Exception as e:
        logger.error("get_following failed username=%s error=%s", username, e)
        result["error"] = str(e)
    return result
