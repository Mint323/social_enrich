"""Instagram Profile Scraper（async）— 通过 scrape.do 获取用户画像。"""

import logging
from datetime import datetime, timezone
from typing import Any, Dict, Optional

import httpx

from .scrape_do_client import AdaptiveConcurrency, fetch_profile_raw

logger = logging.getLogger("social_enrich.ins")


def _normalize_profile(raw_user: Dict[str, Any]) -> Dict[str, Any]:
    followed_by = raw_user.get("edge_followed_by") or {}
    follow = raw_user.get("edge_follow") or {}
    timeline = raw_user.get("edge_owner_to_timeline_media") or {}
    felix = raw_user.get("edge_felix_video_timeline") or {}

    return {
        "id": raw_user.get("id"),
        "username": raw_user.get("username"),
        "full_name": raw_user.get("full_name"),
        "biography": raw_user.get("biography"),
        "external_url": raw_user.get("external_url"),
        "followers_count": followed_by.get("count"),
        "following_count": follow.get("count"),
        "posts_count": timeline.get("count"),
        "reels_count": felix.get("count"),
        "is_verified": raw_user.get("is_verified"),
        "is_private": raw_user.get("is_private"),
        "is_business_account": raw_user.get("is_business_account"),
        "business_category_name": raw_user.get("business_category_name"),
        "category_name": raw_user.get("category_name"),
        "business_email": raw_user.get("business_email"),
        "business_phone_number": raw_user.get("business_phone_number"),
        "profile_pic_url": raw_user.get("profile_pic_url"),
        "profile_pic_url_hd": raw_user.get("profile_pic_url_hd"),
        "bio_links": [
            link.get("url") for link in (raw_user.get("bio_links") or [])
        ],
        "pronouns": raw_user.get("pronouns"),
        "highlight_reel_count": raw_user.get("highlight_reel_count"),
        "has_channel": raw_user.get("has_channel"),
        "is_joined_recently": raw_user.get("is_joined_recently"),
        "connected_fb_page": raw_user.get("connected_fb_page"),
        "fbid": raw_user.get("fbid"),
    }


async def get_profile(
    username: str,
    *,
    client: Optional[httpx.AsyncClient] = None,
    adaptive: Optional[AdaptiveConcurrency] = None,
) -> Dict[str, Any]:
    """获取 Instagram 用户画像。

    Args:
        username: Instagram 用户名（不带 @）。
        client: 可选的共享 httpx.AsyncClient。
        adaptive: 可选的自适应并发控制。

    Returns:
        包含 profile / success / error / fetched_at 的结构化字典。
    """
    result: Dict[str, Any] = {
        "username": username,
        "profile": None,
        "success": False,
        "error": None,
        "fetched_at": datetime.now(timezone.utc).isoformat(),
    }
    logger.info("get_profile username=%s", username)

    own_client = False
    if client is None:
        client = httpx.AsyncClient(limits=httpx.Limits(max_connections=4))
        own_client = True

    try:
        raw_user = await fetch_profile_raw(username, client=client, adaptive=adaptive)
        if raw_user is None:
            result["error"] = "user not found or fetch failed"
            return result
        result["profile"] = _normalize_profile(raw_user)
        result["success"] = True
        logger.info(
            "get_profile success username=%s followers=%s",
            username, result["profile"].get("followers_count"),
        )
    except Exception as e:
        logger.error("get_profile failed username=%s error=%s", username, e)
        result["error"] = str(e)
    finally:
        if own_client:
            await client.aclose()

    return result
