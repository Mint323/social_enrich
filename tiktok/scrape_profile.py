"""TikTok Profile Scraper（async）— 通过 scrape.do 获取用户画像。

底层 HTTP 调用使用 requests（在线程池中调度）以复用同步的 hydration 解析逻辑。
"""

import asyncio
import logging
from typing import Any, Dict

from .scrapedo_client import (
    fetch_profile_raw,
    parse_profile,
    redact_token,
    utcnow_iso,
)

logger = logging.getLogger("social_enrich.tiktok")


def _get_profile_sync(username: str) -> Dict[str, Any]:
    result: Dict[str, Any] = {
        "username": username,
        "profile": None,
        "success": False,
        "error": None,
        "fetched_at": utcnow_iso(),
    }
    logger.info("get_profile username=%s", username)
    try:
        user_info = fetch_profile_raw(username)
        result["profile"] = parse_profile(user_info)
        result["success"] = True
        logger.info(
            "get_profile success username=%s followers=%s videos=%s",
            username,
            result["profile"].get("follower_count"),
            result["profile"].get("video_count"),
        )
    except Exception as e:
        msg = redact_token(str(e))
        logger.error("get_profile failed username=%s error=%s", username, msg)
        result["error"] = msg
    return result


async def get_profile(username: str) -> Dict[str, Any]:
    """获取 TikTok 用户 profile（1 credit, ~3s）。"""
    return await asyncio.to_thread(_get_profile_sync, username)
