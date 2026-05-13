"""
Instagram Posts Scraper（async）— 通过 scrape.do 分页抓取用户全部帖子。

两步流程:
    Step 1: GET /api/v1/users/web_profile_info/ 获取 user_id + 帖子总数
    Step 2: GET /api/v1/feed/user/{user_id}/ 分页抓取（max_id 翻页）

支持流式 on_page 回调，便于 job 模式下边抓边落库（避免 OOM）。
"""

import asyncio
import logging
import os
import random
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Dict, List, Optional

import httpx

from .scrape_do_client import (
    FEED_API_URL, AdaptiveConcurrency, fetch_profile_raw, scrape_get,
)

logger = logging.getLogger("social_enrich.ins")

POSTS_PER_PAGE = 12
PAGE_DELAY_MIN: float = float(os.environ.get("INS_PAGE_DELAY_MIN", "2"))
PAGE_DELAY_MAX: float = float(os.environ.get("INS_PAGE_DELAY_MAX", "5"))

PageCallback = Callable[[List[Dict[str, Any]], int], Awaitable[None]]


def _parse_post(item: Dict[str, Any]) -> Dict[str, Any]:
    """从 feed API 的 item 中提取结构化帖子数据。"""
    caption = item.get("caption")
    caption_text = caption.get("text") if isinstance(caption, dict) else None

    ts = item.get("taken_at")
    taken_at = (
        datetime.fromtimestamp(ts, tz=timezone.utc).isoformat() if ts else None
    )

    media_type = item.get("media_type")
    typename = {1: "Photo", 2: "Video", 8: "Carousel"}.get(media_type, "Unknown")

    children = None
    carousel_media = item.get("carousel_media")
    if carousel_media:
        children = []
        for c in carousel_media:
            child = {
                "id": c.get("id"),
                "media_type": c.get("media_type"),
                "is_video": c.get("media_type") == 2,
            }
            images = c.get("image_versions2", {}).get("candidates", [])
            if images:
                child["display_url"] = images[0].get("url")
            if child["is_video"]:
                videos = c.get("video_versions", [])
                if videos:
                    child["video_url"] = videos[0].get("url")
            children.append(child)

    display_url = None
    images = item.get("image_versions2", {}).get("candidates", [])
    if images:
        display_url = images[0].get("url")

    video_url = None
    if media_type == 2:
        videos = item.get("video_versions", [])
        if videos:
            video_url = videos[0].get("url")

    location = item.get("location")
    loc_data = None
    if location:
        loc_data = {
            "pk": location.get("pk"),
            "name": location.get("name"),
            "city": location.get("city"),
            "lng": location.get("lng"),
            "lat": location.get("lat"),
        }

    return {
        "id": item.get("id"),
        "pk": item.get("pk"),
        "shortcode": item.get("code"),
        "typename": typename,
        "media_type": media_type,
        "display_url": display_url,
        "is_video": media_type == 2,
        "video_url": video_url,
        "video_view_count": item.get("view_count") or item.get("video_view_count"),
        "video_duration": item.get("video_duration"),
        "caption": caption_text,
        "like_count": item.get("like_count"),
        "comment_count": item.get("comment_count"),
        "taken_at": taken_at,
        "taken_at_timestamp": ts,
        "location": loc_data,
        "children": children,
        "carousel_media_count": item.get("carousel_media_count"),
        "accessibility_caption": item.get("accessibility_caption"),
    }


async def _fetch_feed_page(
    user_id: str,
    max_id: Optional[str],
    *,
    client: httpx.AsyncClient,
    adaptive: Optional[AdaptiveConcurrency] = None,
) -> Dict[str, Any]:
    target_url = f"{FEED_API_URL}{user_id}/?count={POSTS_PER_PAGE}"
    if max_id:
        target_url += f"&max_id={max_id}"

    resp, should_stop = await scrape_get(target_url, client=client, adaptive=adaptive)
    if should_stop and resp.status_code == 404:
        raise RuntimeError("Feed API 404 (user/feed not found)")
    if resp.status_code != 200:
        raise RuntimeError(f"Feed API HTTP {resp.status_code}: {resp.text[:300]}")
    return resp.json()


async def get_posts(
    username: str,
    max_count: int = 0,
    *,
    client: Optional[httpx.AsyncClient] = None,
    adaptive: Optional[AdaptiveConcurrency] = None,
    on_page: Optional[PageCallback] = None,
    accumulate: bool = True,
) -> Dict[str, Any]:
    """获取用户全部帖子（Step 1 + Step 2 分页）。

    Args:
        username: Instagram 用户名（不带 @）。
        max_count: 最大抓取数，0 表示全部。
        client: 共享 httpx.AsyncClient（可选）。
        adaptive: 自适应并发控制（可选）。
        on_page: 每页回调 ``(posts: List, accumulated_idx: int) -> Awaitable[None]``，
                 用于边抓边落库；若设置 accumulate=False，结果不在内存累加。
        accumulate: 是否在内存中累加结果（False 时仅触发回调，避免 OOM）。
    """
    result: Dict[str, Any] = {
        "username": username,
        "user_id": None,
        "posts": [],
        "posts_count": None,
        "posts_fetched": 0,
        "success": False,
        "error": None,
        "fetched_at": datetime.now(timezone.utc).isoformat(),
    }

    own_client = False
    if client is None:
        client = httpx.AsyncClient(limits=httpx.Limits(max_connections=4))
        own_client = True

    try:
        # Step 1
        logger.info("Step 1: fetching profile for username=%s", username)
        raw_user = await fetch_profile_raw(username, client=client, adaptive=adaptive)
        if raw_user is None:
            result["error"] = "user not found or fetch failed"
            return result

        user_id = raw_user.get("id")
        result["user_id"] = user_id
        timeline = raw_user.get("edge_owner_to_timeline_media", {})
        result["posts_count"] = timeline.get("count")
        logger.info(
            "Step 1 done: user_id=%s total_posts=%s",
            user_id, result["posts_count"],
        )

        # Step 2
        next_max_id: Optional[str] = None
        page = 1
        accumulated_idx = 0

        while True:
            if max_count and accumulated_idx >= max_count:
                break

            if page > 1:
                delay = random.uniform(PAGE_DELAY_MIN, PAGE_DELAY_MAX)
                logger.info(
                    "Step 2: page %d, fetched=%d/%s, sleeping %.1fs",
                    page, accumulated_idx,
                    result["posts_count"] or "?", delay,
                )
                await asyncio.sleep(delay)
            else:
                logger.info("Step 2: fetching page 1")

            try:
                feed_data = await _fetch_feed_page(
                    user_id, next_max_id, client=client, adaptive=adaptive,
                )
            except Exception as e:
                logger.error("Feed page %d failed: %s", page, e)
                if accumulated_idx > 0:
                    result["error"] = f"Pagination stopped at page {page}: {e}"
                else:
                    raise
                break

            items = feed_data.get("items", [])
            if not items:
                logger.info("No more items at page %d, stopping", page)
                break

            page_posts: List[Dict[str, Any]] = []
            for item in items:
                page_posts.append(_parse_post(item))
                if max_count and (accumulated_idx + len(page_posts)) >= max_count:
                    break

            if accumulate:
                result["posts"].extend(page_posts)
            if on_page and page_posts:
                await on_page(page_posts, accumulated_idx)
            accumulated_idx += len(page_posts)

            more = feed_data.get("more_available", False)
            next_max_id = feed_data.get("next_max_id")
            logger.info(
                "  page %d: +%d posts (total=%d), more=%s",
                page, len(page_posts), accumulated_idx, more,
            )

            if not more or not next_max_id:
                break
            page += 1

        if max_count and accumulate and len(result["posts"]) > max_count:
            result["posts"] = result["posts"][:max_count]

        result["posts_fetched"] = accumulated_idx if not accumulate else len(result["posts"])
        result["success"] = True
        logger.info(
            "Done: username=%s fetched=%d/%s pages=%d",
            username, result["posts_fetched"],
            result["posts_count"] or "?", page,
        )

    except Exception as e:
        logger.error("get_posts failed username=%s error=%s", username, e)
        result["error"] = str(e)
    finally:
        if own_client:
            await client.aclose()

    return result
