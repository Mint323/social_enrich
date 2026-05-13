"""YouTube 频道"全部视频"抓取 — 分页走 ``ytInitialData`` + innertube ``/browse``。

流程:
    1. GET ``https://www.youtube.com/@handle/videos`` 拿首批视频、
       ``INNERTUBE_API_KEY``、``INNERTUBE_CONTEXT``、``continuation`` token。
    2. 之后不停 POST ``https://www.youtube.com/youtubei/v1/browse?key=...``
       {"context": ctx, "continuation": token} 换下一页，直至无 continuation 或
       达到 ``max_count``。

对外 API 与 ``ins.scrape_posts.get_posts`` / ``tiktok.scrape_posts.get_posts``
保持一致：

    async def get_posts(username, max_count=0, ...) -> dict

返回字段:
    {
        "username": str,            # 归一化后的 handle 或 channel_id
        "input": str,               # 原始入参
        "url": str,
        "posts": [...],             # 视频列表，按时间从新到旧
        "posts_fetched": int,
        "pages_fetched": int,
        "finished": bool,           # 是否抓到底（无 continuation）
        "success": bool,
        "error": str | None,
        "fetched_at": ISO8601,
    }
"""

from __future__ import annotations

import asyncio
import logging
import re
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple

import httpx

from _utils import utcnow_iso

from ._client import (
    build_channel_videos_url,
    dig,
    extract_json_var,
    extract_ytcfg,
    normalize_channel_token,
    parse_count_short,
    scrape_do_get,
    scrape_do_post,
    text_of,
)

logger = logging.getLogger("social_enrich.youtube")

DEFAULT_MAX_PAGES: int = 200  # 不限制时的安全上限（200 页 ≈ 6000 条视频）

PageCallback = Callable[[List[Dict[str, Any]], int], Awaitable[None]]


# ───────────────── 条目解析 ─────────────────


def _parse_lockup_view_model(lockup: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """YouTube 2025+ 频道网格条目多为 lockupViewModel（替代 videoRenderer）。"""
    if not isinstance(lockup, dict):
        return None
    vid = lockup.get("contentId") or dig(
        lockup,
        "rendererContext", "commandContext", "onTap",
        "innertubeCommand", "watchEndpoint", "videoId",
    )
    if not vid:
        return None

    meta = dig(lockup, "metadata", "lockupMetadataViewModel") or {}
    title = ""
    t_obj = meta.get("title")
    if isinstance(t_obj, dict):
        title = (t_obj.get("content") or text_of(t_obj) or "").strip()
    else:
        title = (text_of(t_obj) or "").strip()

    view_text: Optional[str] = None
    published: Optional[str] = None
    cmvm = dig(meta, "metadata", "contentMetadataViewModel") or {}
    for row in cmvm.get("metadataRows") or []:
        for part in row.get("metadataParts") or []:
            raw = dig(part, "text", "content")
            if not raw:
                continue
            low = raw.lower()
            if view_text is None and ("view" in low or re.search(r"\d[\d,\.]*[kmb]?\s*views?", low)):
                view_text = raw
            elif published is None and (
                "ago" in low
                or "streamed" in low
                or re.search(r"\d{4}-\d{2}-\d{2}", raw)
            ):
                published = raw
            elif view_text is None:
                view_text = raw
            elif published is None:
                published = raw

    length_text: Optional[str] = None
    for ov in dig(lockup, "contentImage", "thumbnailViewModel", "overlays") or []:
        badge = dig(
            ov, "thumbnailBottomOverlayViewModel", "badges", 0,
            "thumbnailBadgeViewModel",
        )
        if isinstance(badge, dict) and badge.get("text"):
            length_text = badge["text"]
            break

    thumbs = dig(lockup, "contentImage", "thumbnailViewModel", "image", "sources") or []
    thumb_url = thumbs[-1].get("url") if thumbs else None

    return {
        "id": vid,
        "url": f"https://www.youtube.com/watch?v={vid}",
        "title": title,
        "view_count_text": view_text,
        "view_count": parse_count_short(view_text),
        "published_time_text": published,
        "length_text": length_text,
        "thumbnail_url": thumb_url,
    }


def _parse_video_item(item: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """从 richItemRenderer 里的 videoRenderer / lockupViewModel 解析出一条视频简要信息。"""
    content = dig(item, "richItemRenderer", "content") or {}
    lockup = content.get("lockupViewModel")
    if isinstance(lockup, dict):
        parsed = _parse_lockup_view_model(lockup)
        if parsed:
            return parsed

    video = (
        dig(item, "richItemRenderer", "content", "videoRenderer")
        or dig(item, "richItemRenderer", "content", "reelItemRenderer")  # shorts
        or item.get("videoRenderer")
    )
    if not video:
        return None

    vid = video.get("videoId")
    if not vid:
        return None

    title = text_of(video.get("title")) or text_of(video.get("headline"))
    view_text = text_of(video.get("viewCountText")) or text_of(dig(video, "videoInfo"))
    published = text_of(video.get("publishedTimeText"))
    length_text = text_of(video.get("lengthText"))
    thumbs = dig(video, "thumbnail", "thumbnails") or []
    thumb_url = thumbs[-1].get("url") if thumbs else None

    return {
        "id": vid,
        "url": f"https://www.youtube.com/watch?v={vid}",
        "title": title,
        "view_count_text": view_text,
        "view_count": parse_count_short(view_text),
        "published_time_text": published,
        "length_text": length_text,
        "thumbnail_url": thumb_url,
    }


def _extract_videos_and_continuation(
    items: List[Dict[str, Any]],
) -> Tuple[List[Dict[str, Any]], Optional[str]]:
    videos: List[Dict[str, Any]] = []
    continuation: Optional[str] = None
    for it in items or []:
        if "continuationItemRenderer" in it:
            token = dig(
                it, "continuationItemRenderer", "continuationEndpoint",
                "continuationCommand", "token",
            )
            if token:
                continuation = token
            continue
        parsed = _parse_video_item(it)
        if parsed:
            videos.append(parsed)
    return videos, continuation


def _find_videos_tab_items(data: Dict[str, Any]) -> List[Dict[str, Any]]:
    """首页 HTML 里当前选中 tab（Videos）的 richGridRenderer.contents。"""
    tabs = dig(data, "contents", "twoColumnBrowseResultsRenderer", "tabs") or []
    for tab in tabs:
        tab_r = tab.get("tabRenderer") or {}
        if not tab_r.get("selected"):
            continue
        items = dig(tab_r, "content", "richGridRenderer", "contents")
        if items:
            return items
    for tab in tabs:
        tab_r = tab.get("tabRenderer") or {}
        items = dig(tab_r, "content", "richGridRenderer", "contents")
        if items:
            return items
    return []


def _find_append_items(data: Dict[str, Any]) -> List[Dict[str, Any]]:
    """innertube /browse 分页响应里的新增 items。"""
    for key in ("onResponseReceivedActions", "onResponseReceivedEndpoints"):
        for act in data.get(key) or []:
            items = dig(act, "appendContinuationItemsAction", "continuationItems")
            if items:
                return items
    return []


# ───────────────── 核心 ─────────────────


async def get_posts(
    username: str,
    max_count: int = 0,
    *,
    max_pages: int = 0,
    client: Optional[httpx.AsyncClient] = None,
    on_page: Optional[PageCallback] = None,
    accumulate: bool = True,
) -> Dict[str, Any]:
    """抓取 YouTube 频道的全部公开视频（默认），或前 ``max_count`` 条。

    Args:
        username: ``@handle`` / 裸 handle / ``UCxxxxxxxxxxxxxxxxxxxxxx`` / 频道 URL。
        max_count: 最多抓取多少条视频。``0`` 表示全部（受 ``max_pages`` 安全上限保护）。
        max_pages: 最多翻多少页。``0`` 走默认安全上限 ``DEFAULT_MAX_PAGES``；
                   调试时可设 1~3。
        client: 共享 httpx.AsyncClient（可选）。
        on_page: 每页回调 ``(posts, accumulated_idx) -> Awaitable[None]``，
                 用于 job 模式流式入库。
        accumulate: 是否累积到内存（False 仅触发 on_page，避免 OOM）。
    """
    result: Dict[str, Any] = {
        "input": username,
        "username": None,
        "url": None,
        "posts": [],
        "posts_fetched": 0,
        "pages_fetched": 0,
        "finished": False,
        "success": False,
        "error": None,
        "fetched_at": utcnow_iso(),
    }

    token = normalize_channel_token(username)
    if not token:
        result["error"] = f"invalid YouTube channel input: {username!r}"
        return result

    result["username"] = token
    url = build_channel_videos_url(token)
    result["url"] = url
    hard_max_pages = max_pages if max_pages and max_pages > 0 else DEFAULT_MAX_PAGES

    own_client = False
    if client is None:
        client = httpx.AsyncClient(limits=httpx.Limits(max_connections=4))
        own_client = True

    seen_ids: set = set()
    accumulated_idx = 0

    async def _deliver(batch: List[Dict[str, Any]]) -> int:
        """去重 + 落 result / 回调；返回本批真正新增的条数。"""
        nonlocal accumulated_idx
        new_batch: List[Dict[str, Any]] = []
        for v in batch:
            if v["id"] in seen_ids:
                continue
            seen_ids.add(v["id"])
            new_batch.append(v)
            if max_count and (accumulated_idx + len(new_batch)) >= max_count:
                break
        if new_batch:
            if accumulate:
                result["posts"].extend(new_batch)
            if on_page:
                await on_page(new_batch, accumulated_idx)
            accumulated_idx += len(new_batch)
        return len(new_batch)

    try:
        logger.info("youtube.get_posts start username=%s url=%s", token, url)

        # ── 第一页：GET HTML ──
        resp = await scrape_do_get(url, client=client)
        if resp.status_code != 200:
            result["error"] = f"page1 HTTP {resp.status_code}"
            return result

        html = resp.text
        data = extract_json_var(html, r"ytInitialData")
        if not data:
            result["error"] = "未找到 ytInitialData"
            return result

        cfg = extract_ytcfg(html)
        api_key = cfg.get("INNERTUBE_API_KEY")
        ctx = cfg.get("INNERTUBE_CONTEXT")
        if not api_key or not ctx:
            result["error"] = "未找到 INNERTUBE_API_KEY / INNERTUBE_CONTEXT"
            return result

        items = _find_videos_tab_items(data)
        videos, continuation = _extract_videos_and_continuation(items)
        added = await _deliver(videos)
        result["pages_fetched"] = 1
        logger.info(
            "page 1: videos=%d new=%d continuation=%s",
            len(videos), added, "yes" if continuation else "no",
        )

        if not continuation:
            result["finished"] = True
        if max_count and accumulated_idx >= max_count:
            result["finished"] = False  # 仍可能有，但我们主动停
            result["success"] = True
            result["posts_fetched"] = accumulated_idx
            return result

        # ── 后续页：POST /youtubei/v1/browse ──
        browse_url = (
            f"https://www.youtube.com/youtubei/v1/browse"
            f"?key={api_key}&prettyPrint=false"
        )

        while continuation and result["pages_fetched"] < hard_max_pages:
            body = {"context": ctx, "continuation": continuation}
            presp = await scrape_do_post(browse_url, body, client=client)
            if presp.status_code != 200:
                result["error"] = f"page{result['pages_fetched'] + 1} HTTP {presp.status_code}"
                break
            try:
                pdata = presp.json()
            except Exception as e:  # noqa: BLE001
                result["error"] = f"page{result['pages_fetched'] + 1} JSON decode: {e}"
                break

            new_items = _find_append_items(pdata)
            new_videos, continuation = _extract_videos_and_continuation(new_items)
            added = await _deliver(new_videos)
            result["pages_fetched"] += 1
            logger.info(
                "page %d: videos=%d new=%d continuation=%s",
                result["pages_fetched"], len(new_videos), added,
                "yes" if continuation else "no",
            )

            if not continuation:
                result["finished"] = True
                break
            if max_count and accumulated_idx >= max_count:
                break

        result["posts_fetched"] = accumulated_idx
        result["success"] = True

        if result["pages_fetched"] >= hard_max_pages and continuation:
            logger.warning(
                "youtube.get_posts hit hard_max_pages=%d, not finished",
                hard_max_pages,
            )
    except Exception as e:  # noqa: BLE001
        logger.error("get_posts failed username=%s error=%s", username, e)
        result["error"] = str(e)
    finally:
        if own_client:
            await client.aclose()

    return result
