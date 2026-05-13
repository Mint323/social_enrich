"""YouTube 单视频详情抓取 — 通过 scrape.do 抓取 ``watch?v=ID`` 页面，合并
``ytInitialPlayerResponse`` 与 ``ytInitialData`` 提取元信息。

对外接口：

    async def get_post(video_input: str) -> dict
    async def get_posts(video_inputs: list[str], concurrency: int = 0) -> dict
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Dict, List, Optional

import httpx

from _utils import utcnow_iso

from ._client import (
    build_watch_url,
    dig,
    extract_json_var,
    parse_count_short,
    parse_video_id,
    scrape_do_get,
    text_of,
)

logger = logging.getLogger("social_enrich.youtube")

DEFAULT_CONCURRENCY = 20


# ───────────────── 解析 ─────────────────


def _parse_int_from_text(s: Optional[str]) -> Optional[int]:
    if not s:
        return None
    import re as _re
    m = _re.search(r"[\d,]+", s)
    if not m:
        return None
    try:
        return int(m.group(0).replace(",", ""))
    except ValueError:
        return None


def _find_like_count(data: Optional[Dict[str, Any]]) -> Optional[int]:
    if not data:
        return None
    results = dig(
        data, "contents", "twoColumnWatchNextResults", "results", "results", "contents",
    ) or []
    for item in results:
        prim = dig(item, "videoPrimaryInfoRenderer")
        if not prim:
            continue
        buttons = dig(prim, "videoActions", "menuRenderer", "topLevelButtons") or []
        for b in buttons:
            vm = dig(
                b, "segmentedLikeDislikeButtonViewModel",
                "likeButtonViewModel", "likeButtonViewModel",
                "toggleButtonViewModel", "toggleButtonViewModel",
                "defaultButtonViewModel", "buttonViewModel", "title",
            )
            if vm:
                n = parse_count_short(vm)
                if n is not None:
                    return n
            label = dig(
                b, "toggleButtonRenderer", "defaultText",
                "accessibility", "accessibilityData", "label",
            )
            if label and "like" in label.lower():
                n = _parse_int_from_text(label)
                if n is not None:
                    return n
            txt = text_of(dig(b, "buttonRenderer", "text"))
            if txt and ("like" in txt.lower() or any(c.isdigit() for c in txt)):
                n = parse_count_short(txt)
                if n is not None:
                    return n
    return None


def _find_comment_count(data: Optional[Dict[str, Any]]) -> Optional[int]:
    if not data:
        return None
    results = dig(
        data, "contents", "twoColumnWatchNextResults", "results", "results", "contents",
    ) or []
    for item in results:
        header = dig(
            item, "itemSectionRenderer", "contents", 0,
            "commentsEntryPointHeaderRenderer",
        )
        if not header:
            continue
        txt = text_of(header.get("commentCount"))
        n = parse_count_short(txt)
        if n is not None:
            return n
    return None


def _build_post(
    video_id: str,
    player_resp: Dict[str, Any],
    ytdata: Optional[Dict[str, Any]],
) -> Optional[Dict[str, Any]]:
    video_details = player_resp.get("videoDetails") or {}
    microformat = dig(player_resp, "microformat", "playerMicroformatRenderer") or {}
    streaming = player_resp.get("streamingData") or {}

    if not video_details and not microformat:
        return None

    thumbnails = dig(video_details, "thumbnail", "thumbnails") or []
    thumb_url = thumbnails[-1].get("url") if thumbnails else None

    return {
        "id": video_id,
        "url": build_watch_url(video_id),
        "title": video_details.get("title") or text_of(microformat.get("title")),
        "description": (
            video_details.get("shortDescription") or text_of(microformat.get("description"))
        ),
        "length_seconds": int(video_details.get("lengthSeconds", 0)) or None,
        "view_count": int(video_details.get("viewCount", 0)) or None,
        "like_count": _find_like_count(ytdata),
        "comment_count": _find_comment_count(ytdata),
        "keywords": video_details.get("keywords"),
        "is_live_content": video_details.get("isLiveContent"),
        "is_private": video_details.get("isPrivate"),
        "is_unlisted": microformat.get("isUnlisted"),
        "is_family_safe": microformat.get("isFamilySafe"),
        "is_shorts": "/shorts/" in (
            (microformat.get("embed", {}) or {}).get("iframeUrl") or ""
        ),
        "category": microformat.get("category"),
        "available_countries": microformat.get("availableCountries"),
        "publish_date": microformat.get("publishDate"),
        "upload_date": microformat.get("uploadDate"),
        "thumbnail_url": thumb_url,
        "thumbnails": thumbnails,
        "author": {
            "name": video_details.get("author") or microformat.get("ownerChannelName"),
            "channel_id": (
                video_details.get("channelId") or microformat.get("externalChannelId")
            ),
            "profile_url": microformat.get("ownerProfileUrl"),
        },
        "has_stream_data": bool(streaming),
    }


# ───────────────── 公共 API ─────────────────


async def get_post(
    video_input: str,
    *,
    client: Optional[httpx.AsyncClient] = None,
) -> Dict[str, Any]:
    """抓取单条 YouTube 视频详情。``video_input`` 支持 id / URL / youtu.be 短链。"""
    result: Dict[str, Any] = {
        "input": video_input,
        "video_id": None,
        "url": None,
        "post": None,
        "success": False,
        "error": None,
        "fetched_at": utcnow_iso(),
    }
    try:
        video_id = parse_video_id(video_input)
        result["video_id"] = video_id
        url = build_watch_url(video_id)
        result["url"] = url
        logger.info("get_post id=%s", video_id)

        resp = await scrape_do_get(url, client=client)
        if resp.status_code != 200:
            result["error"] = f"HTTP {resp.status_code}"
            return result

        player_resp = extract_json_var(resp.text, r"ytInitialPlayerResponse")
        ytdata = extract_json_var(resp.text, r"ytInitialData")

        if not player_resp:
            result["error"] = "未找到 ytInitialPlayerResponse（可能登录墙/风控）"
            return result

        status = dig(player_resp, "playabilityStatus", "status")
        reason = dig(player_resp, "playabilityStatus", "reason")
        if status and status not in ("OK", "LIVE_STREAM_OFFLINE"):
            result["error"] = f"playabilityStatus={status} reason={reason}"

        post = _build_post(video_id, player_resp, ytdata)
        if not post:
            result["error"] = result["error"] or "视频元数据未找到"
            return result

        result["post"] = post
        result["success"] = result.get("error") is None
        if not result["success"] and post.get("title"):
            result["success"] = True
    except ValueError as e:
        result["error"] = str(e)
    except Exception as e:  # noqa: BLE001
        logger.error("get_post failed input=%s error=%s", video_input, e)
        result["error"] = str(e)
    return result


async def get_posts(
    video_inputs: List[str],
    concurrency: int = 0,
) -> Dict[str, Any]:
    """批量并发抓取多条 YouTube 视频。"""
    max_conc = concurrency if concurrency > 0 else DEFAULT_CONCURRENCY
    logger.info("get_posts count=%d concurrency=%d", len(video_inputs), max_conc)

    limits = httpx.Limits(max_connections=max_conc, max_keepalive_connections=max_conc)
    queue: asyncio.Queue[Optional[str]] = asyncio.Queue()
    results: List[Dict[str, Any]] = []
    lock = asyncio.Lock()
    total = len(video_inputs)
    done = 0

    async with httpx.AsyncClient(limits=limits) as client:
        async def _worker() -> None:
            nonlocal done
            while True:
                item = await queue.get()
                if item is None:
                    queue.task_done()
                    return
                r = await get_post(item, client=client)
                async with lock:
                    results.append(r)
                    done += 1
                    if total > 1 and (done % 20 == 0 or done == total):
                        logger.info("progress: %d/%d done", done, total)
                queue.task_done()

        for x in video_inputs:
            queue.put_nowait(x)
        for _ in range(max_conc):
            queue.put_nowait(None)
        await asyncio.gather(*[asyncio.create_task(_worker()) for _ in range(max_conc)])

    success = sum(1 for r in results if r["success"])
    return {
        "total": total,
        "success_count": success,
        "fail_count": total - success,
        "results": results,
        "fetched_at": utcnow_iso(),
    }
