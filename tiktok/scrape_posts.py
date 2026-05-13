"""TikTok Posts Scraper（async）— 通过 Scrape.do render + 浏览器内 API 重放抓取用户帖子。

策略:
    Scrape.do render + playWithBrowser Execute 在 headless 浏览器内重放
    TikTok /api/post/item_list/ API（自动复用浏览器签名），
    通过 returnJSON 的 networkRequests 捕获完整响应体，逐页拼接。
"""

import asyncio
import json
import logging
import os
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from .scrapedo_client import (
    REQUEST_TIMEOUT,
    extract_hydration_json,
    find_user_info,
    parse_profile,
    redact_token,
    scrapedo_get,
    utcnow_iso,
)

logger = logging.getLogger("social_enrich.tiktok")

DEFAULT_MAX_PAGES = 35  # 不限制时的安全上限（约 1200 条帖子）

# TikTok 首屏 item_list 多在页面加载 8–15s 后才完成；Wait 过短会导致 performance/network 都拿不到 URL
_INITIAL_WAIT_MS = int(os.getenv("TIKTOK_POSTS_INITIAL_WAIT_MS", "15000"))
_CUSTOM_WAIT_MS = int(os.getenv("TIKTOK_POSTS_CUSTOM_WAIT_MS", "12000"))
_EMPTY_RETRY = max(0, int(os.getenv("TIKTOK_POSTS_EMPTY_RETRY", "2")))


def _collect_items_from_network_requests(data: Dict[str, Any]) -> tuple[List[Dict[str, Any]], bool]:
    """从 scrape.do returnJSON.networkRequests 汇总 ``/api/post/item_list/`` 响应。"""
    raw_items: List[Dict[str, Any]] = []
    has_more = False
    for req in data.get("networkRequests") or []:
        req_url = req.get("url", "") or ""
        url_path = req_url.split("?")[0] if "?" in req_url else req_url
        if "/prefetch/" in url_path:
            continue
        if "/api/post/item_list" not in url_path:
            continue
        if "/repost/" in url_path or "/story/" in url_path or "/collection" in url_path:
            continue
        body = req.get("response_body") or ""
        if not body:
            continue
        try:
            page_data = json.loads(body)
            items = page_data.get("itemList") or []
            if items:
                raw_items.extend(items)
                has_more = page_data.get("hasMore", False) or has_more
        except (json.JSONDecodeError, TypeError):
            continue
    return raw_items, has_more


def _collect_items_from_hydration(html: str) -> List[Dict[str, Any]]:
    """SSR 偶尔会在 ``userInfo.itemList`` 塞首批视频（多数情况下为空）。"""
    if not html.strip():
        return []
    try:
        hydration = extract_hydration_json(html)
        ud = (hydration.get("__DEFAULT_SCOPE__") or {}).get("webapp.user-detail") or {}
        ui = ud.get("userInfo") or {}
        il = ui.get("itemList")
        if isinstance(il, list) and il:
            return il
    except Exception:
        pass
    return []


# ───────────────── 内部工具：post 解析 + JS 重放 ─────────────────


def _parse_post(item: Dict[str, Any]) -> Dict[str, Any]:
    stats = item.get("stats", {})
    video = item.get("video", {})
    music = item.get("music", {})
    author = item.get("author", {})

    ts = item.get("createTime")
    created_at = (
        datetime.fromtimestamp(int(ts), tz=timezone.utc).isoformat()
        if ts else None
    )

    challenges = [
        {"id": ch.get("id"), "title": ch.get("title")}
        for ch in (item.get("challenges") or [])
    ]

    text_extra = [
        {
            "hashtag_name": te.get("hashtagName"),
            "user_unique_id": te.get("userUniqueId"),
        }
        for te in (item.get("textExtra") or [])
        if te.get("hashtagName") or te.get("userUniqueId")
    ]

    return {
        "id": item.get("id"),
        "desc": item.get("desc"),
        "created_at": created_at,
        "create_time": ts,
        "author_unique_id": author.get("uniqueId"),
        "video": {
            "id": video.get("id"),
            "duration": video.get("duration"),
            "ratio": video.get("ratio"),
            "cover": video.get("cover"),
            "origin_cover": video.get("originCover"),
            "play_addr": video.get("playAddr"),
            "download_addr": video.get("downloadAddr"),
            "format": video.get("format"),
            "bitrate": video.get("bitrate"),
        },
        "stats": {
            "play_count": stats.get("playCount"),
            "digg_count": stats.get("diggCount"),
            "comment_count": stats.get("commentCount"),
            "share_count": stats.get("shareCount"),
            "collect_count": stats.get("collectCount"),
        },
        "music": {
            "id": music.get("id"),
            "title": music.get("title"),
            "author": music.get("authorName"),
            "original": music.get("original"),
            "duration": music.get("duration"),
        },
        "challenges": challenges,
        "text_extra": text_extra,
        "is_ad": item.get("isAd", False),
    }


def _build_replay_js(max_pages: int, budget_ms: int = 25000) -> str:
    return f"""
(async () => {{
    const entries = performance.getEntriesByType("resource");
    let baseUrl = "";
    for (const entry of entries) {{
        if (entry.name.includes("/api/post/item_list") && !entry.name.includes("repost")) {{
            baseUrl = entry.name;
            break;
        }}
    }}
    if (!baseUrl) return JSON.stringify({{error: "no base url", count: 0, pages: 0}});

    let count = 0, cursor = "0", hasMore = true, pages = 0;
    const t0 = Date.now();

    while (hasMore && pages < {max_pages}) {{
        if (Date.now() - t0 > {budget_ms}) break;
        try {{
            const url = new URL(baseUrl);
            if (cursor !== "0") {{
                url.searchParams.set("cursor", cursor);
                url.searchParams.delete("X-Bogus");
                url.searchParams.delete("X-Gnarly");
                url.searchParams.delete("msToken");
            }}
            const ctrl = new AbortController();
            setTimeout(() => ctrl.abort(), 3000);
            const resp = await fetch(url.toString(), {{signal: ctrl.signal}});
            const data = await resp.json();
            if (!data || !data.itemList || data.itemList.length === 0) break;
            count += data.itemList.length;
            hasMore = !!data.hasMore;
            cursor = data.cursor || "0";
            pages++;
        }} catch(e) {{ break; }}
    }}

    return JSON.stringify({{count, pages, hasMore, cursor, elapsed: Date.now() - t0}});
}})()
"""


# ───────────────── Public API ─────────────────


def _get_posts_sync(
    username: str,
    max_count: int = 0,
    proxy_pool: str = "premium",
) -> Dict[str, Any]:
    result: Dict[str, Any] = {
        "username": username,
        "profile": None,
        "posts": [],
        "video_count": None,
        "posts_fetched": 0,
        "has_more": False,
        "success": False,
        "error": None,
        "fetched_at": utcnow_iso(),
    }

    try:
        target_url = f"https://www.tiktok.com/@{username}"

        if max_count:
            max_pages = max((max_count + 34) // 35, 1)
        else:
            max_pages = DEFAULT_MAX_PAGES

        budget_ms = min(max_pages * 1500 + 5000, 60000)

        logger.info(
            "Fetching posts for @%s (max_pages=%d, budget=%dms)",
            username, max_pages, budget_ms,
        )

        replay_js = _build_replay_js(max_pages, budget_ms)
        # 首屏 Wait 过短会导致 item_list 未完成（以前 5s 极易空列表）；Execute 依赖 performance 里已有 item_list URL
        actions = [
            {"Action": "Wait", "Timeout": _INITIAL_WAIT_MS},
            {"Action": "Execute", "Execute": replay_js},
        ]

        req_timeout = max(
            REQUEST_TIMEOUT,
            budget_ms // 1000 + 90,
            _CUSTOM_WAIT_MS // 1000 + _INITIAL_WAIT_MS // 1000 + 60,
        )

        data: Optional[Dict[str, Any]] = None
        max_attempts = _EMPTY_RETRY + 1
        for attempt in range(max_attempts):
            try:
                data = scrapedo_get(
                    target_url,
                    render=True,
                    return_json=True,
                    block_resources=False,
                    custom_wait=_CUSTOM_WAIT_MS,
                    play_with_browser=actions,
                    proxy_pool=proxy_pool,
                    timeout=req_timeout,
                )
            except Exception as e:
                if attempt + 1 >= max_attempts:
                    raise
                logger.warning(
                    "tiktok scrapedo_get attempt %d/%d failed: %s — retrying",
                    attempt + 1, max_attempts, e,
                )
                time.sleep(5 * (attempt + 1))
                continue

            html_content = data.get("content", "") or ""
            if html_content:
                try:
                    hydration = extract_hydration_json(html_content)
                    user_info = find_user_info(hydration)
                    result["profile"] = parse_profile(user_info)
                    result["video_count"] = result["profile"].get("video_count")
                except Exception as e:
                    logger.warning("Profile extraction from HTML failed: %s", e)

            raw_items, hm = _collect_items_from_network_requests(data)
            result["has_more"] = hm
            raw_items.extend(_collect_items_from_hydration(html_content))

            for action_result in data.get("actionResults", []) or []:
                if action_result.get("action") == "Execute" and action_result.get("response"):
                    resp = action_result["response"]
                    if isinstance(resp, str):
                        try:
                            info = json.loads(resp)
                            logger.info(
                                "API replay: %d posts from %d pages in %dms err=%s",
                                info.get("count", 0),
                                info.get("pages", 0),
                                info.get("elapsed", 0),
                                info.get("error"),
                            )
                        except (json.JSONDecodeError, TypeError):
                            pass

            if raw_items or attempt + 1 >= max_attempts:
                break
            if result["profile"] is None:
                break
            logger.warning(
                "tiktok posts empty (network+hydration) attempt %d/%d — retrying",
                attempt + 1, max_attempts,
            )
            time.sleep(6 * (attempt + 1))

        if data is None:
            raise RuntimeError("scrape.do returned no data after retries")

        seen_ids: set = set()
        for item in raw_items:
            item_id = item.get("id")
            if item_id and item_id not in seen_ids:
                seen_ids.add(item_id)
                result["posts"].append(_parse_post(item))

        logger.info(
            "Got %d unique posts from networkRequests (%d raw)",
            len(result["posts"]), len(raw_items),
        )

        if max_count:
            result["posts"] = result["posts"][:max_count]

        result["posts_fetched"] = len(result["posts"])

        if not result["posts"] and result["profile"] is None:
            raise RuntimeError(
                "Failed to extract both profile and posts from the response"
            )

        result["success"] = True

        if result["profile"] and result["profile"].get("private_account"):
            result["error"] = "Account is private, posts may not be accessible"

        logger.info(
            "Done: @%s posts=%d/%s has_more=%s",
            username,
            result["posts_fetched"],
            result["video_count"] or "?",
            result["has_more"],
        )

    except Exception as e:
        msg = redact_token(str(e))
        logger.error("get_posts failed username=%s error=%s", username, msg)
        result["error"] = msg

    return result


async def get_posts(
    username: str,
    max_count: int = 0,
    proxy_pool: str = "premium",
) -> Dict[str, Any]:
    """获取 TikTok 用户帖子列表（包含基础 profile 信息）。

    Args:
        username: TikTok 用户名。
        max_count: 最大返回帖子数。0 = 抓取全部（受 DEFAULT_MAX_PAGES 上限）。
        proxy_pool: Scrape.do 代理池。"premium"（住宅 IP，25 credits）
                    或 "standard"（数据中心，5 credits）。
    """
    return await asyncio.to_thread(_get_posts_sync, username, max_count, proxy_pool)
