"""
X (Twitter) Post Scraper（async）— 通过 scrape.do 代理抓取 X 单条推文页面并解析 __INITIAL_STATE__。

支持:
    - 单条 / 批量同步获取（共享 httpx client）
    - 接受 tweet_id、完整 URL，或 username/tweet_id

环境变量:
    SCRAPE_DO_TOKEN     - scrape.do API token（必须）
    REQUEST_TIMEOUT     - 请求超时秒数（默认 60）
    SCRAPE_CONCURRENCY  - 默认并发数（默认 50）
"""

import asyncio
import json
import logging
import os
import re
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote

import httpx

from _utils import utcnow_iso

logger = logging.getLogger("social_enrich.x")

SCRAPE_DO_TOKEN: str = os.getenv("SCRAPE_DO_TOKEN", "").strip()
REQUEST_TIMEOUT: int = int(os.getenv("REQUEST_TIMEOUT", "60"))
DEFAULT_CONCURRENCY: int = int(os.getenv("SCRAPE_CONCURRENCY", "50"))

MAX_RETRIES = 5
RETRY_BACKOFF_BASE = 3

PLATFORM = "x"


def _check_scrape_do_token() -> str:
    token = SCRAPE_DO_TOKEN or os.getenv("SCRAPE_DO_TOKEN", "").strip()
    if not token:
        raise RuntimeError(
            "SCRAPE_DO_TOKEN is not set. Add it to .env or export it before running."
        )
    return token


# ───────────────── HTTP 请求 ─────────────────


async def _scrape_do_get(
    url: str,
    timeout: Optional[int] = None,
    client: Optional[httpx.AsyncClient] = None,
    semaphore: Optional[asyncio.Semaphore] = None,
) -> httpx.Response:
    """通过 scrape.do super 模式发起 GET 请求（带重试）。"""
    try:
        from metrics import record_scrape_do_call as _rec
    except ImportError:
        _rec = None

    token = _check_scrape_do_token()
    encoded_url = quote(url, safe="")
    proxy_url = (
        f"https://api.scrape.do?token={token}"
        f"&url={encoded_url}"
        f"&super=true"
    )
    req_timeout = timeout or REQUEST_TIMEOUT

    async def _do_request(c: httpx.AsyncClient) -> httpx.Response:
        last_err: Optional[Exception] = None
        for attempt in range(MAX_RETRIES):
            try:
                resp = await c.get(proxy_url, timeout=req_timeout)
                if _rec:
                    _rec(PLATFORM, resp.status_code)
                if resp.status_code == 200:
                    return resp
                if resp.status_code in (429, 403):
                    wait = RETRY_BACKOFF_BASE * (2 ** attempt)
                    logger.warning(
                        "HTTP %d from scrape.do, retrying in %ds (%d/%d)",
                        resp.status_code, wait, attempt + 1, MAX_RETRIES,
                    )
                    await asyncio.sleep(wait)
                    continue
                return resp
            except httpx.HTTPError as e:
                last_err = e
                if attempt < MAX_RETRIES - 1:
                    wait = RETRY_BACKOFF_BASE * (2 ** attempt)
                    logger.warning(
                        "Request failed: %s, retrying in %ds (%d/%d)",
                        type(e).__name__, wait, attempt + 1, MAX_RETRIES,
                    )
                    await asyncio.sleep(wait)
                else:
                    raise
        if last_err:
            raise last_err
        return resp  # type: ignore

    if semaphore:
        async with semaphore:
            if client:
                return await _do_request(client)
            async with httpx.AsyncClient() as c:
                return await _do_request(c)
    else:
        if client:
            return await _do_request(client)
        async with httpx.AsyncClient() as c:
            return await _do_request(c)


# ───────────────── 输入解析 ─────────────────

_URL_RE = re.compile(
    r"(?:https?://)?(?:www\.|mobile\.)?(?:x|twitter)\.com/([^/]+)/status/(\d+)",
    re.IGNORECASE,
)
_TWEET_ID_RE = re.compile(r"^\d{6,25}$")


def parse_tweet_input(token: str) -> Tuple[Optional[str], str]:
    """支持多种输入格式，返回 (username_or_None, tweet_id)。

    - https://x.com/sama/status/1889... → ('sama', '1889...')
    - https://twitter.com/sama/status/1889... → ('sama', '1889...')
    - sama/1889...    → ('sama', '1889...')
    - 1889...         → (None, '1889...')
    """
    s = token.strip()
    m = _URL_RE.search(s)
    if m:
        return m.group(1), m.group(2)
    if "/" in s:
        parts = s.split("/")
        if len(parts) == 2 and parts[0] and _TWEET_ID_RE.match(parts[1]):
            return parts[0].lstrip("@"), parts[1]
    if _TWEET_ID_RE.match(s):
        return None, s
    raise ValueError(f"Cannot parse tweet input: {token!r}")


def build_status_url(username: Optional[str], tweet_id: str) -> str:
    """生成可访问的 x.com 状态 URL，未知 username 时使用 'i/web' 通用入口。"""
    user_part = username if username else "i/web"
    return f"https://x.com/{user_part}/status/{tweet_id}"


# ───────────────── 解析 ─────────────────


def _extract_initial_state(html: str) -> Dict[str, Any]:
    match = re.search(r"window\.__INITIAL_STATE__\s*=\s*", html)
    if not match:
        raise ValueError("未找到 __INITIAL_STATE__，页面结构可能已变更")
    decoder = json.JSONDecoder()
    state, _ = decoder.raw_decode(html, match.end())
    return state


def _decode_html_entities(text: str) -> str:
    if not text:
        return text
    return (
        text.replace("&amp;", "&")
            .replace("&lt;", "<")
            .replace("&gt;", ">")
            .replace("&quot;", '"')
            .replace("&#39;", "'")
    )


def _build_post(raw: Dict[str, Any], users: Dict[str, Any]) -> Dict[str, Any]:
    """从 __INITIAL_STATE__ 中的 tweet 实体构造扁平化 post。"""
    text = _decode_html_entities(raw.get("full_text") or raw.get("text") or "")

    author_id = (
        raw.get("user")
        or raw.get("user_id_str")
        or raw.get("user_id")
    )
    author_raw = users.get(str(author_id), {}) if author_id else {}
    author = {
        "id": author_raw.get("id_str") or (str(author_id) if author_id else None),
        "name": author_raw.get("name"),
        "screen_name": author_raw.get("screen_name"),
        "verified": author_raw.get("verified"),
        "is_blue_verified": author_raw.get("is_blue_verified"),
        "followers_count": author_raw.get("followers_count"),
    }

    entities = raw.get("entities", {}) or {}
    extended_entities = raw.get("extended_entities", {}) or {}
    media_list = extended_entities.get("media") or entities.get("media") or []
    media = []
    for m in media_list:
        media.append({
            "type": m.get("type"),
            "url": m.get("media_url_https") or m.get("media_url"),
            "expanded_url": m.get("expanded_url"),
        })

    urls = [{"url": u.get("url"), "expanded_url": u.get("expanded_url")}
            for u in (entities.get("urls") or [])]
    hashtags = [h.get("text") for h in (entities.get("hashtags") or [])]
    user_mentions = [
        {"screen_name": u.get("screen_name"), "name": u.get("name"), "id": u.get("id_str")}
        for u in (entities.get("user_mentions") or [])
    ]

    return {
        "id": raw.get("id_str") or str(raw.get("id", "")),
        "text": text,
        "lang": raw.get("lang"),
        "created_at": raw.get("created_at"),
        "source": raw.get("source"),
        "in_reply_to_status_id": raw.get("in_reply_to_status_id_str"),
        "in_reply_to_user_id": raw.get("in_reply_to_user_id_str"),
        "in_reply_to_screen_name": raw.get("in_reply_to_screen_name"),
        "is_quote_status": raw.get("is_quote_status"),
        "quoted_status_id": raw.get("quoted_status_id_str"),
        "conversation_id": raw.get("conversation_id_str"),
        "possibly_sensitive": raw.get("possibly_sensitive"),
        "metrics": {
            "favorite_count": raw.get("favorite_count"),
            "retweet_count": raw.get("retweet_count"),
            "reply_count": raw.get("reply_count"),
            "quote_count": raw.get("quote_count"),
            "bookmark_count": raw.get("bookmark_count"),
            "view_count": (raw.get("ext_views") or {}).get("count")
                          or raw.get("views_count"),
        },
        "author": author,
        "media": media,
        "urls": urls,
        "hashtags": hashtags,
        "user_mentions": user_mentions,
    }


def _select_tweet(
    state: Dict[str, Any],
    target_id: str,
) -> Tuple[Optional[Dict[str, Any]], Dict[str, Any], Dict[str, Any]]:
    """从 state 中挑出目标 tweet（target_id），并返回 (tweet, users, all_tweets)。"""
    entities = state.get("entities", {}) or {}
    tweets_root = entities.get("tweets", {}) or {}
    users_root = entities.get("users", {}) or {}
    tweets = tweets_root.get("entities", {}) or {}
    users = users_root.get("entities", {}) or {}

    if not tweets:
        return None, users, tweets

    if target_id in tweets:
        return tweets[target_id], users, tweets
    first_id = next(iter(tweets))
    return tweets[first_id], users, tweets


# ───────────────── 核心 API ─────────────────


async def get_post(
    tweet_input: str,
    *,
    client: Optional[httpx.AsyncClient] = None,
    semaphore: Optional[asyncio.Semaphore] = None,
) -> Dict[str, Any]:
    """获取单条 X 推文（含作者、统计、媒体）。

    Args:
        tweet_input: tweet_id、完整 URL，或 'username/tweet_id'。
    """
    result: Dict[str, Any] = {
        "input": tweet_input,
        "tweet_id": None,
        "url": None,
        "post": None,
        "extra_tweets": [],
        "extra_tweet_count": 0,
        "success": False,
        "error": None,
        "fetched_at": utcnow_iso(),
    }
    try:
        username, tweet_id = parse_tweet_input(tweet_input)
        result["tweet_id"] = tweet_id
        url = build_status_url(username, tweet_id)
        result["url"] = url
        logger.info("get_post id=%s username=%s", tweet_id, username or "i/web")

        resp = await _scrape_do_get(url, client=client, semaphore=semaphore)
        if resp.status_code != 200:
            result["error"] = f"HTTP {resp.status_code}"
            return result

        state = _extract_initial_state(resp.text)
        tweet_raw, users, all_tweets = _select_tweet(state, tweet_id)
        if not tweet_raw:
            result["error"] = "推文未找到（可能已删除/受限/未渲染）"
            return result

        result["post"] = _build_post(tweet_raw, users)
        extras = []
        for tid, raw in all_tweets.items():
            if tid == tweet_raw.get("id_str"):
                continue
            extras.append(_build_post(raw, users))
        result["extra_tweets"] = extras
        result["extra_tweet_count"] = len(extras)
        result["success"] = True
    except ValueError as e:
        result["error"] = str(e)
    except Exception as e:
        logger.error("get_post failed input=%s error=%s", tweet_input, e)
        result["error"] = str(e)
    return result


async def get_posts(
    tweet_inputs: List[str],
    concurrency: int = 0,
) -> Dict[str, Any]:
    """批量并发抓取 X 推文，worker pool 模式。"""
    max_conc = concurrency if concurrency > 0 else DEFAULT_CONCURRENCY
    logger.info("get_posts count=%d concurrency=%d", len(tweet_inputs), max_conc)

    limits = httpx.Limits(
        max_connections=max_conc,
        max_keepalive_connections=max_conc,
    )

    queue: asyncio.Queue[Optional[str]] = asyncio.Queue()
    results: List[Dict[str, Any]] = []
    results_lock = asyncio.Lock()
    done_count = 0
    total = len(tweet_inputs)

    async with httpx.AsyncClient(limits=limits) as client:

        async def _worker() -> None:
            nonlocal done_count
            while True:
                inp = await queue.get()
                if inp is None:
                    queue.task_done()
                    return
                r = await get_post(inp, client=client)
                async with results_lock:
                    results.append(r)
                    done_count += 1
                    if total > 1 and (done_count % 20 == 0 or done_count == total):
                        logger.info("progress: %d/%d done", done_count, total)
                queue.task_done()

        for inp in tweet_inputs:
            queue.put_nowait(inp)
        for _ in range(max_conc):
            queue.put_nowait(None)

        workers = [asyncio.create_task(_worker()) for _ in range(max_conc)]
        await asyncio.gather(*workers)

    success_count = sum(1 for r in results if r["success"])
    return {
        "total": total,
        "success_count": success_count,
        "fail_count": total - success_count,
        "results": results,
        "fetched_at": utcnow_iso(),
    }
