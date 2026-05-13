"""
Instagram scrape.do HTTP 客户端 — 通过 scrape.do 代理调用 Instagram REST API。

特性：
- 全异步（httpx.AsyncClient）
- 自适应并发（AdaptiveConcurrency）
- 重试 / 退避（403, 429, 5xx）
- 共用 super=true 模式以伪装 TLS 指纹
- Prometheus 指标接入
"""

import asyncio
import logging
import os
from typing import Any, Dict, Optional, Tuple
from urllib.parse import quote

import httpx

from _utils import redact_token as _redact_token, AdaptiveConcurrency  # noqa: F401 — re-exported

logger = logging.getLogger("social_enrich.ins")

SCRAPE_DO_TOKEN: str = os.environ.get("SCRAPE_DO_TOKEN", "").strip()
REQUEST_TIMEOUT: int = int(os.environ.get("INS_REQUEST_TIMEOUT", os.environ.get("REQUEST_TIMEOUT", "60")))
MAX_RETRIES: int = int(os.environ.get("INS_MAX_RETRIES", "5"))
RETRY_BACKOFF_BASE: int = int(os.environ.get("INS_RETRY_BACKOFF_BASE", "5"))

INSTAGRAM_APP_ID = "936619743392459"
PROFILE_API_URL = "https://i.instagram.com/api/v1/users/web_profile_info/"
FEED_API_URL = "https://i.instagram.com/api/v1/feed/user/"

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/124.0.0.0 Safari/537.36"
)

IG_HEADERS: Dict[str, str] = {
    "x-ig-app-id": INSTAGRAM_APP_ID,
    "User-Agent": USER_AGENT,
    "Accept": "*/*",
    "Accept-Language": "en-US,en;q=0.9",
    "Accept-Encoding": "gzip, deflate, br",
}

PLATFORM = "ins"


def _check_token() -> str:
    token = SCRAPE_DO_TOKEN or os.getenv("SCRAPE_DO_TOKEN", "").strip()
    if not token:
        raise RuntimeError("SCRAPE_DO_TOKEN is not set.")
    return token


def _build_proxy_url(url: str) -> str:
    token = _check_token()
    encoded_url = quote(url, safe="")
    return (
        f"https://api.scrape.do?token={token}"
        f"&url={encoded_url}"
        f"&super=true"
    )


# ───────────────── HTTP GET ─────────────────


async def scrape_get(
    url: str,
    *,
    headers: Optional[Dict] = None,
    client: Optional[httpx.AsyncClient] = None,
    adaptive: Optional[AdaptiveConcurrency] = None,
    timeout: Optional[int] = None,
) -> Tuple[httpx.Response, bool]:
    """异步 scrape.do GET，带重试。

    Returns:
        (response, should_stop) — should_stop=True 表示遇到不可恢复的终止条件（404 / 用户不存在），
        调用方应停止后续重试或翻页。
    """
    try:
        from metrics import record_scrape_do_call as _rec
    except ImportError:
        _rec = None

    proxy_url = _build_proxy_url(url)
    req_timeout = timeout or REQUEST_TIMEOUT
    full_headers = {**IG_HEADERS, **(headers or {})}

    own_client = False
    if client is None:
        client = httpx.AsyncClient()
        own_client = True

    async def _do() -> Tuple[httpx.Response, bool]:
        last_exc: Optional[Exception] = None
        resp: Optional[httpx.Response] = None
        for attempt in range(MAX_RETRIES):
            try:
                resp = await client.get(proxy_url, headers=full_headers, timeout=req_timeout)
                if _rec:
                    _rec(PLATFORM, resp.status_code)

                if resp.status_code == 200:
                    if adaptive:
                        adaptive.report_success()
                    return resp, False

                if resp.status_code == 404:
                    return resp, True

                if resp.status_code in (403, 429):
                    if adaptive:
                        adaptive.report_429()
                    wait = RETRY_BACKOFF_BASE * (2 ** attempt)
                    logger.warning(
                        "触发速率限制 (HTTP %d)，等待 %ds 后重试 (%d/%d)",
                        resp.status_code, wait, attempt + 1, MAX_RETRIES,
                    )
                    await asyncio.sleep(wait)
                    continue

                if resp.status_code >= 500:
                    wait = RETRY_BACKOFF_BASE * (2 ** attempt)
                    logger.warning(
                        "服务器错误 (HTTP %d)，等待 %ds 后重试 (%d/%d)",
                        resp.status_code, wait, attempt + 1, MAX_RETRIES,
                    )
                    await asyncio.sleep(wait)
                    continue

                return resp, False

            except httpx.HTTPError as e:
                last_exc = e
                if attempt < MAX_RETRIES - 1:
                    wait = RETRY_BACKOFF_BASE * (2 ** attempt)
                    logger.warning(
                        "请求异常: %s，等待 %ds 后重试 (%d/%d)",
                        type(e).__name__, wait, attempt + 1, MAX_RETRIES,
                    )
                    await asyncio.sleep(wait)
                else:
                    raise

        if last_exc:
            raise last_exc
        return resp, True  # type: ignore

    try:
        if adaptive:
            await adaptive.acquire()
            try:
                return await _do()
            finally:
                adaptive.release()
        else:
            return await _do()
    finally:
        if own_client:
            await client.aclose()


async def fetch_profile_raw(
    username: str,
    *,
    client: Optional[httpx.AsyncClient] = None,
    adaptive: Optional[AdaptiveConcurrency] = None,
) -> Optional[Dict[str, Any]]:
    """调用 web_profile_info REST API，返回原始 user 字典；用户不存在则返回 None。"""
    target_url = f"{PROFILE_API_URL}?username={username}"
    resp, should_stop = await scrape_get(target_url, client=client, adaptive=adaptive)
    if should_stop and resp.status_code == 404:
        return None
    if resp.status_code != 200:
        logger.warning("fetch_profile_raw [%s] HTTP %d", username, resp.status_code)
        return None
    data = resp.json()
    return data.get("data", {}).get("user")
