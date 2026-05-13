"""
GitHub HTTP 客户端 — 通过 scrape.do 代理调用 GitHub REST API。

特性：
- 全异步（httpx.AsyncClient）
- 自适应并发（共享自 X 实现的 AdaptiveConcurrency 思路）
- 重试 / 退避（403, 429, 5xx）
- 422 / 404 静默处理（GitHub 分页上限/资源不存在）
- Prometheus 指标
"""

import asyncio
import logging
import os
from typing import Any, Dict, Optional, Tuple
from urllib.parse import quote, urlencode

import httpx

from _utils import redact_token, AdaptiveConcurrency  # noqa: F401 — re-exported for sub-modules

logger = logging.getLogger("social_enrich.github")

GITHUB_API_BASE = os.environ.get("GITHUB_API_BASE", "https://api.github.com").strip()
SCRAPE_DO_TOKEN = os.environ.get("SCRAPE_DO_TOKEN", "").strip()
REQUEST_TIMEOUT = int(os.environ.get("GITHUB_REQUEST_TIMEOUT", "30"))
MAX_RETRIES = int(os.environ.get("GITHUB_MAX_RETRIES", "5"))
RETRY_BACKOFF_BASE = int(os.environ.get("GITHUB_RETRY_BACKOFF_BASE", "5"))

PLATFORM = "github"


def _check_token() -> str:
    token = SCRAPE_DO_TOKEN or os.getenv("SCRAPE_DO_TOKEN", "").strip()
    if not token:
        raise RuntimeError("SCRAPE_DO_TOKEN is not set.")
    return token


def _build_proxy_url(url: str, params: Optional[Dict] = None) -> str:
    token = _check_token()
    if params:
        url = url + "?" + urlencode(params)
    encoded_url = quote(url, safe="")
    return f"https://api.scrape.do?token={token}&url={encoded_url}"


async def scrape_get(
    url: str,
    *,
    headers: Optional[Dict] = None,
    params: Optional[Dict] = None,
    client: Optional[httpx.AsyncClient] = None,
    adaptive: Optional[AdaptiveConcurrency] = None,
    timeout: Optional[int] = None,
) -> Tuple[httpx.Response, bool]:
    """异步 scrape.do GET，带重试。

    Returns:
        (response, should_stop) — should_stop=True 表示遇到不可恢复的终止条件 (404 / 422)，
        调用方应停止后续重试或翻页。
    """
    try:
        from metrics import record_scrape_do_call as _rec
    except ImportError:
        _rec = None

    proxy_url = _build_proxy_url(url, params)
    req_timeout = timeout or REQUEST_TIMEOUT
    own_client = False
    if client is None:
        client = httpx.AsyncClient()
        own_client = True

    async def _do() -> Tuple[httpx.Response, bool]:
        last_exc: Optional[Exception] = None
        resp: Optional[httpx.Response] = None
        for attempt in range(MAX_RETRIES):
            try:
                resp = await client.get(proxy_url, headers=headers or {}, timeout=req_timeout)
                if _rec:
                    _rec(PLATFORM, resp.status_code)

                if resp.status_code == 200:
                    if adaptive:
                        adaptive.report_success()
                    return resp, False

                if resp.status_code == 422:
                    logger.warning(
                        "GitHub 返回 422（已达 offset 分页上限）: %s",
                        redact_token(url),
                    )
                    return resp, True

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

                # 其他状态码直接返回，由调用方处理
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
