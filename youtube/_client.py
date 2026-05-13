"""YouTube 子包公用工具：scrape.do 请求封装 + ytInitialData 解析 + 通用 helper。"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
from typing import Any, Dict, List, Optional
from urllib.parse import quote

import httpx

logger = logging.getLogger("social_enrich.youtube")

SCRAPE_DO_TOKEN: str = os.getenv("SCRAPE_DO_TOKEN", "").strip()
REQUEST_TIMEOUT: int = int(os.getenv("REQUEST_TIMEOUT", "60"))
DEFAULT_GEO_CODE: str = os.getenv("YOUTUBE_GEO_CODE", "us").strip() or "us"

MAX_RETRIES: int = int(os.getenv("YOUTUBE_MAX_RETRIES", "5"))
RETRY_BACKOFF_BASE: int = int(os.getenv("YOUTUBE_RETRY_BACKOFF_BASE", "3"))

PLATFORM = "youtube"

# User-Agent 用在 POST innertube 时候（scrape.do customHeaders 要求我们自己发）。
_DEFAULT_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/125.0.0.0 Safari/537.36"
)


def _check_scrape_do_token() -> str:
    token = SCRAPE_DO_TOKEN or os.getenv("SCRAPE_DO_TOKEN", "").strip()
    if not token:
        raise RuntimeError("SCRAPE_DO_TOKEN is not set.")
    return token


# ───────────────── scrape.do HTTP ─────────────────


async def scrape_do_get(
    url: str,
    *,
    timeout: Optional[int] = None,
    client: Optional[httpx.AsyncClient] = None,
) -> httpx.Response:
    """通过 scrape.do super 模式 GET 目标 URL（带指数退避重试）。"""
    try:
        from metrics import record_scrape_do_call as _rec
    except ImportError:
        _rec = None

    token = _check_scrape_do_token()
    proxy_url = (
        f"https://api.scrape.do?token={token}"
        f"&url={quote(url, safe='')}"
        f"&super=true&geoCode={DEFAULT_GEO_CODE}"
    )
    req_timeout = timeout or REQUEST_TIMEOUT

    async def _do(c: httpx.AsyncClient) -> httpx.Response:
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
                        "GET HTTP %d from scrape.do, 重试 %ds (%d/%d)",
                        resp.status_code, wait, attempt + 1, MAX_RETRIES,
                    )
                    await asyncio.sleep(wait)
                    continue
                return resp
            except httpx.HTTPError as e:
                last_err = e
                if attempt < MAX_RETRIES - 1:
                    await asyncio.sleep(RETRY_BACKOFF_BASE * (2 ** attempt))
                else:
                    raise
        if last_err:
            raise last_err
        return resp  # type: ignore

    if client is not None:
        return await _do(client)
    async with httpx.AsyncClient() as c:
        return await _do(c)


async def scrape_do_post(
    url: str,
    body: Dict[str, Any],
    *,
    headers: Optional[Dict[str, str]] = None,
    timeout: Optional[int] = None,
    client: Optional[httpx.AsyncClient] = None,
) -> httpx.Response:
    """通过 scrape.do super + customHeaders 模式 POST 目标 URL。

    主要给 YouTube innertube /browse 分页接口用。
    """
    try:
        from metrics import record_scrape_do_call as _rec
    except ImportError:
        _rec = None

    token = _check_scrape_do_token()
    proxy_url = (
        f"https://api.scrape.do?token={token}"
        f"&url={quote(url, safe='')}"
        f"&super=true&geoCode={DEFAULT_GEO_CODE}&customHeaders=true"
    )
    req_timeout = timeout or REQUEST_TIMEOUT

    hdrs = {
        "Content-Type": "application/json",
        "Accept": "*/*",
        "Accept-Language": "en-US,en;q=0.9",
        "User-Agent": _DEFAULT_UA,
        "Origin": "https://www.youtube.com",
        "Referer": "https://www.youtube.com/",
    }
    if headers:
        hdrs.update(headers)

    payload = json.dumps(body, ensure_ascii=False)

    async def _do(c: httpx.AsyncClient) -> httpx.Response:
        last_err: Optional[Exception] = None
        for attempt in range(MAX_RETRIES):
            try:
                resp = await c.post(
                    proxy_url, content=payload, headers=hdrs, timeout=req_timeout,
                )
                if _rec:
                    _rec(PLATFORM, resp.status_code)
                if resp.status_code == 200:
                    return resp
                if resp.status_code in (429, 403):
                    wait = RETRY_BACKOFF_BASE * (2 ** attempt)
                    logger.warning(
                        "POST HTTP %d from scrape.do, 重试 %ds (%d/%d)",
                        resp.status_code, wait, attempt + 1, MAX_RETRIES,
                    )
                    await asyncio.sleep(wait)
                    continue
                return resp
            except httpx.HTTPError as e:
                last_err = e
                if attempt < MAX_RETRIES - 1:
                    await asyncio.sleep(RETRY_BACKOFF_BASE * (2 ** attempt))
                else:
                    raise
        if last_err:
            raise last_err
        return resp  # type: ignore

    if client is not None:
        return await _do(client)
    async with httpx.AsyncClient() as c:
        return await _do(c)


# ───────────────── HTML / JSON 解析 ─────────────────


def extract_json_var(html: str, var_name: str) -> Optional[Dict[str, Any]]:
    """通用提取页面里的 `var NAME = {...};` JSON 对象。"""
    m = re.search(var_name + r"\s*=\s*", html)
    if not m:
        return None
    decoder = json.JSONDecoder()
    try:
        data, _ = decoder.raw_decode(html, m.end())
        return data
    except json.JSONDecodeError:
        return None


def extract_ytcfg(html: str) -> Dict[str, Any]:
    """合并页面里所有 ``ytcfg.set({...})`` 的内容。"""
    cfg: Dict[str, Any] = {}
    for m in re.finditer(r"ytcfg\.set\s*\(\s*", html):
        decoder = json.JSONDecoder()
        try:
            obj, _ = decoder.raw_decode(html, m.end())
            if isinstance(obj, dict):
                cfg.update(obj)
        except json.JSONDecodeError:
            continue
    return cfg


def dig(obj: Any, *keys: Any, default: Any = None) -> Any:
    """按 key/index 链安全取值。"""
    cur = obj
    for k in keys:
        if cur is None:
            return default
        if isinstance(k, int):
            if isinstance(cur, list) and -len(cur) <= k < len(cur):
                cur = cur[k]
            else:
                return default
        else:
            if isinstance(cur, dict) and k in cur:
                cur = cur[k]
            else:
                return default
    return cur if cur is not None else default


def text_of(obj: Any) -> Optional[str]:
    """YouTube 富文本节点 → 字符串（simpleText / runs / 纯字符串）。"""
    if obj is None:
        return None
    if isinstance(obj, str):
        return obj
    if isinstance(obj, dict):
        if "simpleText" in obj:
            return obj["simpleText"]
        if "content" in obj and isinstance(obj["content"], str):
            return obj["content"]
        runs = obj.get("runs")
        if isinstance(runs, list):
            return "".join(r.get("text", "") for r in runs if isinstance(r, dict))
    return None


def parse_count_short(s: Optional[str]) -> Optional[int]:
    """把 ``1.2M`` / ``42K`` / ``3.4B`` / ``1,234`` 这类文本转 int。"""
    if not s:
        return None
    txt = s.replace(",", "").strip().lower()
    m = re.search(r"([\d\.]+)\s*([kmb])?", txt)
    if not m:
        return None
    try:
        num = float(m.group(1))
    except ValueError:
        return None
    mult = {"k": 1_000, "m": 1_000_000, "b": 1_000_000_000}.get(m.group(2) or "", 1)
    return int(num * mult)


def pick_best_image(sources: Any) -> Optional[str]:
    """从 image sources 列表里挑尺寸最大的 url。"""
    if not isinstance(sources, list) or not sources:
        return None
    best = None
    best_w = -1
    for s in sources:
        if not isinstance(s, dict):
            continue
        w = s.get("width") or 0
        u = s.get("url")
        if u and w > best_w:
            best_w = w
            best = u
    return best


# ───────────────── 输入归一化 ─────────────────

_URL_CHANNEL_RE = re.compile(
    r"(?:https?://)?(?:www\.|m\.)?youtube\.com/"
    r"(channel/UC[\w-]{20,24}|@[\w\.\-]+|c/[\w\.\-]+|user/[\w\.\-]+)",
    re.IGNORECASE,
)
_CHANNEL_ID_RE = re.compile(r"^UC[\w-]{20,24}$")
_HANDLE_LIKE_RE = re.compile(r"^@?[\w\.\-]+$")


def normalize_channel_token(val: str) -> Optional[str]:
    """把各种形式统一成内部 handle / channel_id 字符串（不带 @）。

    返回 None 表示非法输入。规则:
      - ``@foo`` / ``foo``          → ``foo``                 (handle，按字符集裁剪)
      - ``UCxxxxxxxxxxxxxxxxxxxxxx`` → ``UCxxxxxxxxxxxxxxxxxxxxxx`` (channel id)
      - ``https://youtube.com/@foo`` / ``/channel/UC.../`` 等 → handle/channel_id
    """
    if not isinstance(val, str):
        return None
    s = val.strip()
    if not s:
        return None

    m = _URL_CHANNEL_RE.search(s)
    if m:
        part = m.group(1)
        if part.startswith("@"):
            return part[1:]
        if part.startswith("channel/"):
            return part[len("channel/"):]
        if part.startswith(("c/", "user/")):
            return part.split("/", 1)[1]

    if _CHANNEL_ID_RE.match(s):
        return s

    if _HANDLE_LIKE_RE.match(s):
        return s.lstrip("@")
    return None


def build_channel_url(token: str) -> str:
    """归一化后的 token → 频道主页 URL。"""
    if _CHANNEL_ID_RE.match(token):
        return f"https://www.youtube.com/channel/{token}"
    return f"https://www.youtube.com/@{token}"


def build_channel_videos_url(token: str) -> str:
    return build_channel_url(token).rstrip("/") + "/videos"


_VIDEO_ID_RE = re.compile(r"^[\w-]{11}$")
_WATCH_URL_RE = re.compile(
    r"(?:https?://)?(?:www\.|m\.)?youtube\.com/"
    r"(?:watch\?.*?v=|shorts/|embed/|v/)([\w-]{11})",
    re.IGNORECASE,
)
_YOUTU_BE_RE = re.compile(
    r"(?:https?://)?youtu\.be/([\w-]{11})", re.IGNORECASE,
)


def parse_video_id(token: str) -> str:
    """从多种形式提取 11 字符 video id；非法抛 ValueError。"""
    s = token.strip()
    m = _WATCH_URL_RE.search(s)
    if m:
        return m.group(1)
    m = _YOUTU_BE_RE.search(s)
    if m:
        return m.group(1)
    if _VIDEO_ID_RE.match(s):
        return s
    raise ValueError(f"无法解析 video id: {token!r}")


def build_watch_url(video_id: str) -> str:
    return f"https://www.youtube.com/watch?v={video_id}"
