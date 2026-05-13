"""
TikTok scrape.do HTTP 客户端 — 通过 scrape.do 代理抓取 TikTok 页面。

特性：
- 可选 ``TIKTOK_SCRAPE_DO_SUPER=true`` 时在 URL 上加 ``super=true``（住宅/移动池，与同仓库 IG/X/Youtube 对齐）
- 支持 render + playWithBrowser 用于 posts 抓取
- 重试 / 退避（403, 429, 5xx）
- Prometheus 指标接入

注意：scrape.do TikTok 渲染请求一般 ≥3s，且 returnJSON 模式下响应较大，
为简化实现这里使用同步 requests（在 server 中通过 asyncio.to_thread 调度）。
"""

import json
import logging
import os
import random
import re
import time
from typing import Any, Dict, List, Optional
from urllib.parse import quote

import requests

from _utils import redact_token, utcnow_iso  # noqa: F401  re-exported

logger = logging.getLogger("social_enrich.tiktok")

SCRAPE_DO_TOKEN: str = os.getenv("SCRAPE_DO_TOKEN", "").strip()
REQUEST_TIMEOUT: int = int(os.getenv("TIKTOK_REQUEST_TIMEOUT", os.getenv("REQUEST_TIMEOUT", "60")))
REQUEST_DELAY: float = float(os.getenv("TIKTOK_REQUEST_DELAY", os.getenv("REQUEST_DELAY", "3.0")))
MAX_RETRIES: int = int(os.getenv("TIKTOK_MAX_RETRIES", "3"))
RETRY_BACKOFF_BASE: int = int(os.getenv("TIKTOK_RETRY_BACKOFF_BASE", "5"))

SCRAPE_DO_API_URL = "https://api.scrape.do"
PLATFORM = "tiktok"

# 可选：手动开启 super=true（住宅/移动池），与同仓库 IG/X/Youtube 对齐；默认关闭以保持历史请求形态
_TIKTOK_SCRAPE_SUPER: bool = os.getenv("TIKTOK_SCRAPE_DO_SUPER", "").lower() in (
    "1", "true", "yes",
)
# 可选：geoCode；不设则不拼接，减少与 render 组合的兼容性问题
_TIKTOK_GEO: str = os.getenv("TIKTOK_GEO_CODE", "").strip()

HYDRATION_PATTERN = re.compile(
    r'<script\s+id="__UNIVERSAL_DATA_FOR_REHYDRATION__"[^>]*>(.*?)</script>',
    re.DOTALL,
)


# ───────────────── 通用工具 ─────────────────


def _check_token() -> str:
    token = SCRAPE_DO_TOKEN or os.getenv("SCRAPE_DO_TOKEN", "").strip()
    if not token:
        raise RuntimeError("SCRAPE_DO_TOKEN is not set.")
    return token


def throttle(base: Optional[float] = None) -> None:
    delay = base if base is not None else REQUEST_DELAY
    if delay > 0:
        jitter = random.uniform(0, delay * 0.5)
        time.sleep(delay + jitter)


# ───────────────── Scrape.do 请求层 ─────────────────


def scrapedo_get(
    target_url: str,
    *,
    render: bool = False,
    return_json: bool = False,
    block_resources: bool = True,
    custom_wait: int = 0,
    play_with_browser: Optional[List[Dict]] = None,
    proxy_pool: Optional[str] = None,
    timeout: int = 120,
) -> Any:
    """发送 Scrape.do API 请求，带重试。

    返回:
        - return_json=True: 解析后的 JSON dict
        - 否则:             响应正文字符串
    """
    try:
        from metrics import record_scrape_do_call as _rec
    except ImportError:
        _rec = None

    token = _check_token()

    params = f"token={token}&url={quote(target_url, safe='')}"
    if _TIKTOK_SCRAPE_SUPER:
        params += "&super=true"
    if _TIKTOK_GEO:
        params += f"&geoCode={_TIKTOK_GEO}"
    if render:
        params += "&render=true"
    if return_json:
        params += "&returnJSON=true"
    if not block_resources:
        params += "&blockResources=false"
    if custom_wait > 0:
        params += f"&customWait={custom_wait}"
    if play_with_browser:
        encoded = quote(json.dumps(play_with_browser), safe="")
        params += f"&playWithBrowser={encoded}"
    if proxy_pool:
        params += f"&proxy_pool={proxy_pool}"

    url = f"{SCRAPE_DO_API_URL}?{params}"

    last_err: Optional[Exception] = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = requests.get(url, timeout=timeout)
            if _rec:
                _rec(PLATFORM, resp.status_code)

            if return_json:
                data = resp.json()
                if isinstance(data, dict) and data.get("StatusCode") in (400, 502):
                    msg = data.get("Message", ["unknown error"])
                    if attempt < MAX_RETRIES:
                        wait = RETRY_BACKOFF_BASE * attempt
                        logger.warning(
                            "Scrape.do error (attempt %d/%d): %s — retrying in %ds",
                            attempt, MAX_RETRIES, msg, wait,
                        )
                        time.sleep(wait)
                        continue
                    raise RuntimeError(
                        f"Scrape.do error after {MAX_RETRIES} attempts: {msg}"
                    )
                return data

            if resp.status_code != 200:
                if attempt < MAX_RETRIES:
                    wait = RETRY_BACKOFF_BASE * attempt
                    logger.warning(
                        "Scrape.do HTTP %d (attempt %d/%d) — retrying in %ds",
                        resp.status_code, attempt, MAX_RETRIES, wait,
                    )
                    time.sleep(wait)
                    continue
                resp.raise_for_status()
            return resp.text

        except requests.exceptions.Timeout as e:
            last_err = e
            if attempt < MAX_RETRIES:
                wait = RETRY_BACKOFF_BASE * attempt
                logger.warning(
                    "Scrape.do timeout (attempt %d/%d) — retrying in %ds",
                    attempt, MAX_RETRIES, wait,
                )
                time.sleep(wait)
                continue
            raise

    if last_err:
        raise last_err


# ───────────────── Profile 解析工具 ─────────────────


def extract_hydration_json(html: str) -> Dict[str, Any]:
    """从 TikTok 渲染页面中提取 __UNIVERSAL_DATA_FOR_REHYDRATION__ JSON。"""
    match = HYDRATION_PATTERN.search(html)
    if not match:
        raise RuntimeError(
            "Could not find __UNIVERSAL_DATA_FOR_REHYDRATION__ in page HTML. "
            "TikTok may have changed its page structure."
        )
    return json.loads(match.group(1).strip())


def find_user_info(hydration: Dict[str, Any]) -> Dict[str, Any]:
    """从 hydration JSON 中定位 userInfo 对象（兼容多版本结构）。"""
    scope = hydration.get("__DEFAULT_SCOPE__", {})
    user_detail = scope.get("webapp.user-detail", {})
    user_info = user_detail.get("userInfo")
    if user_info:
        return user_info

    if "UserModule" in hydration:
        users = hydration["UserModule"].get("users", {})
        stats = hydration["UserModule"].get("stats", {})
        if users:
            key = next(iter(users))
            return {"user": users[key], "stats": stats.get(key, {})}

    raise RuntimeError("Could not locate userInfo in hydration JSON")


def fix_int_overflow(val: Any) -> Any:
    """修正 TikTok 32 位整数溢出（如超大赞数变为负数）。"""
    if isinstance(val, int) and val < 0:
        return val + (1 << 32)
    return val


def parse_profile(user_info: Dict[str, Any]) -> Dict[str, Any]:
    """从 TikTok userInfo 对象中提取结构化 profile 字段。

    优先使用 statsV2（字符串值，无溢出），回退到 stats + 溢出修正。
    """
    user = user_info.get("user", {})
    stats_v2 = user_info.get("statsV2", {})
    stats = user_info.get("stats", {})

    def _stat(key: str) -> Any:
        v2 = stats_v2.get(key)
        if v2 is not None:
            try:
                return int(v2)
            except (ValueError, TypeError):
                pass
        return fix_int_overflow(stats.get(key))

    return {
        "id": user.get("id"),
        "unique_id": user.get("uniqueId"),
        "nickname": user.get("nickname"),
        "signature": user.get("signature"),
        "avatar_large": user.get("avatarLarger"),
        "avatar_medium": user.get("avatarMedium"),
        "avatar_thumb": user.get("avatarThumb"),
        "sec_uid": user.get("secUid"),
        "verified": user.get("verified"),
        "private_account": user.get("privateAccount"),
        "region": user.get("region"),
        "language": user.get("language"),
        "commerce_user": user.get("commerceUserInfo", {}).get("commerceUser", False),
        "bio_link": (user.get("bioLink") or {}).get("link"),
        "relation": user.get("relation"),
        "open_favorite": user.get("openFavorite"),
        "follower_count": _stat("followerCount"),
        "following_count": _stat("followingCount"),
        "heart_count": _stat("heartCount") or _stat("heart"),
        "video_count": _stat("videoCount"),
        "digg_count": _stat("diggCount"),
        "friend_count": _stat("friendCount"),
    }


def fetch_profile_raw(username: str) -> Dict[str, Any]:
    """通过 Scrape.do 标准代理获取 TikTok 用户页面并解析 userInfo。

    无需 JS 渲染，1 credit，~3s。
    """
    target_url = f"https://www.tiktok.com/@{username}"
    html = scrapedo_get(target_url, timeout=max(REQUEST_TIMEOUT, 30))
    hydration = extract_hydration_json(html)
    return find_user_info(hydration)
