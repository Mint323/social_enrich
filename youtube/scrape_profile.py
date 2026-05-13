"""YouTube Channel Profile Scraper — 通过 scrape.do 抓取频道页并解析 ``ytInitialData``。

对外 API 与 ``ins.scrape_profile`` / ``tiktok.scrape_profile`` 保持一致：

    async def get_profile(username: str) -> dict
"""

from __future__ import annotations

import logging
from typing import Any, Dict, List, Optional

import httpx

from _utils import utcnow_iso

from ._client import (
    build_channel_url,
    dig,
    extract_json_var,
    normalize_channel_token,
    parse_count_short,
    pick_best_image,
    scrape_do_get,
    text_of,
)

logger = logging.getLogger("social_enrich.youtube")


# ───────────────── 解析 ─────────────────


def _build_profile(data: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """从 ytInitialData 构造扁平化 profile。兼容新旧两种 header 结构。"""
    meta = dig(data, "metadata", "channelMetadataRenderer") or {}
    microformat = dig(data, "microformat", "microformatDataRenderer") or {}
    header_old = dig(data, "header", "c4TabbedHeaderRenderer") or {}
    page_header = dig(
        data, "header", "pageHeaderRenderer", "content", "pageHeaderViewModel",
    ) or {}

    if not (meta or header_old or page_header):
        return None

    name = (
        meta.get("title")
        or text_of(dig(page_header, "title", "dynamicTextViewModel", "text"))
        or header_old.get("title")
    )

    channel_id = meta.get("externalId") or header_old.get("channelId")
    vanity_url = meta.get("vanityChannelUrl")

    handle: Optional[str] = None
    if vanity_url:
        import re as _re
        m = _re.search(r"/(@[\w\.\-]+)$", vanity_url)
        if m:
            handle = m.group(1)
    if not handle:
        handle_obj = header_old.get("channelHandleText")
        if isinstance(handle_obj, dict):
            handle = handle_obj.get("simpleText")

    description = meta.get("description") or microformat.get("description")

    avatar_url: Optional[str] = None
    avatar_thumbs = (
        dig(meta, "avatar", "thumbnails")
        or dig(header_old, "avatar", "thumbnails")
    )
    if isinstance(avatar_thumbs, list) and avatar_thumbs:
        avatar_url = avatar_thumbs[-1].get("url")
    if not avatar_url:
        avatar_url = pick_best_image(
            dig(page_header, "image", "decoratedAvatarViewModel",
                "avatar", "avatarViewModel", "image", "sources")
        )

    banner_url: Optional[str] = None
    banner_thumbs = dig(header_old, "banner", "thumbnails")
    if isinstance(banner_thumbs, list) and banner_thumbs:
        banner_url = banner_thumbs[-1].get("url")
    if not banner_url:
        banner_url = pick_best_image(
            dig(page_header, "banner", "imageBannerViewModel", "image", "sources")
        )

    sub_text = text_of(header_old.get("subscriberCountText"))
    vids_text = text_of(header_old.get("videosCountText"))

    # 新版 header: 订阅/视频数放在 metadata rows 里
    if not sub_text or not vids_text:
        rows = dig(page_header, "metadata", "contentMetadataViewModel", "metadataRows") or []
        texts: List[str] = []
        for row in rows:
            for p in (dig(row, "metadataParts") or []):
                t = text_of(dig(p, "text"))
                if t:
                    texts.append(t)
        for t in texts:
            low = t.lower()
            if "subscriber" in low and not sub_text:
                sub_text = t
            elif "video" in low and not vids_text:
                vids_text = t

    return {
        "name": name,
        "handle": handle,
        "channel_id": channel_id,
        "vanity_channel_url": vanity_url,
        "description": description,
        "avatar_url": avatar_url,
        "banner_url": banner_url,
        "subscriber_count_text": sub_text,
        "subscriber_count": parse_count_short(sub_text),
        "video_count_text": vids_text,
        "video_count": parse_count_short(vids_text),
        "keywords": meta.get("keywords"),
        "is_family_safe": meta.get("isFamilySafe"),
        "available_country_codes": meta.get("availableCountryCodes"),
        "canonical_url": microformat.get("urlCanonical"),
    }


# ───────────────── 公共 API ─────────────────


async def get_profile(
    username: str,
    *,
    client: Optional[httpx.AsyncClient] = None,
) -> Dict[str, Any]:
    """抓取单个 YouTube 频道的 profile。

    ``username`` 可为：``@handle`` / 裸 handle / ``UCxxxxxx`` channel id /
    频道 URL。内部统一归一化。
    """
    try:
        from metrics import record_profile as _rec
    except ImportError:
        _rec = None

    result: Dict[str, Any] = {
        "username": username,
        "url": None,
        "profile": None,
        "success": False,
        "error": None,
        "fetched_at": utcnow_iso(),
    }

    token = normalize_channel_token(username)
    if not token:
        result["error"] = f"invalid YouTube channel input: {username!r}"
        if _rec:
            _rec("failed")
        return result

    url = build_channel_url(token)
    result["url"] = url
    logger.info("get_profile username=%s url=%s", username, url)

    try:
        resp = await scrape_do_get(url, client=client)
        if resp.status_code != 200:
            result["error"] = f"HTTP {resp.status_code}"
            if _rec:
                _rec("failed")
            return result

        data = extract_json_var(resp.text, r"ytInitialData")
        if not data:
            result["error"] = "未找到 ytInitialData（页面结构变更或风控拦截）"
            if _rec:
                _rec("failed")
            return result

        profile = _build_profile(data)
        if not profile:
            result["error"] = "频道数据未找到（可能不存在或已关闭）"
            if _rec:
                _rec("failed")
            return result

        result["profile"] = profile
        result["success"] = True
        if _rec:
            _rec("success")
    except Exception as e:  # noqa: BLE001
        logger.error("get_profile failed username=%s error=%s", username, e)
        result["error"] = str(e)
        if _rec:
            _rec("failed")
    return result
