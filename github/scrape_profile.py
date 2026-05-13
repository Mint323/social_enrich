"""GitHub Profile Scraper（async）— profile + readme + social_accounts。"""

import asyncio
import logging
from datetime import datetime, timezone
from typing import Any, Dict, Optional

import httpx

from .http_client import GITHUB_API_BASE, AdaptiveConcurrency, scrape_get

logger = logging.getLogger("social_enrich.github")


async def _get_user_profile(username: str, client: httpx.AsyncClient,
                            adaptive: Optional[AdaptiveConcurrency] = None) -> Optional[Dict]:
    url = f"{GITHUB_API_BASE}/users/{username}"
    headers = {"Accept": "application/vnd.github+json"}
    resp, should_stop = await scrape_get(url, headers=headers, client=client, adaptive=adaptive)
    if should_stop and resp.status_code == 404:
        return None
    if resp.status_code != 200:
        logger.warning("get_user_profile [%s] HTTP %d", username, resp.status_code)
        return None
    return resp.json()


async def _get_user_readme(username: str, client: httpx.AsyncClient,
                           adaptive: Optional[AdaptiveConcurrency] = None) -> Optional[str]:
    url = f"{GITHUB_API_BASE}/repos/{username}/{username}/readme"
    headers = {"Accept": "application/vnd.github.raw"}
    resp, should_stop = await scrape_get(url, headers=headers, client=client, adaptive=adaptive)
    if should_stop and resp.status_code == 404:
        return None
    if resp.status_code != 200:
        return None
    return resp.text


async def _get_social_accounts(username: str, client: httpx.AsyncClient,
                               adaptive: Optional[AdaptiveConcurrency] = None) -> list:
    url = f"{GITHUB_API_BASE}/users/{username}/social_accounts"
    headers = {"Accept": "application/vnd.github+json"}
    resp, should_stop = await scrape_get(url, headers=headers, client=client, adaptive=adaptive)
    if resp.status_code != 200:
        return []
    return resp.json()


def _normalize_profile(profile: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "login": profile.get("login"),
        "id": profile.get("id"),
        "name": profile.get("name"),
        "bio": profile.get("bio"),
        "company": profile.get("company"),
        "blog": profile.get("blog"),
        "location": profile.get("location"),
        "email": profile.get("email"),
        "twitter_username": profile.get("twitter_username"),
        "html_url": profile.get("html_url"),
        "avatar_url": profile.get("avatar_url"),
        "public_repos": profile.get("public_repos", 0),
        "public_gists": profile.get("public_gists", 0),
        "followers": profile.get("followers", 0),
        "following": profile.get("following", 0),
        "created_at": profile.get("created_at"),
        "updated_at": profile.get("updated_at"),
    }


async def get_profile(
    username: str,
    *,
    client: Optional[httpx.AsyncClient] = None,
    adaptive: Optional[AdaptiveConcurrency] = None,
) -> Dict[str, Any]:
    """聚合接口：返回 profile + readme + social_accounts。"""
    result: Dict[str, Any] = {
        "username": username,
        "profile": None,
        "readme": None,
        "social_accounts": [],
        "success": False,
        "error": None,
        "fetched_at": datetime.now(timezone.utc).isoformat(),
    }
    logger.info("get_profile username=%s", username)

    own_client = False
    if client is None:
        client = httpx.AsyncClient(limits=httpx.Limits(max_connections=4))
        own_client = True

    try:
        profile, readme, social = await asyncio.gather(
            _get_user_profile(username, client, adaptive),
            _get_user_readme(username, client, adaptive),
            _get_social_accounts(username, client, adaptive),
            return_exceptions=False,
        )
        if profile is None:
            result["error"] = "user not found or fetch failed"
            return result
        result["profile"] = _normalize_profile(profile)
        result["readme"] = readme
        result["social_accounts"] = social
        result["success"] = True
    except Exception as e:
        logger.error("get_profile failed username=%s error=%s", username, e)
        result["error"] = str(e)
    finally:
        if own_client:
            await client.aclose()

    return result
