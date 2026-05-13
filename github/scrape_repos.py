"""GitHub Repos Scraper（async）— 用户全部 source 仓库。

支持流式回调（on_page），可在 job 模式中边抓边落库。
"""

import logging
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Dict, List, Optional

import httpx

from .http_client import GITHUB_API_BASE, AdaptiveConcurrency, scrape_get

logger = logging.getLogger("social_enrich.github")

PageCallback = Callable[[List[Dict[str, Any]], int], Awaitable[None]]


def _normalize_repo(repo: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "name": repo.get("name"),
        "full_name": repo.get("full_name"),
        "description": repo.get("description"),
        "language": repo.get("language"),
        "topics": repo.get("topics", []),
        "html_url": repo.get("html_url"),
        "stargazers_count": repo.get("stargazers_count", 0),
        "forks_count": repo.get("forks_count", 0),
        "watchers_count": repo.get("watchers_count", 0),
        "open_issues_count": repo.get("open_issues_count", 0),
        "fork": repo.get("fork", False),
        "archived": repo.get("archived", False),
        "created_at": repo.get("created_at"),
        "updated_at": repo.get("updated_at"),
        "pushed_at": repo.get("pushed_at"),
    }


async def _list_user_repos(
    username: str,
    client: httpx.AsyncClient,
    *,
    max_count: int = 0,
    include_forks: bool = False,
    adaptive: Optional[AdaptiveConcurrency] = None,
    on_page: Optional[PageCallback] = None,
    start_idx: int = 0,
) -> List[Dict[str, Any]]:
    all_repos: List[Dict[str, Any]] = []
    per_page = 100
    page = 1
    url = f"{GITHUB_API_BASE}/users/{username}/repos"
    headers = {"Accept": "application/vnd.github+json"}
    accumulated_idx = start_idx

    while True:
        if max_count and len(all_repos) >= max_count:
            break
        params = {"type": "owner", "sort": "updated", "per_page": per_page, "page": page}
        try:
            resp, should_stop = await scrape_get(
                url, headers=headers, params=params,
                client=client, adaptive=adaptive,
            )
            if should_stop:
                break
            repos = resp.json()
            if not isinstance(repos, list) or not repos:
                break

            page_items: List[Dict[str, Any]] = []
            for repo in repos:
                if not include_forks and repo.get("fork", False):
                    continue
                page_items.append(_normalize_repo(repo))
                if max_count and (len(all_repos) + len(page_items)) >= max_count:
                    break

            all_repos.extend(page_items)
            if on_page and page_items:
                await on_page(page_items, accumulated_idx)
                accumulated_idx += len(page_items)

            logger.info(
                "  repos [%s] page %d: +%d (累计 %d)",
                username, page, len(page_items), len(all_repos),
            )
            if len(repos) < per_page:
                break
            page += 1
        except Exception as e:
            logger.error("获取仓库失败 [%s] page=%d: %s", username, page, e)
            break

    if max_count and len(all_repos) > max_count:
        all_repos = all_repos[:max_count]
    return all_repos


async def get_repos(
    username: str,
    *,
    max_count: int = 0,
    include_forks: bool = False,
    client: Optional[httpx.AsyncClient] = None,
    adaptive: Optional[AdaptiveConcurrency] = None,
    on_page: Optional[PageCallback] = None,
    start_idx: int = 0,
) -> Dict[str, Any]:
    """聚合接口：返回某用户的全部 source 仓库。

    on_page: 可选的逐页回调（用于 job 流式落库）。
    """
    result: Dict[str, Any] = {
        "username": username,
        "repos": [],
        "repos_count": 0,
        "success": False,
        "error": None,
        "fetched_at": datetime.now(timezone.utc).isoformat(),
    }
    logger.info(
        "get_repos username=%s max=%s include_forks=%s",
        username, max_count or "all", include_forks,
    )
    own_client = False
    if client is None:
        client = httpx.AsyncClient(limits=httpx.Limits(max_connections=4))
        own_client = True

    try:
        repos = await _list_user_repos(
            username, client,
            max_count=max_count,
            include_forks=include_forks,
            adaptive=adaptive,
            on_page=on_page,
            start_idx=start_idx,
        )
        result["repos"] = repos
        result["repos_count"] = len(repos)
        result["success"] = True
    except Exception as e:
        logger.error("get_repos failed username=%s error=%s", username, e)
        result["error"] = str(e)
    finally:
        if own_client:
            await client.aclose()

    return result
