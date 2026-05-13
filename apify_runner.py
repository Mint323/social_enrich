"""统一的 Apify actor runner（async）。

之前 ``x/apify_client.py``、``ins/apify_client.py``、``tiktok/apify_client.py``
三份几乎完全相同的实现已迁移到此处，三个子包仅保留薄壳 re-export。

特性：
- 全异步（共享一个 module-level ``httpx.AsyncClient``，复用连接）
- sync (``run-sync-get-dataset-items``) → async (``runs`` + 轮询) fallback
- 重试 / 指数退避 + 抖动
- 可注入 metrics hook（与 ``metrics.record_apify_call`` 对接）
"""

from __future__ import annotations

import asyncio
import logging
import os
import random
import time
from typing import Any, Callable, Dict, List, Optional, Tuple

import httpx

logger = logging.getLogger("social_enrich.apify")

BASE_URL = "https://api.apify.com/v2"
APIFY_MAX_RETRIES: int = int(os.getenv("APIFY_MAX_RETRIES", "3"))
APIFY_RETRY_BASE: float = float(os.getenv("APIFY_RETRY_BASE", "2.0"))

_RETRYABLE_STATUS = {429, 500, 502, 503, 504}
_RETRYABLE_EXC: Tuple[type, ...] = (
    httpx.ReadTimeout,
    httpx.ConnectError,
    httpx.ConnectTimeout,
    httpx.RemoteProtocolError,
)

# ───────────────── 共享 token / client ─────────────────

_cached_token: Optional[str] = None


def _check_token() -> str:
    """读取 APIFY_API_TOKEN，结果缓存到 module 级。"""
    global _cached_token
    if _cached_token:
        return _cached_token
    token = os.getenv("APIFY_API_TOKEN", "").strip()
    if not token:
        raise RuntimeError(
            "APIFY_API_TOKEN is not set. "
            "Add it to .env or export it before starting the service."
        )
    _cached_token = token
    return token


_client_lock = asyncio.Lock()
_shared_client: Optional[httpx.AsyncClient] = None


async def _get_client() -> httpx.AsyncClient:
    """惰性创建共享 httpx.AsyncClient（连接池可复用）。"""
    global _shared_client
    if _shared_client is not None and not _shared_client.is_closed:
        return _shared_client
    async with _client_lock:
        if _shared_client is None or _shared_client.is_closed:
            _shared_client = httpx.AsyncClient(
                limits=httpx.Limits(
                    max_connections=20,
                    max_keepalive_connections=20,
                ),
                timeout=httpx.Timeout(60.0),
            )
    return _shared_client


async def aclose() -> None:
    """供 server lifespan 关闭时调用。"""
    global _shared_client
    if _shared_client is not None and not _shared_client.is_closed:
        await _shared_client.aclose()
    _shared_client = None


# ───────────────── Metrics hook ─────────────────

MetricsHook = Callable[[str, str, float, float], None]
_metrics_hook: Optional[MetricsHook] = None


def set_metrics_hook(hook: MetricsHook) -> None:
    """注册 ``hook(actor, status, elapsed, cost_usd) -> None``。"""
    global _metrics_hook
    _metrics_hook = hook


def _emit_metric(actor: str, status: str, elapsed: float, cost_usd: float = 0.0) -> None:
    if _metrics_hook is None:
        return
    try:
        _metrics_hook(actor, status, elapsed, cost_usd)
    except Exception as e:
        logger.debug("metrics hook failed: %s", e)


# ───────────────── HTTP 调用（一次） ─────────────────

def _sync_url(actor_id: str) -> str:
    return f"{BASE_URL}/acts/{actor_id}/run-sync-get-dataset-items"


def _async_url(actor_id: str) -> str:
    return f"{BASE_URL}/acts/{actor_id}/runs"


async def _run_sync_once(
    client: httpx.AsyncClient,
    actor_id: str,
    payload: Dict[str, Any],
    token: str,
    timeout: int,
) -> List[Dict]:
    resp = await client.post(
        _sync_url(actor_id),
        params={"token": token},
        json=payload,
        timeout=timeout,
    )
    if resp.status_code in (200, 201, 202):
        return resp.json()
    if resp.status_code in _RETRYABLE_STATUS:
        raise httpx.ConnectError(f"Retryable HTTP {resp.status_code}: {resp.text[:200]}")
    raise RuntimeError(f"Apify sync call failed ({resp.status_code}): {resp.text[:300]}")


async def _run_async_once(
    client: httpx.AsyncClient,
    actor_id: str,
    payload: Dict[str, Any],
    token: str,
    timeout: int,
) -> Tuple[List[Dict], float]:
    resp = await client.post(
        _async_url(actor_id),
        params={"token": token},
        json=payload,
        timeout=30,
    )
    if resp.status_code in _RETRYABLE_STATUS:
        raise httpx.ConnectError(f"Retryable HTTP {resp.status_code}: {resp.text[:200]}")
    if resp.status_code not in (200, 201):
        raise RuntimeError(f"Apify async run failed ({resp.status_code}): {resp.text[:300]}")

    body = resp.json()
    run_data = body.get("data", body)
    run_id = run_data.get("id")
    dataset_id = run_data.get("defaultDatasetId")
    logger.info("Apify run started: run_id=%s dataset=%s", run_id, dataset_id)

    cost_usd = 0.0
    deadline = time.time() + timeout
    while time.time() < deadline:
        status_resp = await client.get(
            f"{BASE_URL}/actor-runs/{run_id}",
            params={"token": token},
            timeout=15,
        )
        run_info = status_resp.json().get("data", {})
        status = run_info.get("status", "UNKNOWN")
        if status == "SUCCEEDED":
            cost_usd = float(run_info.get("usageTotalUsd") or 0)
            if cost_usd:
                logger.info("Apify run %s cost: $%.4f", run_id, cost_usd)
            break
        if status in ("FAILED", "ABORTED", "TIMED-OUT"):
            raise RuntimeError(f"Actor run {status} (run_id={run_id})")
        await asyncio.sleep(4)
    else:
        raise RuntimeError(f"Timed out waiting for actor run {run_id}")

    items_resp = await client.get(
        f"{BASE_URL}/datasets/{dataset_id}/items",
        params={"token": token, "format": "json"},
        timeout=60,
    )
    if items_resp.status_code != 200:
        raise RuntimeError(
            f"Dataset fetch failed ({items_resp.status_code}): {items_resp.text[:200]}"
        )
    return items_resp.json(), cost_usd


# ───────────────── 重试包装 ─────────────────

async def _retry_loop(
    fn: Callable[[], Any],
    *,
    actor_short: str,
    mode: str,
    max_retries: int = APIFY_MAX_RETRIES,
) -> Any:
    """通用重试调用（指数退避 + 抖动）。返回 fn 的结果，或抛出最后一个异常。"""
    last_exc: Optional[Exception] = None
    for attempt in range(max_retries):
        try:
            return await fn()
        except _RETRYABLE_EXC as e:
            last_exc = e
            if attempt < max_retries - 1:
                wait = APIFY_RETRY_BASE * (2 ** attempt) + random.uniform(0, 1)
                logger.warning(
                    "actor=%s %s attempt %d/%d failed: %s; retry in %.1fs",
                    actor_short, mode, attempt + 1, max_retries, e, wait,
                )
                await asyncio.sleep(wait)
    if last_exc is not None:
        raise last_exc
    raise RuntimeError("retry loop exited without exception")  # pragma: no cover


async def run_actor(
    actor_id: str,
    payload: Dict[str, Any],
    timeout: int = 120,
) -> List[Dict]:
    """运行 Apify actor，sync→async fallback + 自动重试。"""
    token = _check_token()
    actor_short = actor_id.split("~")[-1].split("/")[-1]
    start = time.time()
    client = await _get_client()

    # --- sync 模式 ---
    try:
        items = await _retry_loop(
            lambda: _run_sync_once(client, actor_id, payload, token, timeout),
            actor_short=actor_short, mode="sync",
        )
        elapsed = time.time() - start
        logger.info(
            "actor=%s mode=sync items=%d elapsed=%.1fs",
            actor_short, len(items), elapsed,
        )
        _emit_metric(actor_short, "success", elapsed, 0.0)
        return items
    except (_RETRYABLE_EXC + (RuntimeError,)) as sync_exc:
        # 包括：网络类可重试异常耗尽、以及 Apify sync 端点本身的 408/4xx
        # （如 run-timeout-exceeded，sync 端点硬性 300s 限制），统一回落异步轮询。
        logger.warning(
            "actor=%s sync failed (%s: %s); falling back to async polling",
            actor_short, type(sync_exc).__name__, str(sync_exc)[:200],
        )

    # --- async 模式 ---
    try:
        items, cost = await _retry_loop(
            lambda: _run_async_once(client, actor_id, payload, token, timeout + 120),
            actor_short=actor_short, mode="async",
        )
        elapsed = time.time() - start
        logger.info(
            "actor=%s mode=async items=%d elapsed=%.1fs cost=$%.4f",
            actor_short, len(items), elapsed, cost,
        )
        _emit_metric(actor_short, "success", elapsed, cost)
        return items
    except Exception as e:
        elapsed = time.time() - start
        _emit_metric(actor_short, "failed", elapsed, 0.0)
        raise RuntimeError(
            f"Apify actor {actor_short} failed after sync+async retries: {e}"
        ) from e


# ───────────────── 低层 helper（专供大体量 follower job 引擎使用） ─────────────────
#
# 与 ``run_actor`` 的区别：
#   - 把 "start run / wait until terminal / fetch dataset items" 拆成三步独立 API
#   - dataset items 走 **分页迭代器**，不一次性把整个 dataset 装进内存
#   - 透传 ``maxTotalChargeUsd`` 以做单 run 预算上限
#   - 错误分类：input-invalid / billing / retryable / run-failed 各自抛不同异常
#
# 现有 IG/TikTok/YouTube 调用方仍走 ``run_actor``，行为不变。

DEFAULT_PER_RUN_BUDGET_USD: Optional[float] = (
    float(os.getenv("APIFY_PER_RUN_BUDGET_USD", "0") or "0") or None
)
DEFAULT_DATASET_PAGE_SIZE: int = int(os.getenv("APIFY_DATASET_PAGE_SIZE", "5000"))
DEFAULT_RUN_POLL_INTERVAL: float = float(os.getenv("APIFY_POLL_INTERVAL", "5.0"))
DEFAULT_RUN_WAIT_TIMEOUT: int = int(os.getenv("APIFY_RUN_WAIT_TIMEOUT", "2700"))


class ApifyError(Exception):
    """Apify 相关异常基类。"""


class ApifyInputError(ApifyError):
    """4xx 输入错误（input 字段非法），不应该重试。"""


class ApifyBudgetError(ApifyError):
    """账户预算 / billing cycle 耗尽。需要人工干预，不应该重试。"""


class ApifyRunFailed(ApifyError):
    """actor run 进入非 SUCCEEDED 终态（FAILED/ABORTED/TIMED-OUT）。"""

    def __init__(self, run_id: str, status: str, message: str = ""):
        super().__init__(f"run {run_id} ended with {status}: {message}")
        self.run_id = run_id
        self.status = status
        self.message = message


class ApifyRunTimeout(ApifyError):
    """轮询 actor run 超时（client 端 deadline；actor 本身可能仍在跑）。"""


def _classify_apify_error(status_code: int, body: Any, fallback: str = "") -> Exception:
    """把 Apify HTTP 响应映射到合适的异常类型。"""
    err = (body or {}).get("error") if isinstance(body, dict) else None
    err_msg = (err or {}).get("message") or fallback
    err_type = ((err or {}).get("type") or "").lower()
    msg_lower = (err_msg or "").lower()
    if (
        status_code == 402
        or "monthly-usage" in err_type
        or "usage-limit" in err_type
        or "billing" in msg_lower
        or "current billing cycle" in msg_lower
        or "max-total-charge" in err_type
    ):
        return ApifyBudgetError(f"budget/billing exceeded: {err_msg}")
    if status_code == 400 or "invalid-input" in err_type:
        return ApifyInputError(f"input error: {err_msg}")
    if status_code in _RETRYABLE_STATUS:
        return httpx.ConnectError(f"Retryable HTTP {status_code}: {err_msg}")
    return ApifyError(f"apify call failed ({status_code}): {err_msg}")


async def apify_start_run(
    actor_id: str,
    payload: Dict[str, Any],
    *,
    max_total_charge_usd: Optional[float] = None,
    timeout: int = 60,
) -> Dict[str, Any]:
    """异步启动一个 actor run（不等待完成）。

    返回：``{run_id, dataset_id, status, started_at}``

    若提供 ``max_total_charge_usd``（或环境默认 ``APIFY_PER_RUN_BUDGET_USD``），
    会作为 ``maxTotalChargeUsd`` query 参数透传给 Apify，actor 烧到这个金额会自停。
    """
    token = _check_token()
    client = await _get_client()
    params: Dict[str, Any] = {"token": token}
    cap = max_total_charge_usd if max_total_charge_usd is not None else DEFAULT_PER_RUN_BUDGET_USD
    if cap is not None and cap > 0:
        params["maxTotalChargeUsd"] = cap
    resp = await client.post(_async_url(actor_id), params=params, json=payload, timeout=timeout)
    body: Any = None
    try:
        body = resp.json()
    except Exception:
        body = {}
    if resp.status_code in (200, 201):
        d = (body.get("data") if isinstance(body, dict) else None) or body or {}
        return {
            "run_id": d.get("id"),
            "dataset_id": d.get("defaultDatasetId"),
            "status": d.get("status"),
            "started_at": d.get("startedAt"),
        }
    raise _classify_apify_error(resp.status_code, body, fallback=resp.text[:300])


async def apify_get_run(run_id: str, *, timeout: int = 15) -> Dict[str, Any]:
    """获取 actor run 状态（一次 GET）。"""
    token = _check_token()
    client = await _get_client()
    resp = await client.get(
        f"{BASE_URL}/actor-runs/{run_id}",
        params={"token": token},
        timeout=timeout,
    )
    if resp.status_code != 200:
        body: Any = None
        try:
            body = resp.json()
        except Exception:
            body = {}
        raise _classify_apify_error(resp.status_code, body, fallback=resp.text[:200])
    d = ((resp.json() or {}).get("data")) or {}
    stats = d.get("stats") or {}
    return {
        "run_id": d.get("id"),
        "status": d.get("status"),
        "dataset_id": d.get("defaultDatasetId"),
        "cost_usd": float(d.get("usageTotalUsd") or 0),
        "started_at": d.get("startedAt"),
        "ended_at": d.get("finishedAt"),
        "status_message": d.get("statusMessage") or "",
        "item_count": int(stats.get("itemCount") or 0),
        "stats": stats,
    }


async def apify_wait_run(
    run_id: str,
    *,
    timeout: int = DEFAULT_RUN_WAIT_TIMEOUT,
    poll_interval: float = DEFAULT_RUN_POLL_INTERVAL,
    on_progress: Optional[Callable[[Dict[str, Any]], None]] = None,
) -> Dict[str, Any]:
    """阻塞直到 actor run 进入终态。

    - SUCCEEDED → 返回 run info
    - FAILED / ABORTED / TIMED-OUT → 抛 ``ApifyRunFailed``
    - 轮询超过 ``timeout`` → 抛 ``ApifyRunTimeout``（actor 本身可能仍在跑）

    ``on_progress(run_info)`` 在每次成功获取状态后调用一次（用于 heartbeat / cost 更新）。
    """
    deadline = time.time() + timeout
    last: Dict[str, Any] = {}
    while time.time() < deadline:
        try:
            info = await apify_get_run(run_id)
        except _RETRYABLE_EXC as e:
            logger.debug("apify_wait_run get_run retryable error: %s", e)
            await asyncio.sleep(poll_interval)
            continue
        last = info
        if on_progress is not None:
            try:
                on_progress(info)
            except Exception as e:
                logger.debug("on_progress hook failed: %s", e)
        st = info.get("status")
        if st == "SUCCEEDED":
            return info
        if st in ("FAILED", "ABORTED", "TIMED-OUT"):
            raise ApifyRunFailed(run_id, st, info.get("status_message") or "")
        await asyncio.sleep(poll_interval)
    raise ApifyRunTimeout(
        f"polling timed out after {timeout}s "
        f"(run_id={run_id}, last_status={last.get('status')})"
    )


async def apify_dataset_count(dataset_id: str, *, timeout: int = 15) -> int:
    """获取 dataset 当前 itemCount。"""
    token = _check_token()
    client = await _get_client()
    resp = await client.get(
        f"{BASE_URL}/datasets/{dataset_id}",
        params={"token": token},
        timeout=timeout,
    )
    if resp.status_code != 200:
        raise ApifyError(
            f"dataset_count failed ({resp.status_code}): {resp.text[:200]}"
        )
    return int(((resp.json() or {}).get("data") or {}).get("itemCount") or 0)


async def apify_iter_dataset_items(
    dataset_id: str,
    *,
    start_offset: int = 0,
    page_size: int = DEFAULT_DATASET_PAGE_SIZE,
    timeout: int = 120,
    max_attempts_per_page: int = 5,
):
    """异步迭代器，分页从 dataset 拉 items。每次 yield 一页 ``List[Dict]``。

    用法::

        async for batch in apify_iter_dataset_items(dataset_id, start_offset=50000):
            # 处理 batch（写文件 / 入库 …）
            pass

    内存：常驻只一页（≈ ``page_size * 5KB`` ≈ 25 MB on default 5000）。
    断点续传：``start_offset`` 由 caller 提供，便于 crash 后续传。

    单页 fetch 失败重试 ``max_attempts_per_page`` 次（指数退避）；耗尽后抛异常。
    """
    token = _check_token()
    client = await _get_client()
    offset = start_offset
    while True:
        attempt = 0
        last_exc: Optional[Exception] = None
        while attempt < max_attempts_per_page:
            try:
                resp = await client.get(
                    f"{BASE_URL}/datasets/{dataset_id}/items",
                    params={
                        "token": token,
                        "format": "json",
                        "limit": page_size,
                        "offset": offset,
                    },
                    timeout=timeout,
                )
                break
            except _RETRYABLE_EXC as e:
                last_exc = e
                attempt += 1
                wait = APIFY_RETRY_BASE * (2 ** (attempt - 1)) + random.uniform(0, 1)
                logger.warning(
                    "dataset items page offset=%d retry %d/%d: %s; wait %.1fs",
                    offset, attempt, max_attempts_per_page, e, wait,
                )
                await asyncio.sleep(wait)
        else:
            assert last_exc is not None
            raise last_exc

        if resp.status_code != 200:
            if resp.status_code in _RETRYABLE_STATUS and attempt < max_attempts_per_page:
                attempt += 1
                wait = APIFY_RETRY_BASE * (2 ** attempt) + random.uniform(0, 1)
                logger.warning(
                    "dataset items page offset=%d HTTP %d retry %d: wait %.1fs",
                    offset, resp.status_code, attempt, wait,
                )
                await asyncio.sleep(wait)
                continue
            raise ApifyError(
                f"dataset items fetch failed "
                f"({resp.status_code}, offset={offset}): {resp.text[:200]}"
            )

        page = resp.json() or []
        if not isinstance(page, list):
            raise ApifyError(
                f"dataset items unexpected format at offset={offset}: "
                f"{type(page).__name__}"
            )
        if not page:
            return
        yield page
        offset += len(page)
        if len(page) < page_size:
            return  # last page


async def apify_abort_run(run_id: str, *, gracefully: bool = False) -> bool:
    """abort 一个 running run。返回是否成功（HTTP 2xx 视为成功）。"""
    token = _check_token()
    client = await _get_client()
    params: Dict[str, Any] = {"token": token}
    if gracefully:
        params["gracefully"] = "1"
    try:
        resp = await client.post(
            f"{BASE_URL}/actor-runs/{run_id}/abort",
            params=params,
            timeout=15,
        )
        return resp.status_code in (200, 201, 202)
    except Exception as e:
        logger.warning("abort_run %s failed: %s", run_id, e)
        return False


# 为方便子包统一从一个位置 import
from _utils import utcnow_iso  # noqa: E402,F401  re-export

__all__ = [
    "run_actor",
    "set_metrics_hook",
    "aclose",
    "utcnow_iso",
    # 低层 helper（X follower 大体量任务专用）
    "apify_start_run",
    "apify_get_run",
    "apify_wait_run",
    "apify_dataset_count",
    "apify_iter_dataset_items",
    "apify_abort_run",
    # 异常
    "ApifyError",
    "ApifyInputError",
    "ApifyBudgetError",
    "ApifyRunFailed",
    "ApifyRunTimeout",
    # 常量
    "DEFAULT_PER_RUN_BUDGET_USD",
    "DEFAULT_DATASET_PAGE_SIZE",
    "DEFAULT_RUN_POLL_INTERVAL",
    "DEFAULT_RUN_WAIT_TIMEOUT",
]
