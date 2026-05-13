"""X follower 大体量批量抓取引擎（流式落盘 + 断点续传）。

设计要点：
    1. **状态层完全脱钩 MongoDB**：所有 task / run / 死信都写
       ``follower_state``（SQLite，落 ``/data/wx_share/x_followers/_meta/state.db``）。
    2. **数据层流式落盘到 NDJSON gzip**：每个 username 一个文件
       ``/data/wx_share/x_followers/<username>.ndjson.gz``，
       中途文件名为 ``<username>.ndjson.gz.partial``，完成后原子改名。
    3. **断点续传**：worker crash / 服务重启后，扫 task 表里 heartbeat 过期的活跃
       task，重新 claim。若 task 已经持有 ``run_id`` 且 actor run 已 ``SUCCEEDED``，
       则直接从 ``items_offset`` 续传 dataset，**不重发 actor**（省 $15/run）。
    4. **per-run 预算护栏**：透传 ``maxTotalChargeUsd`` 到 actor run，actor 烧到
       这个金额会被 Apify 自动停（防代码 bug 烧无底洞）。
    5. **错误分类**：
        - ``ApifyInputError``  → 永久死信（``dead``）
        - ``ApifyBudgetError`` → 永久死信（账户预算耗尽，整个 job 也应人工干预）
        - ``ApifyRunFailed(FAILED/ABORTED)``    → 死信
        - ``ApifyRunFailed(TIMED-OUT)`` / 其他 → 标 failed，下轮可重试
"""

from __future__ import annotations

import asyncio
import gzip
import json
import logging
import os
import socket
import time
import uuid
from contextlib import suppress
from typing import Any, Dict, List, Optional

from apify_runner import (
    DEFAULT_DATASET_PAGE_SIZE,
    DEFAULT_RUN_POLL_INTERVAL,
    DEFAULT_RUN_WAIT_TIMEOUT,
    ApifyBudgetError,
    ApifyError,
    ApifyInputError,
    ApifyRunFailed,
    ApifyRunTimeout,
    apify_dataset_count,
    apify_get_run,
    apify_iter_dataset_items,
    apify_start_run,
    apify_wait_run,
)

from x import follower_state as fs


logger = logging.getLogger("social_enrich.x.follower_jobs")

ACTOR_ID = "kaitoeasyapi~premium-x-follower-scraper-following-data"
HEARTBEAT_INTERVAL_SEC = float(os.getenv("X_FOLLOWERS_HEARTBEAT_SEC", "30"))
HEARTBEAT_STALE_SEC = float(os.getenv("X_FOLLOWERS_STALE_SEC", "180"))
WORKER_IDLE_SLEEP_SEC = float(os.getenv("X_FOLLOWERS_IDLE_SLEEP_SEC", "3"))


def _gen_worker_id() -> str:
    host = socket.gethostname().split(".")[0][:24]
    return f"{host}-{os.getpid()}-{uuid.uuid4().hex[:6]}"


# ───────────────── 单 task 执行 ─────────────────

HEARTBEAT_FAIL_ESCALATE_AFTER = int(os.getenv("X_FOLLOWERS_HB_FAIL_ESCALATE", "5"))


async def _heartbeat_loop(task_id: int, stop_event: asyncio.Event,
                          interval: float = HEARTBEAT_INTERVAL_SEC) -> None:
    """周期性敲 heartbeat，让其他 worker 知道这个 task 还活着。

    连续 ``HEARTBEAT_FAIL_ESCALATE_AFTER`` 次失败后升级为 ERROR
    （帮助运维定位 SQLite 锁或磁盘问题）。
    """
    consecutive_fail = 0
    while not stop_event.is_set():
        try:
            fs.heartbeat(task_id)
            consecutive_fail = 0
        except Exception as e:
            consecutive_fail += 1
            if consecutive_fail >= HEARTBEAT_FAIL_ESCALATE_AFTER:
                logger.error(
                    "heartbeat task=%s FAILED %d times in a row: %s",
                    task_id, consecutive_fail, e,
                )
            else:
                logger.debug("heartbeat failed task=%s: %s", task_id, e)
        with suppress(asyncio.TimeoutError):
            await asyncio.wait_for(stop_event.wait(), timeout=interval)


async def _stream_dataset_to_gzip(
    *, task_id: int, dataset_id: str, start_offset: int,
    out_partial_path: str, page_size: int, cost_usd_for_log: float,
) -> int:
    """从 dataset 分页拉 items，append 写到 ``out_partial_path``（gzip）。

    返回写入完成时的累计 offset（≈ 整个 dataset 的 itemCount）。

    每页 fetch 完写完盘后，都更新一次 task heartbeat & items_offset，
    使重启续传精准（最多丢一页 = 5000 条，重启后再次发 actor 也能跳过）。
    """
    offset = start_offset
    # apify_iter_dataset_items 是 async generator，每次 yield 一页 list[dict]
    # 内部已在 yield 一页后自增 offset 并发起下一页 GET，
    # 检测到末页（len(page) < page_size）会自动结束。
    async for batch in apify_iter_dataset_items(
        dataset_id, start_offset=offset, page_size=page_size,
    ):
        # 写入：append 模式 + gzip（多 stream concat 是合法的 gzip 文件）
        await asyncio.to_thread(_append_gzip_lines, out_partial_path, batch)
        offset += len(batch)
        try:
            fs.heartbeat(task_id, items_offset=offset, cost_usd=cost_usd_for_log)
        except Exception as e:
            logger.debug("post-page heartbeat failed task=%s: %s", task_id, e)
    return offset


def _append_gzip_lines(path: str, items: List[Dict[str, Any]]) -> None:
    """把一批 dict append 写到 gzip ndjson 文件，**写入后强制 fsync** 防 kill -9 损坏。

    - 每次打开 gzip 都创建一个新 stream member，多个 member 拼起来 zcat 仍合法。
    - close gzip 后立刻 ``os.fsync`` 把 page cache flush 到磁盘，
      若进程在 fsync 完之后被 kill，文件结尾的 gzip member 总是完整的。
    - 调用方应通过 ``asyncio.to_thread`` 包装以避免 block event loop。
    """
    if not items:
        return
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    # 用底层 fileobj 包 gzip，方便 close 后 fsync 同一 fd
    raw = open(path, "ab")
    try:
        with gzip.GzipFile(fileobj=raw, mode="ab") as gz:
            for item in items:
                line = json.dumps(item, ensure_ascii=False) + "\n"
                gz.write(line.encode("utf-8"))
        # gzip 写完 footer，但还在 page cache，强制刷盘
        raw.flush()
        os.fsync(raw.fileno())
    finally:
        raw.close()


def _reset_partial(path: str) -> None:
    """清空 partial 文件（重发 actor 时调用）。"""
    if os.path.exists(path):
        try:
            os.remove(path)
        except OSError as e:
            logger.warning("remove partial %s failed: %s", path, e)


async def _execute_task(
    task: Dict[str, Any], *, worker_id: str, data_root: str,
    budget_usd: Optional[float], page_size: int,
    wait_timeout: int, poll_interval: float,
) -> None:
    """执行单个 task：启动 / 续传 actor run，流式拉 dataset 写文件，更新状态。"""
    task_id = int(task["task_id"])
    job_id = str(task["job_id"])
    username = str(task["username"])
    max_count = int(task["max_count"])
    # subdir 已在 create_job 时 sanitize 过；此处直接拼
    subdir = (task.get("subdir") or "").strip().strip("/")
    if subdir:
        out_dir_abs = os.path.join(data_root, subdir)
    else:
        out_dir_abs = data_root
    os.makedirs(out_dir_abs, exist_ok=True)
    out_path = os.path.join(out_dir_abs, f"{username}.ndjson.gz")
    partial_path = out_path + ".partial"

    run_id: Optional[str] = task.get("run_id") or None
    dataset_id: Optional[str] = task.get("dataset_id") or None
    items_offset: int = int(task.get("items_offset") or 0)
    cost_usd: float = float(task.get("cost_usd") or 0.0)

    # ─── 续传决策：之前已发过 run？ ───
    # 这里**绝对不能**在 get_run 失败时直接走"重发新 run"路径——重发会再烧一次
    # actor 钱（10w followers ≈ $15）。失败时统一抛出，由 worker_loop 标 failed
    # → 退避后重试，下一轮大概率能 query 成功并复用已 SUCCEEDED 的 run。
    # 真正的"run 不存在"会以 ApifyError(HTTP 404) 抛出，最终通过 max_attempts
    # 转 dead；不会无限烧钱。
    can_resume_dataset = False
    if run_id and dataset_id:
        info = await apify_get_run(run_id)
        if info["status"] == "SUCCEEDED":
            can_resume_dataset = True
            cost_usd = info.get("cost_usd") or cost_usd
            logger.info(
                "task=%s user=%s resume: reuse SUCCEEDED run %s offset=%d",
                task_id, username, run_id, items_offset,
            )
        else:
            logger.info(
                "task=%s user=%s previous run %s status=%s; will start new run",
                task_id, username, run_id, info["status"],
            )

    # ─── 没有可续 run → 重发 ───
    if not can_resume_dataset:
        # 重置 partial（避免和新 run 数据混合）
        _reset_partial(partial_path)
        items_offset = 0
        # actor 要求 maxFollowers ∈ [200, 100000]、maxFollowings ∈ [200, …]
        # 对 max_count 做 floor / cap 防御（< 200 也按 200 跑，多拿不浪费太多钱）
        actor_max = max(200, min(int(max_count or 200), 100000))
        payload = {
            "user_names": [username],
            "user_ids": [],
            "getFollowers": True,
            "getFollowing": False,
            "maxFollowers": actor_max,
            "maxFollowings": 200,
        }
        run = await apify_start_run(
            ACTOR_ID, payload, max_total_charge_usd=budget_usd,
        )
        run_id = run["run_id"]
        dataset_id = run["dataset_id"]
        if not run_id:
            raise ApifyError(f"apify_start_run returned no run_id (resp={run})")
        fs.attach_run(task_id, run_id=run_id, dataset_id=dataset_id)
        fs.record_run_start(
            run_id=run_id, task_id=task_id, job_id=job_id,
            username=username, dataset_id=dataset_id,
        )

    # ─── 起 heartbeat 后台任务 ───
    stop_event = asyncio.Event()
    hb_task = asyncio.create_task(
        _heartbeat_loop(task_id, stop_event), name=f"hb-{task_id}",
    )

    try:
        # 1. 等 actor 跑完（如果是 resume 路径，run 已 SUCCEEDED，wait 立刻返回）
        if not can_resume_dataset:
            def _on_progress(info: Dict[str, Any]) -> None:
                try:
                    fs.heartbeat(task_id, cost_usd=info.get("cost_usd") or 0.0)
                except Exception:
                    pass

            run_info = await apify_wait_run(
                run_id, timeout=wait_timeout, poll_interval=poll_interval,
                on_progress=_on_progress,
            )
            cost_usd = float(run_info.get("cost_usd") or 0.0)

        # 2. dataset itemCount（actor SUCCEEDED 后稳定）
        try:
            items_total = await apify_dataset_count(dataset_id)  # type: ignore[arg-type]
        except ApifyError as e:
            logger.warning("dataset_count failed run=%s: %s", run_id, e)
            items_total = 0

        fs.heartbeat(
            task_id,
            status="fetching",
            items_total=items_total,
            cost_usd=cost_usd,
        )

        # 3. 流式拉并写入
        if items_total > 0 and items_offset >= items_total:
            logger.info(
                "task=%s user=%s already at offset %d/%d, skipping fetch",
                task_id, username, items_offset, items_total,
            )
            final_offset = items_offset
        else:
            final_offset = await _stream_dataset_to_gzip(
                task_id=task_id,
                dataset_id=dataset_id,  # type: ignore[arg-type]
                start_offset=items_offset,
                out_partial_path=partial_path,
                page_size=page_size,
                cost_usd_for_log=cost_usd,
            )

        # 4. partial → 正式文件（原子 rename）
        if os.path.exists(partial_path):
            if os.path.exists(out_path):
                # 既存的旧文件（之前残留），覆盖前先备份成 .bak
                bak_path = out_path + ".bak"
                with suppress(OSError):
                    if os.path.exists(bak_path):
                        os.remove(bak_path)
                    os.rename(out_path, bak_path)
            os.rename(partial_path, out_path)

        fs.record_run_end(
            run_id=run_id, status="SUCCEEDED",
            items_count=final_offset, cost_usd=cost_usd,
        )
        fs.mark_task_done(
            task_id, items_collected=final_offset,
            cost_usd=cost_usd, out_path=out_path,
        )
        logger.info(
            "task=%s user=%s DONE items=%d cost=$%.4f file=%s",
            task_id, username, final_offset, cost_usd, out_path,
        )

    finally:
        stop_event.set()
        with suppress(Exception):
            await hb_task


# ───────────────── milestones（产物导出） ─────────────────

async def _maybe_trigger_milestone(job_id: str, data_root: str) -> None:
    """Task 完成后调一次：累计 items 跨过任意 ``meta_json.milestone_items``
    里的阈值 → 起一个**后台进程**把当前所有 ndjson.gz 解压拼成
    ``mentor_<M>M_<job_id>.jsonl``。

    设计：
    - ``mark_milestone_triggered`` 是原子写，多 worker 同时 hit 只会有一个胜出
    - 实际 merge 用 ``asyncio.create_subprocess_exec`` 起 bash 后台执行，
      不阻塞 worker（500w 行 ≈ 3-5 GB，磁盘 IO 受限，约 2-5 分钟）
    """
    targets, triggered = fs.get_milestones(job_id)
    if not targets:
        return
    progress = fs.job_progress(job_id)
    items_now = int(progress.get("items_collected") or 0)
    for m in targets:
        if items_now < m or m in triggered:
            continue
        # 原子标记：只有第一个胜出的 worker 真起 merge 进程
        if not fs.mark_milestone_triggered(job_id, m):
            continue
        out_jsonl = os.path.join(
            data_root, f"mentor_{m // 1_000_000}M_{job_id}.jsonl",
        )
        logger.warning(
            "[MILESTONE] job=%s items_collected=%d crossed %d → exporting %s",
            job_id, items_now, m, out_jsonl,
        )
        # 后台执行，不 await（让 worker 立刻回去领下一个 task）
        asyncio.create_task(
            _export_milestone_jsonl(job_id, m, data_root, out_jsonl)
        )


async def _export_milestone_jsonl(
    job_id: str, milestone: int, data_root: str, out_jsonl: str,
) -> None:
    """后台：把 ``data_root`` 下所有 ``*.ndjson.gz`` 合并为单个 jsonl。

    用 bash 而不是 Python：``find | xargs zcat`` 比 Python ``gzip.open`` 快 5-10x，
    且磁盘 IO bounded（NFS）不会撑爆 Python 进程内存。

    幂等性：先写 ``.tmp``，完成后原子 rename 到 ``out_jsonl``。
    """
    tmp_path = out_jsonl + ".tmp"
    # NOTE: data_root 由 server 端 sanitize 后传入，且只在内部使用，shell-quote 仍兜底
    cmd = (
        f"set -e; "
        f"find {data_root!r} -type f -name '*.ndjson.gz' "
        f"-not -path '*/_meta/*' -print0 "
        f"| xargs -0 -r zcat > {tmp_path!r} "
        f"&& mv {tmp_path!r} {out_jsonl!r}"
    )
    t0 = time.time()
    try:
        proc = await asyncio.create_subprocess_exec(
            "bash", "-c", cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        _stdout, stderr = await proc.communicate()
        elapsed = time.time() - t0
        if proc.returncode != 0:
            logger.error(
                "[MILESTONE] job=%s milestone=%d export FAILED rc=%s stderr=%s",
                job_id, milestone, proc.returncode,
                (stderr or b"").decode("utf-8", "ignore")[:500],
            )
        else:
            try:
                size_mb = os.path.getsize(out_jsonl) / 1024 / 1024
            except OSError:
                size_mb = -1
            logger.warning(
                "[MILESTONE] job=%s milestone=%d export DONE elapsed=%.1fs "
                "size=%.1fMB file=%s",
                job_id, milestone, elapsed, size_mb, out_jsonl,
            )
    except Exception as e:
        logger.error(
            "[MILESTONE] job=%s milestone=%d export EXCEPTION: %s",
            job_id, milestone, e, exc_info=True,
        )


# ───────────────── 单 worker 主循环 ─────────────────

def _is_dataset_gone_error(exc: Exception) -> bool:
    """判断 ApifyError 是否说"dataset 不存在"（HTTP 404 / not-found）。

    Apify dataset 默认保留 7 天，5 天作业理论不会触发，但保险加这层。
    """
    msg = str(exc).lower()
    return ("404" in msg) or ("not found" in msg) or ("does not exist" in msg)


async def _worker_loop(
    *, job_id: str, worker_id: str, data_root: str,
    budget_usd: Optional[float], page_size: int,
    wait_timeout: int, poll_interval: float,
    stale_secs: float,
) -> None:
    """单 worker 主循环：领任务 → 干 → 重复，直到 job 没有可领任务或被 cancel。"""
    logger.info("worker %s started for job=%s", worker_id, job_id)
    while True:
        # 0. 先检查 job 是否被 cancel（不依赖进程内 task.cancel()，DB 是真相）
        try:
            if fs.is_job_cancelled(job_id):
                logger.info("worker %s exiting: job %s is cancelled", worker_id, job_id)
                return
        except Exception as e:
            logger.error("is_job_cancelled check failed: %s", e)

        # 0b. budget cap check：累计 cost ≥ 上限 → 不再 claim 新 task。
        # 第一个跨过 cap 的 worker 把 job 标 cancelled (reason=budget_cap)，
        # 其他 worker 下一轮会通过 is_job_cancelled 退出。
        try:
            capped, cost_so_far, cap = fs.check_budget_cap(job_id)
            if capped:
                logger.warning(
                    "worker %s exiting: budget cap reached for job=%s "
                    "($%.4f >= $%.2f)",
                    worker_id, job_id, cost_so_far, cap,
                )
                with suppress(Exception):
                    fs.update_job_status(
                        job_id, "cancelled",
                        error_msg=f"budget_cap_reached:${cost_so_far:.4f}/${cap:.2f}",
                    )
                return
        except Exception as e:
            logger.error("budget_cap check failed: %s", e)

        # 1. claim 任务（含 pending / 孤儿 / 退避到期的 failed）
        try:
            task = fs.claim_pending_task(
                job_id, worker_id, heartbeat_stale_secs=stale_secs,
            )
        except Exception as e:
            logger.error("claim_pending_task failed: %s", e)
            await asyncio.sleep(WORKER_IDLE_SLEEP_SEC)
            continue

        if task is None:
            # 没有可领任务 → 真的没了？还是 failed-waiting 中？
            if not fs.has_pending_or_active(job_id, heartbeat_stale_secs=stale_secs):
                logger.info("worker %s exiting: no more pending/active tasks", worker_id)
                return
            await asyncio.sleep(WORKER_IDLE_SLEEP_SEC)
            continue

        task_id = int(task["task_id"])
        username = task["username"]
        attempt = task["attempt"]
        logger.info(
            "worker %s claimed task=%s user=%s attempt=%s",
            worker_id, task_id, username, attempt,
        )
        try:
            await _execute_task(
                task, worker_id=worker_id, data_root=data_root,
                budget_usd=budget_usd, page_size=page_size,
                wait_timeout=wait_timeout, poll_interval=poll_interval,
            )
            # task SUCCEEDED → 看是否跨过某个 items 里程碑
            with suppress(Exception):
                await _maybe_trigger_milestone(job_id, data_root)
        except ApifyInputError as e:
            logger.error("task=%s user=%s INPUT-INVALID: %s", task_id, username, e)
            fs.mark_task_failed(task_id, error=str(e), dead=True)
            with suppress(Exception):
                fs.record_run_end(
                    run_id=str(task.get("run_id") or ""), status="INPUT_INVALID",
                    items_count=0, cost_usd=0, error=str(e),
                )
        except ApifyBudgetError as e:
            logger.error(
                "task=%s user=%s BUDGET-EXCEEDED (account-level): %s",
                task_id, username, e,
            )
            fs.mark_task_failed(task_id, error=str(e), dead=True)
            with suppress(Exception):
                fs.record_run_end(
                    run_id=str(task.get("run_id") or ""), status="BUDGET",
                    items_count=0, cost_usd=0, error=str(e),
                )
        except ApifyRunFailed as e:
            permanent = e.status in ("FAILED", "ABORTED")
            logger.warning(
                "task=%s user=%s RUN-FAILED status=%s: %s",
                task_id, username, e.status, e.message,
            )
            fs.mark_task_failed(task_id, error=str(e), dead=permanent)
            with suppress(Exception):
                fs.record_run_end(
                    run_id=e.run_id, status=e.status,
                    items_count=0, cost_usd=0, error=e.message,
                )
        except ApifyRunTimeout as e:
            logger.warning(
                "task=%s user=%s RUN-TIMEOUT (poll deadline): %s",
                task_id, username, e,
            )
            # 不 dead，下轮重试（actor 可能仍在跑，下次续传会复用 dataset）
            fs.mark_task_failed(task_id, error=str(e), dead=False)
        except ApifyError as e:
            # dataset 404 / not-found 是不可恢复的（数据已被 Apify 清掉）→ dead
            if _is_dataset_gone_error(e):
                logger.error(
                    "task=%s user=%s DATASET-GONE (likely 7-day TTL expired): %s",
                    task_id, username, e,
                )
                fs.mark_task_failed(
                    task_id, error=f"DATASET_GONE: {e}", dead=True,
                )
            else:
                logger.warning(
                    "task=%s user=%s APIFY-ERROR (transient): %s",
                    task_id, username, e,
                )
                fs.mark_task_failed(task_id, error=str(e), dead=False)
        except Exception as e:
            logger.exception("task=%s user=%s UNEXPECTED", task_id, username)
            fs.mark_task_failed(
                task_id, error=f"{type(e).__name__}: {e}", dead=False,
            )


# ───────────────── 公共入口 ─────────────────

async def run_job(
    job_id: str,
    *,
    concurrency: int,
    data_root: str,
    budget_usd: Optional[float],
    page_size: int = DEFAULT_DATASET_PAGE_SIZE,
    wait_timeout: int = DEFAULT_RUN_WAIT_TIMEOUT,
    poll_interval: float = DEFAULT_RUN_POLL_INTERVAL,
    stale_secs: float = HEARTBEAT_STALE_SEC,
) -> Dict[str, Any]:
    """阻塞跑完一个 job：起 ``concurrency`` 个 worker 协程，直到没有可执行 task。

    返回最终 job 进度统计（不包含 follower 数据本身）。
    """
    fs.update_job_status(job_id, "running")
    workers = [
        asyncio.create_task(
            _worker_loop(
                job_id=job_id,
                worker_id=_gen_worker_id(),
                data_root=data_root,
                budget_usd=budget_usd,
                page_size=page_size,
                wait_timeout=wait_timeout,
                poll_interval=poll_interval,
                stale_secs=stale_secs,
            ),
            name=f"x-follower-worker-{i}",
        )
        for i in range(concurrency)
    ]
    started = time.time()
    try:
        await asyncio.gather(*workers)
    except Exception:
        for w in workers:
            w.cancel()
        raise
    elapsed = time.time() - started
    progress = fs.job_progress(job_id)
    # 判断是否全部终态
    nonterm = sum(
        n for s, n in progress["by_status"].items()
        if s not in fs.TERMINAL_STATUSES
    )
    if nonterm == 0:
        fs.update_job_status(job_id, "done")
    progress["elapsed_sec"] = round(elapsed, 1)
    return progress


__all__ = [
    "ACTOR_ID",
    "run_job",
]
