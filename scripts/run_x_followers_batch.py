#!/usr/bin/env python3
"""X 粉丝大体量批量抓取入口脚本。

读取一份 CSV / TXT（含 ``username`` 列或一行一个用户名），调用 social_enrich
服务的 ``/api/x/followers/batch`` 提交批量抓取任务，然后通过 SSE 流实时跟进
进度，结束后打印对账报告。

依赖（仅标准库 + httpx）::

    httpx >= 0.24

典型用法::

    # 从 CSV 抓取（dry run，10 个 user × 5w，并发 2）
    python scripts/run_x_followers_batch.py \
        /home/wx/data/seeds_50M_v4_minN3.csv \
        --max-count 50000 --concurrency 2 --limit 10 --dry-run

    # 真跑：1483 user × 10w，5 并发，每 run 预算 $18
    python scripts/run_x_followers_batch.py \
        /home/wx/data/seeds_50M_v4_minN3.csv \
        --max-count 100000 --concurrency 5 --budget-usd 18

    # 切第 11-50 行（slice）
    python scripts/run_x_followers_batch.py \
        seeds.csv --slice 10:50

    # 续跑已有 job（不重新提交）
    python scripts/run_x_followers_batch.py --resume <job_id>

退出码：0 全部 done；2 有 failed/dead；3 用户取消；其他=异常。
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import signal
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import httpx


DEFAULT_BASE = os.getenv("SOCIAL_ENRICH_BASE", "http://localhost:22222")
DEFAULT_API_KEY = os.getenv("SOCIAL_ENRICH_API_KEY", "")


# ───────────────── log helpers ─────────────────

def _log(msg: str) -> None:
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


# ───────────────── input parsing ─────────────────

def _read_targets(
    path: str, *,
    column: str = "username",
    subdir_cols: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """读取目标列表，返回 ``[{username, subdir?}, ...]``。

    支持：
      - .csv：取 ``column`` 列；若 ``subdir_cols`` 指定（如 ``["cell_domain","cell_region"]``），
        每行还会带 ``subdir`` 字段（多段拼接，路径片段由服务端再 sanitize）。
      - .txt / 其他：每行一个 username，没 subdir。

    例如对 ``seeds_50M_v4_minN3_top1_per_cell.csv``：
        username=sktelecom, cell_domain="AI/ML", cell_region="EastAsia"
        → {"username": "sktelecom", "subdir": ["AI/ML","EastAsia"]}
        最终落盘到 ``<root>/AI_ML/EastAsia/sktelecom.ndjson.gz``
    """
    p = Path(path).expanduser()
    if not p.exists():
        raise FileNotFoundError(p)
    out: List[Dict[str, Any]] = []
    if p.suffix.lower() == ".csv":
        with p.open(newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            fields = reader.fieldnames or []
            if column not in fields:
                raise ValueError(
                    f"CSV {p} has no '{column}' column. available: {fields}"
                )
            valid_subdir_cols: List[str] = []
            if subdir_cols:
                for c in subdir_cols:
                    if c in fields:
                        valid_subdir_cols.append(c)
                    else:
                        # warning 不致命：如果某列缺，subdir 会少这一段
                        sys.stderr.write(
                            f"[warn] subdir col '{c}' not in CSV, ignored\n"
                        )
            for row in reader:
                u = (row.get(column) or "").strip()
                if not u:
                    continue
                t: Dict[str, Any] = {"username": u}
                if valid_subdir_cols:
                    parts = [(row.get(c) or "").strip() for c in valid_subdir_cols]
                    parts = [p_ for p_ in parts if p_]
                    if parts:
                        t["subdir"] = parts
                out.append(t)
    else:
        with p.open(encoding="utf-8") as f:
            for line in f:
                s = line.strip()
                if s and not s.startswith("#"):
                    out.append({"username": s})
    return out


def _apply_slice(targets: List[Dict[str, Any]], spec: str) -> List[Dict[str, Any]]:
    """``spec`` like ``"10:50"`` / ``":100"`` / ``"500:"``。"""
    if not spec:
        return targets
    parts = spec.split(":")
    if len(parts) != 2:
        raise ValueError(f"invalid --slice {spec!r}, expected start:stop")
    start = int(parts[0]) if parts[0] else 0
    stop = int(parts[1]) if parts[1] else len(targets)
    return targets[start:stop]


# ───────────────── HTTP helpers ─────────────────

def _client(base: str, api_key: str, timeout: float = 30.0) -> httpx.Client:
    headers = {}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    return httpx.Client(base_url=base.rstrip("/"), headers=headers, timeout=timeout)


def _check_health(client: httpx.Client) -> Dict[str, Any]:
    r = client.get("/health", timeout=10)
    r.raise_for_status()
    return r.json()


def _submit_batch(
    client: httpx.Client,
    *,
    targets: List[str],
    max_count: int,
    concurrency: int,
    budget_usd: Optional[float],
    budget_cap_usd: Optional[float],
    milestone_items: Optional[List[int]],
    out_dir: Optional[str],
    meta: Optional[Dict[str, Any]],
) -> Dict[str, Any]:
    body: Dict[str, Any] = {
        "targets": targets,
        "max_count": max_count,
        "concurrency": concurrency,
    }
    if budget_usd is not None:
        body["budget_usd"] = budget_usd
    if budget_cap_usd is not None:
        body["budget_cap_usd"] = budget_cap_usd
    if milestone_items:
        body["milestone_items"] = milestone_items
    if out_dir:
        body["out_dir"] = out_dir
    if meta:
        body["meta"] = meta
    r = client.post("/api/x/followers/batch", json=body, timeout=60)
    r.raise_for_status()
    return r.json()


def _get_job(client: httpx.Client, job_id: str) -> Dict[str, Any]:
    r = client.get(f"/api/x/followers/batch/{job_id}", timeout=15)
    if r.status_code == 404:
        return {"error": "not_found"}
    r.raise_for_status()
    return r.json()


def _resume_job(client: httpx.Client, job_id: str) -> Dict[str, Any]:
    r = client.post(f"/api/x/followers/batch/{job_id}/resume", timeout=30)
    if r.status_code == 409:
        return {"already_running": True}
    r.raise_for_status()
    return r.json()


def _cancel_job(client: httpx.Client, job_id: str) -> Dict[str, Any]:
    r = client.post(f"/api/x/followers/batch/{job_id}/cancel", timeout=15)
    r.raise_for_status()
    return r.json()


def _summary(client: httpx.Client, job_id: str) -> Dict[str, Any]:
    r = client.get(f"/api/x/followers/batch/{job_id}/summary", timeout=20)
    r.raise_for_status()
    return r.json()


def _list_failed(client: httpx.Client, job_id: str) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    for st in ("failed", "dead"):
        r = client.get(
            f"/api/x/followers/batch/{job_id}/tasks",
            params={"status": st}, timeout=30,
        )
        if r.status_code == 200:
            out.extend(r.json().get("tasks", []))
    return out


# ───────────────── progress monitor (poll-based, robust) ─────────────────
#
# 我们不用 SSE，因为 httpx.Client 流式连接长时间打开偶发会被 stale；
# 改成每 5s 轮询 /api/x/followers/batch/{id}，更稳。

def _format_progress(p: Dict[str, Any], job: Dict[str, Any]) -> str:
    by = p.get("by_status", {}) or {}
    done = by.get("done", 0)
    failed = by.get("failed", 0)
    dead = by.get("dead", 0)
    pending = by.get("pending", 0)
    active = sum(by.get(s, 0) for s in ("claimed", "running", "fetching"))
    total = p.get("total", job.get("targets_total", 0))
    items = p.get("items_collected", 0)
    cost = p.get("cost_usd", 0)
    pct = (done * 100 / total) if total else 0
    return (
        f"done={done}/{total} ({pct:.1f}%)  "
        f"active={active} pending={pending} failed={failed} dead={dead}  "
        f"items={items:,}  cost=${cost:.2f}"
    )


def _monitor(
    client: httpx.Client, job_id: str,
    *, poll_interval: float = 5.0,
    on_terminate: Optional[Tuple[List[str], "os.signal_handler"]] = None,  # type: ignore[name-defined]
) -> Dict[str, Any]:
    """轮询直到 job 终态（done/cancelled，或所有 task 都进终态）。"""
    last_line: Optional[str] = None
    last_print: float = 0.0
    while True:
        try:
            data = _get_job(client, job_id)
        except httpx.HTTPError as e:
            _log(f"WARN poll err: {e}")
            time.sleep(poll_interval)
            continue
        if data.get("error"):
            raise RuntimeError(f"job lookup failed: {data['error']}")
        job = data["job"]
        prog = data["progress"]
        runner = data.get("runner", "absent")
        line = _format_progress(prog, job) + f"  runner={runner}  job_status={job.get('status')}"
        now = time.time()
        if line != last_line or now - last_print > 30:
            _log(line)
            last_line = line
            last_print = now
        by = prog.get("by_status", {}) or {}
        term = sum(by.get(s, 0) for s in ("done", "failed", "dead", "cancelled"))
        if (
            runner in ("done", "absent")
            and term >= prog.get("total", 0)
            and prog.get("total", 0) > 0
        ):
            return data
        time.sleep(poll_interval)


# ───────────────── main ─────────────────

def main() -> None:
    p = argparse.ArgumentParser(
        description="X 粉丝大体量批量抓取入口",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("source", nargs="?", default=None,
                   help="CSV/TXT 路径；提供则提交新 batch（与 --resume 二选一）")
    p.add_argument("--column", default="username",
                   help="CSV 中 username 列名（默认 username）")
    p.add_argument("--subdir-cols", default="cell_domain,cell_region",
                   help="CSV 列名，多列用逗号分隔；按这些列在数据 root 下分子目录。"
                        "服务端会 sanitize 路径片段。空字符串则不分子目录（538 文件平铺）。"
                        "默认 'cell_domain,cell_region' 适配 top1_per_cell.csv。")
    p.add_argument("--limit", type=int, default=0,
                   help="最多提交多少 target（0=全部）")
    p.add_argument("--slice", dest="slice_spec", default="",
                   help="切片 start:stop，例如 0:50 / 100:200")
    p.add_argument("-n", "--max-count", type=int, default=100000,
                   help="单 target 最多抓多少 followers（默认 100000）")
    p.add_argument("-c", "--concurrency", type=int, default=5,
                   help="服务端 worker 并发数（默认 5）")
    p.add_argument("--budget-usd", type=float, default=None,
                   help="单次 actor run 预算上限，单位 USD（per-actor-run，约 $20）")
    p.add_argument("--budget-cap-usd", type=float, default=None,
                   help="job 累计预算硬上限，到顶后所有 worker 退出不再 claim 新 task。"
                        "可用 --resume 充值后续跑。（建议 1000 表示 $1000）")
    p.add_argument("--milestone-items", default="",
                   help="逗号分隔的 items 阈值列表，例：5000000 → 累计抓到 500w 行时"
                        "后台合并所有 ndjson.gz 为一个 mentor_5M_<job>.jsonl。"
                        "支持 5_000_000 / 5e6 / 5000000 等格式。")
    p.add_argument("--out-dir", default=None,
                   help="数据落地目录（默认从 server .env 的 X_FOLLOWERS_DATA_ROOT 取）")
    p.add_argument("--meta", default="",
                   help="任意 JSON 字符串，写入 job 备注")
    p.add_argument("--base", default=DEFAULT_BASE,
                   help=f"social_enrich 服务地址（默认 {DEFAULT_BASE}）")
    p.add_argument("--api-key", default=DEFAULT_API_KEY,
                   help="Bearer token（或 SOCIAL_ENRICH_API_KEY）")
    p.add_argument("--poll-interval", type=float, default=5.0,
                   help="轮询间隔秒（默认 5）")
    p.add_argument("--resume", default=None,
                   help="续跑已存在的 job_id（不再提交新 batch）")
    p.add_argument("--cancel", default=None,
                   help="只发 cancel 指令，不监控")
    p.add_argument("--dry-run", action="store_true",
                   help="只打印将要提交的 target 数和首尾，不真正提交")
    args = p.parse_args()

    client = _client(args.base, args.api_key)
    try:
        h = _check_health(client)
    except Exception as e:
        _log(f"ERROR /health 不通：{e}")
        sys.exit(10)
    _log(f"service ok：{h.get('service')}  worker={h.get('worker_id')}  mongo={h.get('mongodb')}")

    # ─── cancel ───
    if args.cancel:
        _log(f"cancel job {args.cancel} ...")
        try:
            r = _cancel_job(client, args.cancel)
            _log(f"cancelled: {r}")
        except httpx.HTTPError as e:
            _log(f"cancel failed: {e}")
            sys.exit(11)
        return

    # ─── resume ───
    if args.resume:
        job_id = args.resume
        _log(f"resume job {job_id} ...")
        try:
            r = _resume_job(client, job_id)
            _log(f"resume response: {r}")
        except httpx.HTTPError as e:
            _log(f"resume failed: {e}")
            sys.exit(12)
    elif args.source:
        subdir_cols = [
            c.strip() for c in (args.subdir_cols or "").split(",") if c.strip()
        ] or None
        targets = _read_targets(
            args.source, column=args.column, subdir_cols=subdir_cols,
        )
        _log(
            f"loaded {len(targets)} targets from {args.source}"
            + (f"  subdir_cols={subdir_cols}" if subdir_cols else "")
        )
        if args.slice_spec:
            targets = _apply_slice(targets, args.slice_spec)
            _log(f"after --slice {args.slice_spec}: {len(targets)}")
        if args.limit > 0:
            targets = targets[:args.limit]
            _log(f"after --limit {args.limit}: {len(targets)}")
        if not targets:
            _log("no targets to submit"); sys.exit(2)
        _log(f"first 3: {targets[:3]}    last 3: {targets[-3:]}")
        if args.dry_run:
            _log("--dry-run: not submitting")
            # dry-run 顺便统计将创建的子目录数
            if subdir_cols:
                subs = {"/".join(t.get("subdir", [])) for t in targets if t.get("subdir")}
                _log(f"dry-run: would create {len(subs)} subdir(s); sample: {list(subs)[:3]}")
            return
        meta = {"src": os.path.basename(args.source)}
        if subdir_cols:
            meta["subdir_cols"] = subdir_cols
        if args.meta:
            try:
                meta.update(json.loads(args.meta))
            except Exception:
                _log(f"WARN --meta 不是 JSON：{args.meta!r}（忽略）")

        # 解析 --milestone-items "5000000,10000000" / "5e6" / "5_000_000"
        milestones: List[int] = []
        if args.milestone_items:
            for tok in args.milestone_items.split(","):
                tok = tok.strip().replace("_", "")
                if not tok:
                    continue
                try:
                    milestones.append(int(float(tok)))
                except ValueError:
                    _log(f"WARN --milestone-items 解析失败：{tok!r}（忽略）")
        milestones = sorted({m for m in milestones if m > 0})

        try:
            sub = _submit_batch(
                client,
                targets=targets, max_count=args.max_count,
                concurrency=args.concurrency,
                budget_usd=args.budget_usd,
                budget_cap_usd=args.budget_cap_usd,
                milestone_items=milestones,
                out_dir=args.out_dir, meta=meta,
            )
        except httpx.HTTPStatusError as e:
            _log(f"submit failed HTTP {e.response.status_code}: {e.response.text[:300]}")
            sys.exit(13)
        except httpx.HTTPError as e:
            _log(f"submit failed: {e}")
            sys.exit(13)
        job_id = sub["job_id"]
        _log(
            f"SUBMITTED job_id={job_id}  targets={sub.get('targets_total')}  "
            f"concurrency={sub.get('concurrency')}  "
            f"budget_per_run=${sub.get('budget_usd')}  "
            f"budget_cap=${sub.get('budget_cap_usd')}  "
            f"milestones={sub.get('milestone_items')}  "
            f"out={sub.get('out_dir')}"
        )
    else:
        p.print_help()
        sys.exit(0)

    # ─── 监控 ───
    _log("monitoring (Ctrl+C 安全退出，job 会继续在后台跑) ...")

    def _on_sigint(signum, frame):
        _log("SIGINT 收到；client 退出，但 job 仍在后台运行。")
        _log(f"如需停止：python {sys.argv[0]} --cancel {job_id}")
        _log(f"如需续跑：python {sys.argv[0]} --resume {job_id}")
        sys.exit(3)

    signal.signal(signal.SIGINT, _on_sigint)
    signal.signal(signal.SIGTERM, _on_sigint)

    try:
        final = _monitor(client, job_id, poll_interval=args.poll_interval)
    except RuntimeError as e:
        _log(f"monitor error: {e}")
        sys.exit(14)

    # ─── 对账报告 ───
    _log("=" * 60)
    _log("FINAL SUMMARY")
    try:
        summary = _summary(client, job_id)
    except Exception as e:
        _log(f"WARN summary fetch failed: {e}")
        summary = final
    job = summary.get("job", final.get("job", {}))
    prog = summary.get("progress", final.get("progress", {}))
    _log(f"  job_id    : {job_id}")
    _log(f"  status    : {job.get('status')}")
    _log(f"  out_dir   : {job.get('out_dir')}")
    _log(f"  targets   : {job.get('targets_total')}")
    _log(f"  collected : {prog.get('items_collected'):,}")
    _log(f"  cost      : ${prog.get('cost_usd'):.4f}")
    by = prog.get("by_status", {}) or {}
    for k in sorted(by):
        _log(f"  {k:<8}  : {by[k]}")

    if by.get("failed") or by.get("dead"):
        _log("-" * 60)
        _log("FAILED / DEAD samples (前 10):")
        for t in _list_failed(client, job_id)[:10]:
            _log(
                f"  user={t['username']:<20} status={t['status']:<6} "
                f"attempt={t['attempt']:<2} err={(t.get('error') or '')[:120]}"
            )
        sys.exit(2)

    _log("ALL DONE")


if __name__ == "__main__":
    main()
