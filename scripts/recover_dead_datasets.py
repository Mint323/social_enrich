#!/usr/bin/env python3
"""recover_dead_datasets.py — 抢救 dead task 的 Apify dataset。

场景：``status=dead`` 的 task 是因为 actor 被 ABORTED（账号 quota / per-run budget），
但 Apify 已经为这次 run 计费了。Apify dataset 里**仍可能有部分已 collected 的
follower 数据**（actor 跑了几秒可能已吐 1k-50k 行）。dataset 默认保留 7 天。

本脚本：
    1. 从 SQLite 读 ``status=dead AND dataset_id != ''`` 的 task
    2. 对每个 dataset：
        - ``apify_dataset_count`` 看大小
        - 大小 > 0 → 流式拉数据写到对应 cell 子目录的 ``<user>.ndjson.gz``
    3. 把 task status 从 ``dead`` 改为 ``done``（partial-recovered），
       更新 ``items_collected`` 和 ``out_path``

不烧 Apify 钱：dataset GET 是免费的（actor 才计费）。

用法::

    python scripts/recover_dead_datasets.py <job_id>
    python scripts/recover_dead_datasets.py <job_id> --dry-run    # 只看不写
"""
from __future__ import annotations

import argparse
import asyncio
import os
import sys
from pathlib import Path

# 让脚本能 import 项目模块
_PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(_PROJECT_ROOT))

# 加载 .env（脚本独立运行，不像 service 那样由 uvicorn 加载）
try:
    from dotenv import load_dotenv  # type: ignore
    load_dotenv(_PROJECT_ROOT / ".env")
except ImportError:
    # 没装 dotenv，手动 parse
    env_file = _PROJECT_ROOT / ".env"
    if env_file.exists():
        for line in env_file.read_text().splitlines():
            line = line.split("#", 1)[0].strip()
            if "=" in line and not line.startswith("export "):
                k, _, v = line.partition("=")
                os.environ.setdefault(k.strip(), v.strip())

from apify_runner import (  # noqa: E402
    ApifyError,
    apify_dataset_count,
    apify_iter_dataset_items,
)
from x import follower_state as fs  # noqa: E402
from x.follower_jobs import _append_gzip_lines  # noqa: E402


PAGE_SIZE = int(os.getenv("APIFY_DATASET_PAGE_SIZE", "5000"))


async def _recover_one(task: dict, data_root: str, dry_run: bool) -> dict:
    """recover 单个 dead task，返回结果 dict。"""
    task_id = int(task["task_id"])
    username = task["username"]
    dataset_id = (task.get("dataset_id") or "").strip()
    subdir = task.get("subdir") or ""
    result = {
        "task_id": task_id, "username": username,
        "dataset_id": dataset_id, "items": 0, "status": "",
    }

    if not dataset_id:
        result["status"] = "skip_no_dataset"
        return result

    # 1. dataset itemCount
    try:
        count = await apify_dataset_count(dataset_id)
    except ApifyError as e:
        result["status"] = f"count_err: {e}"
        return result

    result["items"] = count
    if count == 0:
        result["status"] = "empty"
        return result

    # 2. 输出路径：和原始 _execute_task 一致
    if subdir:
        out_dir = os.path.join(data_root, subdir)
    else:
        out_dir = data_root
    out_path = os.path.join(out_dir, f"{username}.ndjson.gz")
    partial_path = out_path + ".partial"

    if dry_run:
        result["status"] = f"would_recover→{out_path}"
        return result

    # 3. 流式拉到 partial → 原子 rename
    os.makedirs(out_dir, exist_ok=True)
    if os.path.exists(partial_path):
        os.remove(partial_path)

    written = 0
    try:
        async for batch in apify_iter_dataset_items(
            dataset_id, start_offset=0, page_size=PAGE_SIZE,
        ):
            await asyncio.to_thread(_append_gzip_lines, partial_path, batch)
            written += len(batch)
    except ApifyError as e:
        result["status"] = f"fetch_err: {e} (got {written})"
        return result

    # 4. partial → 正式（如果文件已存在备份成 .bak）
    if os.path.exists(out_path):
        bak = out_path + ".bak"
        if os.path.exists(bak):
            os.remove(bak)
        os.rename(out_path, bak)
    os.rename(partial_path, out_path)

    # 5. 更新 SQLite：status=done + items_collected + out_path
    try:
        fs.mark_task_done(
            task_id, items_collected=written,
            cost_usd=float(task.get("cost_usd") or 0.0),
            out_path=out_path,
        )
    except Exception as e:
        result["status"] = f"recovered_but_db_update_err: {e} (wrote {written})"
        return result

    result["items"] = written
    result["status"] = f"OK→{out_path}"
    return result


async def main_async(job_id: str, dry_run: bool) -> int:
    # 必须先 init_state 才能查 SQLite。先用默认 NAS 路径，job 在哪个 SQLite 里
    # 就用哪个 root（生产里所有 job 都共用 /nas/data/wx/x_followers/_meta/state.db）
    default_root = os.getenv(
        "X_FOLLOWERS_DATA_ROOT", "/nas/data/wx/x_followers"
    )
    fs.init_state(default_root)
    job = fs.get_job(job_id)
    if not job:
        print(f"[ERR] job {job_id} not found in {default_root}/_meta/state.db",
              file=sys.stderr)
        return 1
    data_root = job.get("out_dir") or default_root
    if data_root != default_root:
        fs.init_state(data_root)

    # 拉 dead task 列表（直接用 list_tasks）
    all_tasks = fs.list_tasks(job_id, status="dead")
    dead_with_ds = [
        t for t in all_tasks if (t.get("dataset_id") or "").strip()
    ]
    skip_no_ds = [t for t in all_tasks if not (t.get("dataset_id") or "").strip()]

    print(f"[INFO] job={job_id}  data_root={data_root}")
    print(f"[INFO] dead 总数: {len(all_tasks)}")
    print(f"[INFO]   有 dataset_id 可 recover: {len(dead_with_ds)}")
    print(f"[INFO]   无 dataset_id 跳过: {len(skip_no_ds)}")
    if dry_run:
        print("[INFO] DRY-RUN 模式，只看不写")
    print()

    results = []
    for i, task in enumerate(dead_with_ds, 1):
        r = await _recover_one(task, data_root, dry_run)
        results.append(r)
        marker = "✓" if r["status"].startswith(("OK", "would_recover")) \
            else ("∅" if r["status"] in ("empty", "skip_no_dataset") else "✗")
        print(
            f"  [{i:2d}/{len(dead_with_ds):2d}] {marker} "
            f"{r['username']:25s} items={r['items']:>7,d}  {r['status']}"
        )

    # 汇总
    ok = [r for r in results if r["status"].startswith(("OK", "would_recover"))]
    empty = [r for r in results if r["status"] == "empty"]
    err = [r for r in results
           if not r["status"].startswith(("OK", "would_recover", "empty", "skip_no"))]

    print()
    print("=" * 60)
    print("RECOVERY SUMMARY")
    print("=" * 60)
    print(f"  ✓ recovered (or would): {len(ok):3d}  items_total={sum(r['items'] for r in ok):>9,d}")
    print(f"  ∅ empty / no dataset:   {len(empty) + len(skip_no_ds):3d}")
    print(f"  ✗ errors:               {len(err):3d}")
    if err:
        print("\n  ERRORS:")
        for r in err:
            print(f"    {r['username']:25s}  {r['status']}")
    return 0


def main() -> int:
    p = argparse.ArgumentParser(description="抢救 dead task 的 Apify dataset")
    p.add_argument("job_id", help="batch job_id")
    p.add_argument("--dry-run", action="store_true",
                   help="只查询 dataset count，不实际拉数据")
    args = p.parse_args()
    return asyncio.run(main_async(args.job_id, args.dry_run))


if __name__ == "__main__":
    sys.exit(main())
