"""SQLite-backed 状态机 for X follower batch jobs.

设计目标：
    - 完全脱钩 MongoDB（公司业务隔离）
    - 文件即真相：所有 task 状态、actor run 审计都落 SQLite，crash 后重启可恢复
    - 幂等：同 username 提交多次只占 1 行，进度增量推进
    - 并发安全：WAL 模式 + per-task ``worker_id`` claim，多 worker 不会抢同一 task

数据模型（SQLite 单文件）::

    jobs                -- 一次 batch 提交（1483 个 username）
        job_id          TEXT PRIMARY KEY
        created_at      TEXT
        targets_total   INTEGER
        max_count       INTEGER         -- 单 target 上限（默认 100000）
        concurrency     INTEGER
        budget_usd      REAL            -- 每 run 预算上限
        out_dir         TEXT
        status          TEXT            -- pending / running / done / cancelled
        finished_at     TEXT NULL
        meta_json       TEXT            -- 任意备注 JSON

    tasks               -- 单 username 抓取状态
        task_id         INTEGER PRIMARY KEY AUTOINCREMENT
        job_id          TEXT REFERENCES jobs(job_id)
        username        TEXT
        max_count       INTEGER
        status          TEXT            -- pending / claimed / running /
                                        -- fetching / done / failed / dead
        attempt         INTEGER         -- 已尝试次数
        worker_id       TEXT NULL       -- 当前持有者
        heartbeat_at    REAL NULL       -- unix ts
        run_id          TEXT NULL       -- apify run id
        dataset_id      TEXT NULL
        items_offset    INTEGER         -- 已写入文件的偏移（断点）
        items_total     INTEGER         -- actor run 完成时填，dataset itemCount
        items_collected INTEGER         -- = items_offset
        cost_usd        REAL
        out_path        TEXT NULL       -- ndjson.gz 路径
        error           TEXT NULL
        started_at      TEXT NULL
        finished_at     TEXT NULL
        UNIQUE(job_id, username)

    runs                -- 每次 actor run 的审计（一个 task 可能有多次 run）
        run_id          TEXT PRIMARY KEY
        task_id         INTEGER
        job_id          TEXT
        username        TEXT
        started_at      TEXT
        ended_at        TEXT NULL
        status          TEXT
        items_count     INTEGER
        cost_usd        REAL
        dataset_id      TEXT
        error           TEXT NULL

注意：本模块**不**导入 ``social_enrich`` 的 mongo client；所有持久化都在 SQLite。
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional, Tuple


# ───────────────── 默认配置 ─────────────────

DEFAULT_DATA_ROOT: str = os.getenv(
    "X_FOLLOWERS_DATA_ROOT",
    "/data/wx_share/x_followers",
)
DEFAULT_MAX_ATTEMPTS: int = int(os.getenv("X_FOLLOWERS_MAX_ATTEMPTS", "5"))
RETRY_BACKOFF_BASE_SEC: float = float(os.getenv("X_FOLLOWERS_RETRY_BACKOFF_SEC", "60"))


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# 任务真终态（永远不会再被 claim）
#   注意：``failed`` **不算** terminal —— 走的是 retry_after 退避机制，到点会被
#   重新 claim；超过 ``max_attempts`` 才会被引擎 promote 到 ``dead``。
TERMINAL_STATUSES = {"done", "dead", "cancelled"}
ACTIVE_STATUSES = {"claimed", "running", "fetching"}


def compute_retry_after(attempt: int, *, base: float = RETRY_BACKOFF_BASE_SEC) -> float:
    """指数退避：``attempt`` 次失败后下次可被 claim 的最早时间戳。

    例：base=60s, attempt=1→60s, 2→120s, 3→240s, 4→480s, 5→960s ≈ 16 min
    """
    if attempt <= 0:
        return 0.0
    return time.time() + base * (2 ** (attempt - 1))


_SUBDIR_SAFE_RE = re.compile(r"[^A-Za-z0-9_\-]")


def sanitize_subdir(s: Optional[str]) -> str:
    """把任意字符串变成安全的目录名片段（防 path traversal）。

    规则：
      - None / 空 → 返回 ""
      - 替换 ``/``、``\\``、空格为 ``_``
      - 仅保留 ``[A-Za-z0-9_-]``，其它字符替成 ``_``
      - 去掉首尾 ``.``，避免出现 ``..`` 或 ``.``
      - 长度截到 64

    例：``"AI/ML"`` → ``"AI_ML"``；``"East Asia"`` → ``"East_Asia"``
    """
    if not s:
        return ""
    t = str(s).strip().replace("/", "_").replace("\\", "_").replace(" ", "_")
    t = _SUBDIR_SAFE_RE.sub("_", t)
    t = t.strip(".")
    return t[:64]


def compute_subdir(parts: Optional[Iterable[str]]) -> str:
    """把多个 path 片段 sanitize 后用 ``/`` 拼接（用于 cell_domain/cell_region 等）。"""
    if not parts:
        return ""
    pieces = [sanitize_subdir(p) for p in parts if p]
    pieces = [p for p in pieces if p]
    return "/".join(pieces)


# ───────────────── DDL ─────────────────
#
# 拆成 ``_DDL_TABLES`` 和 ``_DDL_INDEXES`` 是为了在两者之间插 ``_migrate``：
#   1. CREATE TABLE IF NOT EXISTS（旧库不会改 schema，新库会创建完整 schema）
#   2. ``_migrate(conn)``：ALTER TABLE ADD COLUMN if missing（兼容旧库）
#   3. CREATE INDEX IF NOT EXISTS（依赖列已存在，包括新加的 ``retry_after``）

_DDL_PRAGMAS = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA temp_store=MEMORY;
PRAGMA busy_timeout=5000;
"""

_DDL_TABLES = """
CREATE TABLE IF NOT EXISTS jobs (
    job_id        TEXT PRIMARY KEY,
    created_at    TEXT NOT NULL,
    targets_total INTEGER NOT NULL,
    max_count     INTEGER NOT NULL,
    concurrency   INTEGER NOT NULL,
    budget_usd    REAL,
    out_dir       TEXT NOT NULL,
    status        TEXT NOT NULL DEFAULT 'pending',
    finished_at   TEXT,
    meta_json     TEXT,
    error_msg     TEXT
);

CREATE TABLE IF NOT EXISTS tasks (
    task_id         INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id          TEXT NOT NULL,
    username        TEXT NOT NULL,
    max_count       INTEGER NOT NULL,
    status          TEXT NOT NULL DEFAULT 'pending',
    attempt         INTEGER NOT NULL DEFAULT 0,
    worker_id       TEXT,
    heartbeat_at    REAL,
    run_id          TEXT,
    dataset_id      TEXT,
    items_offset    INTEGER NOT NULL DEFAULT 0,
    items_total     INTEGER NOT NULL DEFAULT 0,
    items_collected INTEGER NOT NULL DEFAULT 0,
    cost_usd        REAL NOT NULL DEFAULT 0,
    out_path        TEXT,
    error           TEXT,
    started_at      TEXT,
    finished_at     TEXT,
    retry_after     REAL NOT NULL DEFAULT 0,
    subdir          TEXT NOT NULL DEFAULT '',
    UNIQUE(job_id, username)
);

CREATE TABLE IF NOT EXISTS runs (
    run_id      TEXT PRIMARY KEY,
    task_id     INTEGER,
    job_id      TEXT,
    username    TEXT,
    started_at  TEXT,
    ended_at    TEXT,
    status      TEXT,
    items_count INTEGER NOT NULL DEFAULT 0,
    cost_usd    REAL NOT NULL DEFAULT 0,
    dataset_id  TEXT,
    error       TEXT
);
"""

_DDL_INDEXES = """
CREATE INDEX IF NOT EXISTS idx_tasks_job_status ON tasks(job_id, status);
CREATE INDEX IF NOT EXISTS idx_tasks_status_hb ON tasks(status, heartbeat_at);
CREATE INDEX IF NOT EXISTS idx_tasks_failed_retry ON tasks(job_id, status, retry_after);
CREATE INDEX IF NOT EXISTS idx_runs_task ON runs(task_id);
CREATE INDEX IF NOT EXISTS idx_runs_job ON runs(job_id);
"""


# ───────────────── 单连接管理 ─────────────────
#
# SQLite 在 WAL 模式下并发可读写，但 ``sqlite3.Connection`` 不是 thread-safe。
# 我们用 thread-local 连接，每个 thread 一个 conn；写操作短小，配合 ``busy_timeout``
# 即可避免 ``database is locked``。

_TLS = threading.local()
_DB_PATH_GLOBAL: Optional[str] = None
_INIT_LOCK = threading.Lock()
_INITIALIZED = False


def _get_conn(db_path: str) -> sqlite3.Connection:
    conn = getattr(_TLS, "conn", None)
    if conn is None or getattr(_TLS, "db_path", None) != db_path:
        conn = sqlite3.connect(db_path, timeout=30.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA busy_timeout=5000")
        _TLS.conn = conn
        _TLS.db_path = db_path
    return conn


def _existing_columns(conn: sqlite3.Connection, table: str) -> set:
    rows = conn.execute(f"PRAGMA table_info({table})").fetchall()
    return {r["name"] for r in rows}


def _migrate(conn: sqlite3.Connection) -> None:
    """轻量 schema migration：ADD COLUMN if missing。CREATE TABLE 是幂等的，
    但 ``CREATE TABLE IF NOT EXISTS`` 对旧库不会补列，所以需要这层。"""
    existing_tables = {
        r["name"] for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        ).fetchall()
    }
    if "tasks" in existing_tables:
        cols = _existing_columns(conn, "tasks")
        if "retry_after" not in cols:
            conn.execute(
                "ALTER TABLE tasks ADD COLUMN retry_after REAL NOT NULL DEFAULT 0"
            )
        if "subdir" not in cols:
            conn.execute(
                "ALTER TABLE tasks ADD COLUMN subdir TEXT NOT NULL DEFAULT ''"
            )
    if "jobs" in existing_tables:
        cols = _existing_columns(conn, "jobs")
        if "error_msg" not in cols:
            conn.execute("ALTER TABLE jobs ADD COLUMN error_msg TEXT")


def init_state(data_root: Optional[str] = None) -> str:
    """初始化数据目录 + SQLite schema。返回 db 文件路径。

    多次调用幂等，可在每个 worker 启动时调一次。
    """
    global _DB_PATH_GLOBAL, _INITIALIZED
    root = data_root or DEFAULT_DATA_ROOT
    meta_dir = os.path.join(root, "_meta")
    os.makedirs(meta_dir, exist_ok=True)
    db_path = os.path.join(meta_dir, "state.db")
    with _INIT_LOCK:
        conn = _get_conn(db_path)
        for chunk in (_DDL_PRAGMAS, _DDL_TABLES):
            for stmt in chunk.split(";"):
                s = stmt.strip()
                if s:
                    conn.execute(s)
        # 旧库可能缺新列；ALTER 必须在 CREATE INDEX 之前
        _migrate(conn)
        for stmt in _DDL_INDEXES.split(";"):
            s = stmt.strip()
            if s:
                conn.execute(s)
        _DB_PATH_GLOBAL = db_path
        _INITIALIZED = True
    return db_path


def _db() -> sqlite3.Connection:
    if not _INITIALIZED or _DB_PATH_GLOBAL is None:
        init_state()
    assert _DB_PATH_GLOBAL is not None
    return _get_conn(_DB_PATH_GLOBAL)


@contextmanager
def _txn():
    """简易显式事务（auto-commit 模式 + BEGIN/COMMIT）。"""
    conn = _db()
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield conn
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise


# ───────────────── jobs ─────────────────

def create_job(
    *,
    targets: List[Dict[str, Any]],
    max_count: int,
    concurrency: int,
    budget_usd: Optional[float],
    out_dir: str,
    meta: Optional[Dict[str, Any]] = None,
) -> str:
    """创建一个新 batch job + 所有 task。返回 ``job_id``。

    ``targets`` 形如：
        ``[{"username": "joeroganhq", "max_count": 100000, "subdir": "AI_ML/Europe"}, ...]``

    - ``max_count`` 缺省 → 用顶层默认
    - ``subdir`` 缺省 → 落盘到 ``data_root`` 根目录（旧行为）
    - ``subdir`` 会经 ``sanitize_subdir`` / ``compute_subdir`` 处理，路径安全

    去重：同 ``(job_id, username)`` 唯一；批内 username 自动去重（保留首次出现）。
    """
    job_id = uuid.uuid4().hex[:16]
    now = _utc_now_iso()
    seen = set()
    rows = []
    for t in targets:
        u = (t.get("username") or "").strip()
        if not u:
            continue
        if u.lower() in seen:
            continue
        seen.add(u.lower())
        mc = int(t.get("max_count") or max_count)
        # subdir 可以是已拼好的字符串（如 "AI_ML/Europe"），也可以是 list/tuple
        raw_sub = t.get("subdir")
        if isinstance(raw_sub, (list, tuple)):
            sub = compute_subdir(raw_sub)
        elif isinstance(raw_sub, str) and raw_sub:
            # 已经是 "a/b/c" 形式：按 / split 后再 sanitize 每段，重新拼回
            sub = compute_subdir(raw_sub.split("/"))
        else:
            sub = ""
        rows.append((job_id, u, mc, sub))
    if not rows:
        raise ValueError("no valid targets")
    with _txn() as conn:
        conn.execute(
            """INSERT INTO jobs (
                job_id, created_at, targets_total, max_count,
                concurrency, budget_usd, out_dir, status, meta_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', ?)""",
            (
                job_id, now, len(rows), max_count, concurrency,
                budget_usd, out_dir,
                json.dumps(meta or {}, ensure_ascii=False),
            ),
        )
        conn.executemany(
            """INSERT INTO tasks (job_id, username, max_count, subdir, status)
               VALUES (?, ?, ?, ?, 'pending')""",
            rows,
        )
    return job_id


def get_job(job_id: str) -> Optional[Dict[str, Any]]:
    row = _db().execute(
        "SELECT * FROM jobs WHERE job_id = ?", (job_id,)
    ).fetchone()
    return dict(row) if row else None


def list_jobs(limit: int = 50) -> List[Dict[str, Any]]:
    rows = _db().execute(
        "SELECT * FROM jobs ORDER BY created_at DESC LIMIT ?", (limit,)
    ).fetchall()
    return [dict(r) for r in rows]


def update_job_status(
    job_id: str, status: str, *, error_msg: Optional[str] = None,
) -> None:
    finished = _utc_now_iso() if status in ("done", "cancelled", "failed") else None
    with _txn() as conn:
        if error_msg is None:
            conn.execute(
                "UPDATE jobs SET status = ?, finished_at = COALESCE(?, finished_at) "
                "WHERE job_id = ?",
                (status, finished, job_id),
            )
        else:
            conn.execute(
                "UPDATE jobs SET status = ?, finished_at = COALESCE(?, finished_at), "
                "error_msg = ? WHERE job_id = ?",
                (status, finished, error_msg[:2000], job_id),
            )


def job_progress(job_id: str) -> Dict[str, Any]:
    """统计 job 内各 status 的 task 数 + 总成本 + 已收集 items。"""
    conn = _db()
    rows = conn.execute(
        "SELECT status, COUNT(*) AS n FROM tasks WHERE job_id = ? GROUP BY status",
        (job_id,),
    ).fetchall()
    by_status = {r["status"]: r["n"] for r in rows}
    agg = conn.execute(
        """SELECT
              COUNT(*) AS total,
              COALESCE(SUM(items_collected), 0) AS items_collected,
              COALESCE(SUM(cost_usd), 0)        AS cost_usd
           FROM tasks WHERE job_id = ?""",
        (job_id,),
    ).fetchone()
    return {
        "job_id": job_id,
        "by_status": by_status,
        "total": agg["total"],
        "items_collected": agg["items_collected"],
        "cost_usd": float(agg["cost_usd"]),
    }


# ───────────────── budget cap / milestones ─────────────────
#
# 两个 helper 实现 job-level 总预算硬上限和 items 里程碑触发。
# 都直接读写 ``jobs.meta_json``，避免新加 schema 列（保持向后兼容）。

def _read_meta(conn, job_id: str) -> Dict[str, Any]:
    row = conn.execute(
        "SELECT meta_json FROM jobs WHERE job_id = ?", (job_id,)
    ).fetchone()
    if not row:
        return {}
    try:
        return json.loads(row["meta_json"] or "{}") or {}
    except Exception:
        return {}


def _write_meta(conn, job_id: str, meta: Dict[str, Any]) -> None:
    conn.execute(
        "UPDATE jobs SET meta_json = ? WHERE job_id = ?",
        (json.dumps(meta, ensure_ascii=False), job_id),
    )


def check_budget_cap(job_id: str) -> Tuple[bool, float, Optional[float]]:
    """检查 job-level 总预算是否到上限。

    返回 ``(capped, cost_so_far, cap)``：

    - ``cap``：从 ``meta_json.budget_cap_usd`` 读，没设则返回 None（永远不 capped）
    - ``cost_so_far``：``SUM(tasks.cost_usd)``（包含 done / failed / running 累计）
    - ``capped``：``cost_so_far >= cap``

    用于 ``_worker_loop`` 在 claim 新 task 之前判断"是否还能继续烧钱"。
    """
    conn = _db()
    meta = _read_meta(conn, job_id)
    cap_raw = meta.get("budget_cap_usd")
    if cap_raw is None:
        return (False, 0.0, None)
    try:
        cap = float(cap_raw)
    except (TypeError, ValueError):
        return (False, 0.0, None)
    row = conn.execute(
        "SELECT COALESCE(SUM(cost_usd), 0) AS c FROM tasks WHERE job_id = ?",
        (job_id,),
    ).fetchone()
    cost = float(row["c"] or 0)
    return (cost >= cap, cost, cap)


def get_milestones(job_id: str) -> Tuple[List[int], List[int]]:
    """读 ``meta_json``：(目标里程碑列表, 已触发列表)。

    例：``([5_000_000], [])`` → 还没到 500w；``([5_000_000], [5_000_000])`` → 已触发
    """
    conn = _db()
    meta = _read_meta(conn, job_id)
    targets = meta.get("milestone_items") or []
    triggered = meta.get("milestones_triggered") or []
    try:
        targets = [int(x) for x in targets]
        triggered = [int(x) for x in triggered]
    except (TypeError, ValueError):
        return ([], [])
    return (targets, triggered)


def mark_milestone_triggered(job_id: str, milestone: int) -> bool:
    """原子地把 ``milestone`` 加入 ``meta_json.milestones_triggered``。

    返回 True 表示这次写入是新增（首次触发），False 表示之前已触发过。
    用 ``BEGIN IMMEDIATE`` 锁住 jobs 表的同一行，避免多 worker 同时触发同一个 milestone。
    """
    with _txn() as conn:
        meta = _read_meta(conn, job_id)
        triggered = list(meta.get("milestones_triggered") or [])
        if milestone in triggered:
            return False
        triggered.append(milestone)
        meta["milestones_triggered"] = triggered
        _write_meta(conn, job_id, meta)
        return True


def set_budget_cap(job_id: str, cap: Optional[float]) -> Optional[float]:
    """resume 时调高（或移除）job 的总预算硬上限。

    - ``cap=None`` 或 ``0`` → 删除 ``meta_json.budget_cap_usd``（无上限）
    - ``cap > 0``           → 覆盖（充值续跑）

    返回最终生效的 cap（None 表示无上限）。
    """
    with _txn() as conn:
        meta = _read_meta(conn, job_id)
        if cap is None or cap <= 0:
            meta.pop("budget_cap_usd", None)
            final = None
        else:
            meta["budget_cap_usd"] = float(cap)
            final = float(cap)
        _write_meta(conn, job_id, meta)
        return final


# ───────────────── tasks: claim / heartbeat / state transitions ─────────────────

def claim_pending_task(
    job_id: str,
    worker_id: str,
    *,
    heartbeat_stale_secs: float = 180.0,
    max_attempts: int = DEFAULT_MAX_ATTEMPTS,
) -> Optional[Dict[str, Any]]:
    """原子地从 ``job_id`` 内取一个可执行任务认领。

    优先级（同优先级按 task_id 升序）：
      1. ``pending``
      2. ``claimed/running/fetching`` 但 ``heartbeat_at`` 已过期（孤儿）
      3. ``failed`` 且 ``attempt < max_attempts`` 且 ``retry_after`` 已到期
         （指数退避后重试）

    超过 ``max_attempts`` 的 ``failed`` 任务**不会**被 claim；上层（worker_loop）
    应在 mark_task_failed 时检测 attempt 并 promote 到 ``dead``。

    返回任务的完整 row（已被设置为 ``claimed``、worker_id、heartbeat_at=now、
    attempt+=1）。无可领任务时返回 None。
    """
    now = time.time()
    stale_ts = now - heartbeat_stale_secs
    with _txn() as conn:
        row = conn.execute(
            """SELECT * FROM tasks
                WHERE job_id = ?
                  AND (
                        status = 'pending'
                     OR (status IN ('claimed','running','fetching')
                         AND (heartbeat_at IS NULL OR heartbeat_at < ?))
                     OR (status = 'failed'
                         AND attempt < ?
                         AND (retry_after IS NULL OR retry_after <= ?))
                  )
                ORDER BY
                    CASE
                        WHEN status = 'pending' THEN 0
                        WHEN status IN ('claimed','running','fetching') THEN 1
                        ELSE 2
                    END,
                    task_id
                LIMIT 1""",
            (job_id, stale_ts, max_attempts, now),
        ).fetchone()
        if row is None:
            return None
        conn.execute(
            """UPDATE tasks SET
                  status = 'claimed',
                  worker_id = ?,
                  heartbeat_at = ?,
                  attempt = attempt + 1,
                  started_at = COALESCE(started_at, ?)
               WHERE task_id = ?""",
            (worker_id, now, _utc_now_iso(), row["task_id"]),
        )
        # 重新读出最新值
        new_row = conn.execute(
            "SELECT * FROM tasks WHERE task_id = ?", (row["task_id"],)
        ).fetchone()
        return dict(new_row)


def heartbeat(task_id: int, *, items_offset: Optional[int] = None,
              items_total: Optional[int] = None,
              cost_usd: Optional[float] = None,
              status: Optional[str] = None) -> None:
    """更新 task 的 heartbeat（worker 必须周期调用）。

    可选附带字段更新（增量进度）。
    """
    sets = ["heartbeat_at = ?"]
    args: List[Any] = [time.time()]
    if items_offset is not None:
        sets.append("items_offset = ?, items_collected = ?")
        args.extend([items_offset, items_offset])
    if items_total is not None:
        sets.append("items_total = ?")
        args.append(items_total)
    if cost_usd is not None:
        sets.append("cost_usd = ?")
        args.append(cost_usd)
    if status is not None:
        sets.append("status = ?")
        args.append(status)
    args.append(task_id)
    with _txn() as conn:
        conn.execute(
            f"UPDATE tasks SET {', '.join(sets)} WHERE task_id = ?", args,
        )


def attach_run(task_id: int, *, run_id: str, dataset_id: Optional[str]) -> None:
    """task 启动 actor run 后绑定 run_id / dataset_id。"""
    with _txn() as conn:
        conn.execute(
            """UPDATE tasks SET run_id = ?, dataset_id = ?, status = 'running',
                                heartbeat_at = ?
               WHERE task_id = ?""",
            (run_id, dataset_id, time.time(), task_id),
        )


def mark_task_done(task_id: int, *, items_collected: int,
                   cost_usd: float, out_path: str) -> None:
    with _txn() as conn:
        conn.execute(
            """UPDATE tasks SET status = 'done',
                                items_collected = ?,
                                items_offset = ?,
                                cost_usd = ?,
                                out_path = ?,
                                finished_at = ?,
                                heartbeat_at = NULL,
                                worker_id = NULL,
                                error = NULL
               WHERE task_id = ?""",
            (items_collected, items_collected, cost_usd, out_path,
             _utc_now_iso(), task_id),
        )


def mark_task_failed(
    task_id: int, *, error: str, dead: bool = False,
    max_attempts: int = DEFAULT_MAX_ATTEMPTS,
) -> str:
    """标记 task 失败。返回最终状态（``failed`` / ``dead``）。

    - ``dead=True``：永久失败，不再重抢（如 input-invalid / budget / 永久 ABORTED）
    - ``dead=False`` 且 ``attempt < max_attempts``：``failed``，``retry_after`` =
      指数退避后的时间戳，下一轮可重 claim
    - ``dead=False`` 且 ``attempt >= max_attempts``：自动 promote 到 ``dead``
      （防 transient 错误反复烧钱）
    """
    if dead:
        final_status = "dead"
        retry_after = 0.0
    else:
        with _txn() as conn:
            row = conn.execute(
                "SELECT attempt FROM tasks WHERE task_id = ?", (task_id,),
            ).fetchone()
        attempt = int(row["attempt"]) if row else 0
        if attempt >= max_attempts:
            final_status = "dead"
            retry_after = 0.0
            error = f"[max_attempts={max_attempts}] {error}"
        else:
            final_status = "failed"
            retry_after = compute_retry_after(attempt)
    with _txn() as conn:
        conn.execute(
            """UPDATE tasks SET status = ?,
                                error = ?,
                                finished_at = ?,
                                heartbeat_at = NULL,
                                worker_id = NULL,
                                retry_after = ?
               WHERE task_id = ?""",
            (final_status, (error or "")[:2000], _utc_now_iso(),
             retry_after, task_id),
        )
    return final_status


def get_task(task_id: int) -> Optional[Dict[str, Any]]:
    row = _db().execute(
        "SELECT * FROM tasks WHERE task_id = ?", (task_id,)
    ).fetchone()
    return dict(row) if row else None


def list_tasks(job_id: str, *, status: Optional[str] = None,
               limit: int = 0) -> List[Dict[str, Any]]:
    sql = "SELECT * FROM tasks WHERE job_id = ?"
    args: List[Any] = [job_id]
    if status:
        sql += " AND status = ?"
        args.append(status)
    sql += " ORDER BY task_id"
    if limit > 0:
        sql += f" LIMIT {int(limit)}"
    rows = _db().execute(sql, args).fetchall()
    return [dict(r) for r in rows]


def has_pending_or_active(
    job_id: str, *,
    heartbeat_stale_secs: float = 180.0,
    max_attempts: int = DEFAULT_MAX_ATTEMPTS,
    include_failed_waiting: bool = True,
) -> bool:
    """判断 job 是否还有可执行 task（pending / 孤儿 / 等退避中的 failed）。

    ``include_failed_waiting=True``（默认）：失败但还在退避计时中的 task 也算
    "active"（worker_loop 会 sleep 等到 retry_after 到期）。
    """
    stale_ts = time.time() - heartbeat_stale_secs
    row = _db().execute(
        """SELECT 1 FROM tasks
            WHERE job_id = ?
              AND (
                    status = 'pending'
                 OR (status IN ('claimed','running','fetching')
                     AND (heartbeat_at IS NULL OR heartbeat_at < ?))
                 OR (? = 1 AND status = 'failed' AND attempt < ?)
              )
            LIMIT 1""",
        (job_id, stale_ts, 1 if include_failed_waiting else 0, max_attempts),
    ).fetchone()
    return row is not None


def reset_running_to_pending(job_id: Optional[str] = None) -> int:
    """**服务启动时调用**：把所有 ``claimed/running/fetching`` 的 task 重置为
    ``pending``（保留 run_id / dataset_id / items_offset，便于续传）。

    ``job_id=None`` 表示对所有 job 生效。返回受影响行数。

    why: 服务进程被 kill 后，task 行残留 ``running`` 状态、heartbeat 已死，
    虽然 stale 检查会让其它 worker 在 180s 后接手，但**新的服务进程根本不会主动
    去 claim 它们**——它需要从 `pending` 队列开始挑。本函数让所有"在跑"的孤儿
    立即回到 pending 队列，避免 180s 真空期。
    """
    sql = (
        "UPDATE tasks SET status = 'pending', heartbeat_at = NULL, "
        "worker_id = NULL "
        "WHERE status IN ('claimed','running','fetching')"
    )
    args: List[Any] = []
    if job_id is not None:
        sql += " AND job_id = ?"
        args.append(job_id)
    with _txn() as conn:
        cursor = conn.execute(sql, args)
        return cursor.rowcount or 0


def list_running_jobs() -> List[Dict[str, Any]]:
    """列出 ``status='running'`` 的所有 job（服务启动恢复用）。"""
    rows = _db().execute(
        "SELECT * FROM jobs WHERE status = 'running' "
        "ORDER BY created_at",
    ).fetchall()
    return [dict(r) for r in rows]


def is_job_cancelled(job_id: str) -> bool:
    """worker_loop 用：检查 job 是否被取消（早退）。"""
    row = _db().execute(
        "SELECT status FROM jobs WHERE job_id = ?", (job_id,)
    ).fetchone()
    return bool(row and row["status"] == "cancelled")


# ───────────────── runs（审计） ─────────────────

def record_run_start(*, run_id: str, task_id: int, job_id: str,
                     username: str, dataset_id: Optional[str]) -> None:
    with _txn() as conn:
        conn.execute(
            """INSERT OR REPLACE INTO runs
               (run_id, task_id, job_id, username, started_at, status, dataset_id)
               VALUES (?, ?, ?, ?, ?, 'RUNNING', ?)""",
            (run_id, task_id, job_id, username, _utc_now_iso(), dataset_id),
        )


def record_run_end(*, run_id: str, status: str, items_count: int,
                   cost_usd: float, error: Optional[str] = None) -> None:
    with _txn() as conn:
        conn.execute(
            """UPDATE runs SET ended_at = ?, status = ?, items_count = ?,
                               cost_usd = ?, error = ?
               WHERE run_id = ?""",
            (_utc_now_iso(), status, items_count, cost_usd,
             (error or "")[:2000], run_id),
        )


def list_runs(job_id: str, *, limit: int = 0) -> List[Dict[str, Any]]:
    sql = "SELECT * FROM runs WHERE job_id = ? ORDER BY started_at DESC"
    if limit > 0:
        sql += f" LIMIT {int(limit)}"
    rows = _db().execute(sql, (job_id,)).fetchall()
    return [dict(r) for r in rows]


# ───────────────── 辅助：导出对账 ─────────────────

def export_summary(job_id: str) -> Dict[str, Any]:
    """完整对账信息（用于报表 / 通知）。"""
    job = get_job(job_id)
    if not job:
        return {"error": f"job {job_id} not found"}
    progress = job_progress(job_id)
    failed = list_tasks(job_id, status="failed")
    dead = list_tasks(job_id, status="dead")
    return {
        "job": job,
        "progress": progress,
        "failed_count": len(failed),
        "dead_count": len(dead),
        "failed_samples": failed[:10],
        "dead_samples": dead[:10],
    }


__all__ = [
    "DEFAULT_DATA_ROOT", "DEFAULT_MAX_ATTEMPTS", "RETRY_BACKOFF_BASE_SEC",
    "TERMINAL_STATUSES", "ACTIVE_STATUSES",
    "compute_retry_after", "sanitize_subdir", "compute_subdir",
    "init_state",
    "create_job", "get_job", "list_jobs", "list_running_jobs",
    "update_job_status", "is_job_cancelled",
    "job_progress", "export_summary",
    "check_budget_cap", "get_milestones", "mark_milestone_triggered",
    "set_budget_cap",
    "claim_pending_task", "heartbeat", "attach_run",
    "mark_task_done", "mark_task_failed",
    "get_task", "list_tasks",
    "has_pending_or_active", "reset_running_to_pending",
    "record_run_start", "record_run_end", "list_runs",
]
