"""共享小工具——避免在多个子包内重复定义。

任何子包都可以 ``from _utils import utcnow_iso, clean_username, redact_token``
（依赖 server.py 把项目根目录加到 ``sys.path``）。
"""

from __future__ import annotations

import asyncio
import logging
import re
import time
from datetime import datetime, timezone
from typing import Iterable, List

logger = logging.getLogger("social_enrich")


def utcnow_iso() -> str:
    """ISO8601 UTC 时间戳（带 +00:00）。"""
    return datetime.now(timezone.utc).isoformat()


_TOKEN_RE = re.compile(r"token=[^&\s\"']+", re.IGNORECASE)


def redact_token(text: str) -> str:
    """把日志/异常里出现的 ``token=xxx`` 替换为 ``token=***``。"""
    if not text:
        return text
    return _TOKEN_RE.sub("token=***", text)


_USERNAME_RE = re.compile(r"^[a-zA-Z0-9._-]+$")
MAX_USERNAME_LEN = 64


def clean_username(value: object) -> str:
    """统一清洗用户名：strip + 去掉前缀 ``@``，校验长度和字符集。非法 → 空串。"""
    if not isinstance(value, str):
        return ""
    cleaned = value.replace("@", "").strip()
    if not cleaned or len(cleaned) > MAX_USERNAME_LEN:
        return ""
    if not _USERNAME_RE.match(cleaned):
        return ""
    return cleaned


def clean_username_list(values: Iterable[object]) -> List[str]:
    """批量清洗 + 去空。"""
    return [u for u in (clean_username(v) for v in values) if u]


class AdaptiveConcurrency:
    """根据 429 比例自动调整并发数的信号量包装器。"""

    def __init__(
        self,
        initial: int,
        *,
        name: str = "",
        min_conc: int = 1,
        max_conc: int = 200,
        window_size: float = 30.0,
        threshold: float = 0.1,
        growth_factor: float = 1.2,
    ):
        self.name = name
        self.current = initial
        self.min_conc = min_conc
        self.max_conc = max_conc
        self._semaphore = asyncio.Semaphore(initial)
        self._429_count = 0
        self._success_count = 0
        self._window_start = time.monotonic()
        self._window_size = window_size
        self._threshold = threshold
        self._growth = growth_factor

    async def acquire(self):
        await self._semaphore.acquire()

    def release(self):
        self._semaphore.release()

    def report_429(self):
        self._429_count += 1
        self._maybe_adjust()

    def report_success(self):
        self._success_count += 1
        self._maybe_adjust()

    def _maybe_adjust(self):
        elapsed = time.monotonic() - self._window_start
        if elapsed < self._window_size:
            return
        total = self._429_count + self._success_count
        if total == 0:
            self._reset_window()
            return
        ratio = self._429_count / total
        if ratio > self._threshold:
            new = max(self.min_conc, self.current // 2)
        elif ratio == 0 and total > 20:
            new = min(self.max_conc, int(self.current * self._growth))
        else:
            new = self.current
        if new != self.current:
            prefix = f"{self.name} " if self.name else ""
            logger.info(
                "%sconcurrency adjusted: %d → %d (429_ratio=%.2f, total=%d)",
                prefix, self.current, new, ratio, total,
            )
            delta = new - self.current
            if delta > 0:
                for _ in range(delta):
                    self._semaphore.release()
            self.current = new
        self._reset_window()

    def _reset_window(self):
        self._429_count = 0
        self._success_count = 0
        self._window_start = time.monotonic()
