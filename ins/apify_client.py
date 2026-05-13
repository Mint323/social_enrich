"""Instagram Apify 客户端 — 已迁移到顶层 ``apify_runner``。

本模块保留为兼容性 re-export，旧 import 路径（``from ins.apify_client import ...``）
仍可用。
"""

from apify_runner import (  # noqa: F401
    aclose,
    run_actor,
    set_metrics_hook,
    utcnow_iso,
)

__all__ = ["run_actor", "set_metrics_hook", "utcnow_iso", "aclose"]
