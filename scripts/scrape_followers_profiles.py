#!/usr/bin/env python3
"""抓取 X 用户的粉丝列表，结果以单个 JSON 文件落盘。

输入：
  - X 用户主页 URL（如 https://x.com/Oaktree）或裸 username
  - 粉丝数量上限（默认 20000）

行为：
  - 从 URL 中解析出 username
  - 调 POST {BASE}/api/x/followers，body = {"username": "<u>", "max_count": N}
  - 将接口返回的 JSON 原样落盘到一个文件

输出：
  - 默认文件：./data/<username>_followers_<N>_<YYYYMMDD_HHMMSS>.json
  - 可通过 -o 指定任意路径

Usage:
  python scrape_followers_profiles.py https://x.com/Oaktree
  python scrape_followers_profiles.py https://x.com/Oaktree -n 20000
  python scrape_followers_profiles.py Oaktree -n 5000 -o ./out/oaktree.json
  python scrape_followers_profiles.py https://x.com/Oaktree \
         --base http://localhost:22222 --api-key "$SOCIAL_ENRICH_API_KEY"
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from datetime import datetime
from pathlib import Path
from urllib.parse import urlparse

import httpx

DEFAULT_BASE = os.getenv("SOCIAL_ENRICH_BASE", "http://localhost:22222")
DEFAULT_API_KEY = os.getenv("SOCIAL_ENRICH_API_KEY", "")
DEFAULT_COUNT = 20000
REQUEST_TIMEOUT = float(os.getenv("SOCIAL_ENRICH_TIMEOUT", "7200"))  # 2h

# X 允许 1-15 位 [A-Za-z0-9_]
_USERNAME_RE = re.compile(r"^[A-Za-z0-9_]{1,15}$")


def _log(msg: str) -> None:
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def parse_username(target: str) -> str:
    """URL / @user / bare username → username。非法输入抛异常。"""
    s = (target or "").strip()
    if not s:
        raise ValueError("empty input")
    if s.startswith("@"):
        s = s[1:]
    if "://" in s or s.startswith("x.com") or s.startswith("twitter.com"):
        if "://" not in s:
            s = "https://" + s
        parsed = urlparse(s)
        parts = [p for p in parsed.path.split("/") if p]
        if not parts:
            raise ValueError(f"cannot extract username from URL: {target}")
        s = parts[0]
    if not _USERNAME_RE.match(s):
        raise ValueError(
            f"invalid X username {s!r} (1-15 chars of [A-Za-z0-9_])"
        )
    return s


def fetch_followers(base: str, api_key: str, username: str, max_count: int) -> dict:
    headers = {"Content-Type": "application/json"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    url = base.rstrip("/") + "/api/x/followers"
    payload = {"username": username, "max_count": max_count}
    _log(f"POST {url}  body={payload}  timeout={REQUEST_TIMEOUT}s")
    t0 = time.monotonic()
    with httpx.Client(timeout=REQUEST_TIMEOUT) as client:
        resp = client.post(url, json=payload, headers=headers)
    elapsed = time.monotonic() - t0
    _log(f"HTTP {resp.status_code}  {len(resp.content)/1024:.1f} KiB  {elapsed:.1f}s")
    resp.raise_for_status()
    return resp.json()


def count_items(data: dict | list) -> int:
    if isinstance(data, list):
        return len(data)
    if isinstance(data, dict):
        for key in ("followers", "results", "items", "data"):
            v = data.get(key)
            if isinstance(v, list):
                return len(v)
    return 0


def main() -> None:
    p = argparse.ArgumentParser(
        description=__doc__.splitlines()[0],
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("target", nargs="?", default="https://x.com/Oaktree",
                   help="X 主页 URL 或 username，默认 https://x.com/Oaktree")
    p.add_argument("-n", "--count", type=int, default=DEFAULT_COUNT,
                   help=f"最大粉丝数，默认 {DEFAULT_COUNT}")
    p.add_argument("-o", "--out", default=None,
                   help="输出 JSON 路径（默认 ./data/<user>_followers_<N>_<ts>.json）")
    p.add_argument("--base", default=DEFAULT_BASE,
                   help=f"服务地址，默认 {DEFAULT_BASE}")
    p.add_argument("--api-key", default=DEFAULT_API_KEY,
                   help="Bearer token（SOCIAL_ENRICH_API_KEY）")
    args = p.parse_args()

    try:
        username = parse_username(args.target)
    except ValueError as e:
        _log(f"参数错误: {e}")
        sys.exit(2)
    _log(f"target: {args.target}  →  username: {username}  count: {args.count}")

    if args.out:
        out_path = Path(args.out).expanduser().resolve()
    else:
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        out_path = (
            Path(__file__).resolve().parent
            / "data" / f"{username}_followers_{args.count}_{ts}.json"
        )
    out_path.parent.mkdir(parents=True, exist_ok=True)

    try:
        data = fetch_followers(args.base, args.api_key, username, args.count)
    except httpx.HTTPStatusError as e:
        _log(f"HTTP {e.response.status_code}: {e.response.text[:500]}")
        sys.exit(3)
    except httpx.HTTPError as e:
        _log(f"请求失败: {e}")
        sys.exit(4)

    tmp = out_path.with_suffix(out_path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    tmp.replace(out_path)

    size_mb = out_path.stat().st_size / 1024 / 1024
    n = count_items(data)
    _log(f"saved → {out_path}  ({size_mb:.2f} MiB, items={n})")


if __name__ == "__main__":
    main()
