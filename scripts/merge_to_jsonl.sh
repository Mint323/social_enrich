#!/usr/bin/env bash
# merge_to_jsonl.sh — 把所有 <username>.ndjson.gz 解压成 .jsonl。
#
# 两种模式：
#   per-user    每个 username 独立一个 .jsonl 文件（推荐做单 V dedupe / 抽样）
#   single      所有用户合并成一个大 .jsonl 文件（推荐做全局去重 / pandas 一次读）
#
# 用法：
#   bash scripts/merge_to_jsonl.sh per-user
#   bash scripts/merge_to_jsonl.sh single
#   bash scripts/merge_to_jsonl.sh single   /data/wx_share/x_followers   /data/wx_share/x_followers/all_followers.jsonl
#
# why 不直接改流水线为 .jsonl：
#   - 11 GB vs 133 GB，在线流水线 IO/磁盘大幅省
#   - .ndjson.gz 是流式 append + atomic rename，在线安全
#   - 跑完后再展开是只读操作，磁盘空间充足时一次解压完事
set -e
MODE="${1:-per-user}"
SRC_DIR="${2:-/data/wx_share/x_followers}"
OUT="${3:-}"

if [ ! -d "$SRC_DIR" ]; then
  echo "[ERR] source dir not found: $SRC_DIR"; exit 1
fi

cd "$SRC_DIR"
GZ_FILES=( *.ndjson.gz )
if [ ${#GZ_FILES[@]} -eq 0 ] || [ ! -f "${GZ_FILES[0]}" ]; then
  echo "[ERR] no *.ndjson.gz under $SRC_DIR"; exit 1
fi

case "$MODE" in
  per-user)
    OUT_DIR="${OUT:-$SRC_DIR/_jsonl}"
    mkdir -p "$OUT_DIR"
    echo "[per-user] decompressing ${#GZ_FILES[@]} files to $OUT_DIR/"
    n=0
    for gz in "${GZ_FILES[@]}"; do
      base="${gz%.ndjson.gz}"
      out="$OUT_DIR/$base.jsonl"
      # 已有则跳过（断点续做）
      if [ -f "$out" ] && [ "$out" -nt "$gz" ]; then
        continue
      fi
      zcat "$gz" > "$out.tmp" && mv "$out.tmp" "$out"
      n=$((n+1))
      if [ $((n % 50)) -eq 0 ]; then
        echo "  done $n / ${#GZ_FILES[@]}"
      fi
    done
    echo "[done] $n new files written under $OUT_DIR/"
    du -sh "$OUT_DIR/"
    ;;

  single)
    OUT_FILE="${OUT:-$SRC_DIR/all_followers.jsonl}"
    echo "[single] merging ${#GZ_FILES[@]} files → $OUT_FILE"
    : > "$OUT_FILE.tmp"
    n=0
    for gz in "${GZ_FILES[@]}"; do
      zcat "$gz" >> "$OUT_FILE.tmp"
      n=$((n+1))
      if [ $((n % 50)) -eq 0 ]; then
        echo "  done $n / ${#GZ_FILES[@]}"
      fi
    done
    mv "$OUT_FILE.tmp" "$OUT_FILE"
    echo "[done] merged $n files → $OUT_FILE"
    wc -l "$OUT_FILE"
    du -sh "$OUT_FILE"
    ;;

  *)
    echo "Usage: $0 {per-user|single} [src_dir] [out_path]"
    exit 1
    ;;
esac
