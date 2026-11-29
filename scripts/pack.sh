#!/usr/bin/env bash
# 打包交付物：二进制 + 示例配置 + README + 脚本 + DuckDB CLI
set -euo pipefail
cd "$(dirname "$0")/.."

VERSION="$(git describe --tags --always --dirty 2>/dev/null || echo dev)"
OUT="dist/archive-${VERSION}-linux-amd64"
rm -rf "$OUT"
mkdir -p "$OUT"

make linux-amd64
cp dist/archive-linux-amd64 "$OUT/archive"
cp config/config.example.yaml "$OUT/config.example.yaml"
cp README.md "$OUT/README.md"
mkdir -p "$OUT/scripts"
cp scripts/archive.service scripts/crontab.example scripts/fetch-duckdb.sh "$OUT/scripts/"

# 随包分发 DuckDB CLI（views/query 需要）
if [ ! -x third_party/duckdb/duckdb ]; then
  bash scripts/fetch-duckdb.sh
fi
mkdir -p "$OUT/query"
cp third_party/duckdb/duckdb "$OUT/query/duckdb"
chmod +x "$OUT/query/duckdb"

tar -C dist -czf "${OUT}.tar.gz" "$(basename "$OUT")"
echo "已生成 ${OUT}.tar.gz（含 query/duckdb）"
