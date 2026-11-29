#!/usr/bin/env bash
# 从清华 PyPI 镜像获取 DuckDB CLI，解出二进制到 third_party/duckdb/duckdb
set -euo pipefail
cd "$(dirname "$0")/.."

DEST="third_party/duckdb"
BIN="$DEST/duckdb"
if [ -x "$BIN" ]; then
  echo "已存在 $BIN（$("$BIN" --version)）"
  exit 0
fi

INDEX="${DUCKDB_INDEX:-https://pypi.tuna.tsinghua.edu.cn/simple/duckdb-cli/}"
mkdir -p "$DEST"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

curl -sSf -m 120 "$INDEX" -o "$TMP/index.html"
REL="$(grep -oE 'href="[^"]*duckdb_cli-[0-9][^"]*manylinux[^"]*x86_64\.whl[^"]*"' "$TMP/index.html" \
  | tail -1 | sed 's/^href="//; s/"$//')"
if [ -z "$REL" ]; then
  echo "未在索引里找到 manylinux x86_64 wheel: $INDEX" >&2
  exit 1
fi

case "$REL" in
  http*)    URL="$REL" ;;
  ../../*)  URL="https://pypi.tuna.tsinghua.edu.cn/${REL#../../}" ;;
  *)        URL="$INDEX$REL" ;;
esac

echo "下载 $URL"
curl -sSf -m 300 -o "$TMP/duckdb_cli.whl" "$URL"
unzip -o -j "$TMP/duckdb_cli.whl" duckdb_cli/duckdb -d "$DEST" >/dev/null
chmod +x "$BIN"
"$BIN" --version
