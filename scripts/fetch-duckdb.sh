#!/usr/bin/env bash
# 获取 DuckDB CLI，解出二进制到 third_party/duckdb/duckdb
# 依次尝试 DUCKDB_INDEX（默认清华镜像）与官方 PyPI，任意一个成功即可。
set -euo pipefail
cd "$(dirname "$0")/.."

DEST="third_party/duckdb"
BIN="$DEST/duckdb"
if [ -x "$BIN" ]; then
  echo "已存在 $BIN（$("$BIN" --version)）"
  exit 0
fi

mkdir -p "$DEST"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

fetch_from() {
  local index="$1"
  local origin rel url
  origin="$(echo "$index" | sed -E 's#^(https?://[^/]+).*#\1#')"
  echo "尝试索引 $index"
  curl -sSf -m 120 "$index" -o "$TMP/index.html" || return 1
  rel="$(grep -oE 'href="[^"]*duckdb_cli-[0-9][^"]*manylinux[^"]*x86_64\.whl[^"]*"' "$TMP/index.html" \
    | tail -1 | sed 's/^href="//; s/"$//')"
  if [ -z "$rel" ]; then
    echo "索引里没有 manylinux x86_64 wheel"
    return 1
  fi
  case "$rel" in
    http*)   url="$rel" ;;
    ../../*) url="$origin/${rel#../../}" ;;
    /*)      url="$origin$rel" ;;
    *)       url="$index$rel" ;;
  esac
  echo "下载 $url"
  curl -sSf -m 300 -o "$TMP/duckdb_cli.whl" "$url" || return 1
  unzip -o -j "$TMP/duckdb_cli.whl" duckdb_cli/duckdb -d "$DEST" >/dev/null
  chmod +x "$BIN"
  "$BIN" --version
}

for idx in "${DUCKDB_INDEX:-https://pypi.tuna.tsinghua.edu.cn/simple/duckdb-cli/}" \
           "https://pypi.org/simple/duckdb-cli/"; do
  if fetch_from "$idx"; then
    exit 0
  fi
done

echo "所有索引均失败；可用 DUCKDB_INDEX 指定可用源" >&2
exit 1
