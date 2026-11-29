#!/usr/bin/env bash
# 生成固定的 MongoDB 集成测试数据（app_logs：2024-12 ~ 2025-02，每月 10000 条）。
set -euo pipefail
cd "$(dirname "$0")/.."
exec go run ./test/gen_mongo_data
