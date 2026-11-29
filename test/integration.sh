#!/usr/bin/env bash
# 用 docker compose 起 MySQL/Mongo，生成数据并跑一遍导出+校验的集成验收。
# 用法：bash test/integration.sh
set -euo pipefail
cd "$(dirname "$0")/.."
export PATH="${PATH}:/usr/local/go/bin"
export GOTOOLCHAIN="${GOTOOLCHAIN:-go1.26.0}"

docker compose -f test/docker-compose.yml up -d
echo "等待 MySQL ..."
for _ in $(seq 1 90); do
  MYSQL_PWD=root mysql --protocol=tcp -h127.0.0.1 -P3307 -uroot -e "SELECT 1" >/dev/null 2>&1 && break
  sleep 2
done
MYSQL_PWD=root mysql --protocol=tcp -h127.0.0.1 -P3307 -uroot -e "SELECT 1" >/dev/null

bash test/gen_mysql_data.sh
bash test/gen_mongo_data.sh
make build

rm -rf out state logs
./archive doctor --config test/config.m1.yaml
./archive export --month 2025-01 --config test/config.m1.yaml
./archive verify --month 2025-01 --level count_range --config test/config.m1.yaml

./archive doctor --config test/config.m3.yaml
./archive export --month 2025-01 --config test/config.m3.yaml
./archive verify --month 2025-01 --level count_range --config test/config.m3.yaml

./archive manifest --list --config test/config.m1.yaml
echo "integration OK"
