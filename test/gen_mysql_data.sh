#!/usr/bin/env bash
# 生成固定的 MySQL 测试数据（可重复执行，先删后建）。
# 用法：
#   bash test/gen_mysql_data.sh              # 生成 2024-11 ~ 2025-03 的 orders
#   GEN_BIG=1 bash test/gen_mysql_data.sh    # 额外生成 100 万行的 orders_big（压测用）
set -euo pipefail

HOST="${MYSQL_HOST:-127.0.0.1}"
PORT="${MYSQL_PORT:-3307}"
USER="${MYSQL_USER:-root}"
PASS="${MYSQL_PASSWORD:-root}"
DB="${MYSQL_DATABASE:-appdb}"

mysql_cli() {
  MYSQL_PWD="$PASS" mysql -h"$HOST" -P"$PORT" -u"$USER" --default-character-set=utf8mb4 "$@"
}

echo "等待 MySQL ${HOST}:${PORT} ..."
for _ in $(seq 1 60); do
  if mysql_cli -e "SELECT 1" >/dev/null 2>&1; then
    break
  fi
  sleep 1
done
mysql_cli -e "SELECT 1" >/dev/null

echo "重建表结构 ..."
mysql_cli "$DB" <<'SQL'
DROP TABLE IF EXISTS orders;
CREATE TABLE orders (
  id BIGINT NOT NULL AUTO_INCREMENT,
  name VARCHAR(64) NULL,
  amount DECIMAL(18,2) NOT NULL,
  created_at DATETIME NOT NULL,
  note VARCHAR(255) NOT NULL,
  payload BLOB NULL,
  PRIMARY KEY (id),
  KEY idx_created_at (created_at),
  KEY idx_created_id (created_at, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

DROP TABLE IF EXISTS seq;
CREATE TABLE seq (n INT NOT NULL PRIMARY KEY);
DROP TABLE IF EXISTS digits;
CREATE TABLE digits (d INT NOT NULL);
INSERT INTO digits (d) VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9);
INSERT INTO seq (n)
SELECT a.d + b.d*10 + c.d*100 + d.d*1000 + e.d*10000
FROM digits a, digits b, digits c, digits d, digits e;
SQL

echo "写入 5 个月 × 20000 行 ..."
index=0
for month in 2024-11 2024-12 2025-01 2025-02 2025-03; do
  index=$((index + 1))
  mysql_cli "$DB" <<SQL
INSERT INTO orders (name, amount, created_at, note, payload)
SELECT
  IF(n % 200 = 0, NULL, CONCAT('user-', LPAD(n, 6, '0'))),
  ROUND(RAND(${index} * 1000) * 10000, 2),
  TIMESTAMP('${month}-01 00:00:00') + INTERVAL (n % 28) DAY + INTERVAL (n % 86400) SECOND,
  CONCAT('note-', n),
  IF(n % 500 = 0, NULL, UNHEX(SHA2(CONCAT('payload-', n), 256)))
FROM seq WHERE n < 20000;
SQL
done

echo "orders 行数："
mysql_cli "$DB" -N -e "SELECT COUNT(*) FROM orders"

if [ "${GEN_BIG:-0}" = "1" ]; then
  echo "生成 orders_big（100 万行，2025-02）..."
  mysql_cli "$DB" <<'SQL'
DROP TABLE IF EXISTS orders_big;
CREATE TABLE orders_big LIKE orders;
INSERT INTO orders_big (name, amount, created_at, note, payload)
SELECT
  IF(s.n % 200 = 0, NULL, CONCAT('big-', LPAD(s.n, 7, '0'))),
  ROUND(RAND(7) * 10000, 2),
  TIMESTAMP('2025-02-01 00:00:00') + INTERVAL (s.n % 28) DAY + INTERVAL (s.n % 86400) SECOND,
  CONCAT('note-', s.n),
  NULL
FROM (
  SELECT a.n + b.d * 100000 AS n
  FROM seq a
  JOIN digits b ON 1=1
) s
WHERE s.n < 1000000;
SQL
  mysql_cli "$DB" -N -e "SELECT COUNT(*) FROM orders_big"
fi

echo "完成。"
