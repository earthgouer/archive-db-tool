# 压测报告（M7）

环境：WSL Linux x86_64 / Go 1.26.0 / 本机 MySQL 8.0.46（127.0.0.1:3307，与归档进程同机）

数据集：`orders_big` 单月 1,000,000 行（2025-02），6 列，含 decimal/datetime/varchar/blob/可空列。

| 场景 | 配置 | 耗时 | 吞吐 | 峰值 RSS | 输出 |
|---|---|---|---|---|---|
| 限速 50k 行/s | rows_per_sec=50000, mb_per_sec=64 | 20.04 s | 49.9k 行/s | 187 MiB | 1 个 part，8.9 MB |
| 不限速 | rows_per_sec=500000, mb_per_sec=512 | 2.04 s | 489k 行/s | 153 MiB | 1 个 part，8.9 MB |

补充观察：

- 20 万行/月（orders 测试集）：不限速导出约 0.5 s，校验 count_range 约 30 ms。
- 校验 100 万行 count_range（含源端 COUNT + null 统计 + 边界）：约 0.46 s。
- 内存与 `batch_rows` 相关：5000 行分批时 RSS 稳定在 150–190 MiB，未随总行数增长。
- 输出压缩比约 1:1.4（源端行宽约 70 B → parquet 约 9 B/行，ZSTD）。

注意：同机本地库、全内存缓冲，数字偏乐观；生产环境应受网络与源库 IO 限制。
真正的大表（1 亿行）未在本环境验证。
