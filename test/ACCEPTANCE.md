# 交付验收清单（28 条）

图例：✅ 已在本环境实测通过；⚠️ 未执行/受限；📄 由单测覆盖。

| # | 项目 | 结果 | 证据 |
|---|---|---|---|
| 1 | `make verify` 全绿、`gofmt -l .` 无输出 | ✅ | gofmt/vet/test 全部通过 |
| 2 | `make linux-amd64` 为静态链接 | ✅ | `ldd` 报 not a dynamic executable |
| 3 | 离线 `GOFLAGS=-mod=vendor` 构建 | ✅ | `make vendor`（17 MB）后 `GOFLAGS=-mod=vendor GOPROXY=off make linux-amd64` 通过 |
| 4 | 直接依赖符合规格书 | ✅ | mysql/parquet-go/mongo-driver/yaml/x-time/cron；x/sys 为间接 |
| 5 | internal 无 os.Exit / panic / 裸 time.Now | ✅ | grep 检查通过（clock 包除外） |
| 6 | 写文件均为 .tmp + rename | ✅ | sink/schema/checkpoint/manifest/audit 均实现 |
| 7 | archived_rows 来自 footer | ✅ | Close 后重开文件读 NumRows 并与写入计数比对 |
| 8 | SQL 值全部参数化、标识符加引号 | ✅ | 值用 ?；表/列名 quoteIdent |
| 9 | partition 6 条必测用例 | ✅ | prev/fire_time/跨年/区间/时区/微秒一致性 |
| 10 | sink 列顺序错位用例 | ✅ | parquet.Group 字典序，数据落位正确 |
| 11 | config 未知字段/env 缺失/where 注入 | ✅ | 单测全部返回 error |
| 12 | verify 行数/边界/null 差异命中正确 Kind | ✅ | 8 个 fixture 用例 |
| 13 | purge 四道闸门单测 | ✅ | 未校验/过旧/近期/sha/账不平/权限 全拒绝 |
| 14 | 闸门 3 使用记录的 month/fire_time | ✅ | `WindowOf` 单测：now 变化不影响窗口 |
| 15 | MySQL 导出 footer == 源端 COUNT | ✅ | 5 个月各 20000 行一致 |
| 16 | 重复导出 sha256 不变（幂等） | ✅ | 2025-01 前后 sha 相同 |
| 17 | kill -9 后仅剩 .tmp；--resume 后行数一致且无重复 | ✅ | 100 万行中断续传：1,000,000 行、unique_id=1,000,000、dups=0 |
| 18 | count / count_range / checksum 三档 | ✅ | 20000 行；篡改 name=NULL 行 → exit 2 |
| 19 | plan 输出预估行数/字节/索引判定 | ✅ | 20000 行 / 2.1 MiB / index=ok |
| 20 | manifest 追加覆盖、--list | ✅ | 同月多次 run 取最后一条 |
| 21 | manifest --snapshot / --rebuild | ✅ | 生成 manifest.parquet；目录重建出 1 条记录 |
| 22 | compact 行数守恒 | ✅ | 11 个分片 → 1 个，1,000,000 行不变，verify 通过 |
| 23 | purge --plan 不删除任何行 | ✅ | BEFORE=20000 DELETED=0，源端仍 20000 |
| 24 | 非 TTY 无 --yes → 7；--force 缺 reason → 7 | ✅ | 两条命令均退出 7 |
| 25 | min_month_age 拒绝当月/上月 | ✅ | 2026-10 在 2026-11 清理 → exit 7 |
| 26 | purge 成功：源端清空、manifest PURGED、sha 不变、审计落盘 | ✅ | 20000→0；purge.jsonl 有记录；parquet sha 未变 |
| 27 | serve 补跑/定时/status/stop | ✅ | MISFIRED 以计划时刻补跑；每分钟任务 OK；stop 清理 pid |
| 28 | 打包 tar 可在干净机器运行 | ✅ | tar 解压到 /tmp 后 `version`/`doctor` 正常 |

补充验证（镜像从国内源获取）：

- **MongoDB 7.0.48**（TUNA apt 镜像的 mongodb-org-server deb，端口 27018）：
  `export --month 2025-01` 导出 10000 条；`verify count_range` 通过；
  `amount`（Decimal128）为字符串 `"100.00"`；`meta`/`tags` 为 JSON string；
  运行期未知字段 `late_field` 进入 `_extras`（JSON），null 统计与源端一致。
- **DuckDB 2.0.1**（TUNA PyPI 的 duckdb_cli wheel 内二进制）：`views` 成功构建 catalog，
  `query --sql "select level,count(*) ..."` 返回 info/warn/error 各约 3333 条。
- **Mongo purge**（archive_ro 只读 / archive_rw 读写两个账号）：
  `--plan` 不删；真实删除 10000 条 → 源端 COUNT=0、manifest PURGED、parquet sha256 不变、purge.jsonl 有记录；
  把归档账号换成 archive_rw 后闸门 4 正确拦截（exit 7）。
- **MySQL 单账号模式**（`test/config.m6-single.yaml`，`require_readonly_archive: false`，清理账号留空复用归档账号）：
  doctor 报 `归档账号可 DELETE（单账号模式）` 与 `清理账号连接成功（复用归档账号）`；
  export 500 行 → verify VERIFIED → purge 删除 500 行、STATUS=PURGED，源端该范围归零、同月其余 19500 行不受影响，
  闸门 4 输出 WARN。

- **交付包内含 DuckDB**：tar 解压后 `query/duckdb` 可执行（v2.0.1），views/query 开箱可用；
  无归档文件时 views 会跳过对应表并正常退出。
- **compose 环境**（MySQL 8.0 + Mongo 7 容器）：doctor/export/verify 在两种源上全部通过。
- **导出快照上界**：100 万行导出过程中插入 1 行，归档仍为 1,000,000（source 变 1,000,001），
  `key_bound=1000000`，verify 用上界对账通过。
- **哈希分层抽样**：单测确认 200 行里抽 20 行会覆盖到后段主键，不再只取前 N 行。
- **webhook 告警**：verify 退出 7 时本地 HTTP 服务收到 `{"command":"verify","exit_code":7,...}`。
- **早于 N 个月 + 行数阈值**（`test/config.m8.yaml`）：
  `before_months=3` 覆盖 2024-11 ~ 2026-07；阈值 25000 时全部 SKIPPED；
  阈值 1000 时导出有数据的 3 个月并自动 VERIFIED；同日第二次 `serve --once` 导出 0 次。

- **运维增强**：
  - `run_window` 对调度任务生效：窗口外 job 记 SKIPPED（实测 10:46 触发被跳过）；
  - 日志按天轮转为 `logs/archive-YYYYMMDD.log`；
  - `manifest --compact` 实测 3 条 → 1 条；
  - `zero_date_as_null` 单测：零日期转 NULL，未开启时仍报错；
  - Mongo `keep_unknown_fields=false` 时导出走投影，导出+校验通过；
  - `prefer_replica` 已实现（延迟最小的从库优先），无真实从库，仅验证了回退主库路径。

仍未覆盖：
- 1 亿行压测未执行，1 百万行实测见 `docs/PERF.md`。
- `max_parallel_parts` 并行分片未实现（当前串行，需先设计分片键策略）。
- 磁盘预检（退出码 6）已实现，未构造满盘环境实测。
