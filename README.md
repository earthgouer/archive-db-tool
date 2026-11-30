# archive — DuckDB/Parquet 数据归档工具

把 MySQL / MongoDB 的历史分区按月导出为 Parquet，写入 manifest，校验后按需清理源端。
实现依据：`duckdb-archive-实施规格书-v1.0.md`（设计细节以规格书为准）。

> ⚠️ **purge 不可回滚，v1 不提供 restore。**
> 删除前必须确认 Parquet 已生成且校验通过；建议先在一张非关键表上演练。

两类读者，按需跳转：

- **使用者（部署/运维）** → 从「一、使用」开始，不需要 Go 环境，用交付包即可。
- **开发者（构建/改代码）** → 直接看「二、开发」。

---

# 一、使用（部署与运维）

## 1. 获取程序

交付包 `dist/archive-<ver>-linux-amd64.tar.gz` 解压即用，内含 `archive` 与 `query/duckdb`。
静态链接（`CGO_ENABLED=0`），无需安装运行时依赖。

```bash
tar xzf archive-<ver>-linux-amd64.tar.gz
cd archive-<ver>-linux-amd64
./archive version
```

## 2. 快速开始

```bash
cp config/config.example.yaml config.yaml   # 改成自己的库
./archive doctor --config config.yaml       # 配置 + 目录 + 连通性 + 索引 + 权限
./archive plan   --month 2025-01 --config config.yaml
./archive export --month 2025-01 --config config.yaml
./archive verify --month 2025-01 --level count_range --config config.yaml
./archive purge  --month 2025-01 --plan --yes --config config.yaml   # 只过闸门，不删
```

## 3. 配置要点

- 相对路径（`out_dir`/`state_dir`/`log_dir`）相对**配置文件所在目录**解析。
- `${ENV:NAME}` 必须存在；`${ENV:NAME:-默认值}` 缺失时用默认值。
- 拼错的字段直接启动失败（KnownFields），不会被静默忽略。
- `tables[].partition` 只支持按月；`cursor` 只支持 keyset（1–2 列唯一键）。
- 时间语义：DATETIME/TIMESTAMP 按 `timezone` 解释后存 UTC epoch micros。
- 归档账号需要 `SELECT`；清理账号需要 `DELETE`，单账号部署可复用归档账号（见第 4 节）。

## 4. 账号模式（purge 的前提）

默认双账号：归档只读、清理读写，互不越界（闸门 4 会验证归档账号不能 `DELETE`）。

只有一个读写账号时，改成单账号模式：

```yaml
purge:
  enabled: true
  require_readonly_archive: false   # 允许归档与清理共用同一账号

sources:
  main:
    type: mysql
    host: 127.0.0.1
    user: archive
    password: ${ENV:MYSQL_PASSWORD}
    database: appdb
    purge:
      enabled: true                 # host/port/user/password 留空 = 复用上面的归档账号
```

- Mongo 的 `purge.user` 留空表示沿用 `uri` 里的账号。
- 单账号模式会记 WARN，并在 `state/purge.jsonl` 写入 `account_mode: "single"`。
- `doctor` 会按当前模式检查归档账号的 DELETE 能力，并验证清理账号能连通。

## 5. 命令速查

| 命令 | 作用 |
|---|---|
| `doctor` | 配置/目录/连通性/索引/DELETE 权限检查 |
| `plan` | 只查信息：行数、预估字节、索引判定、已有归档状态 |
| `export` | 导出 Parquet + manifest；支持 `--resume`、`--dry-run` |
| `verify` | `count` / `count_range` / `checksum`（按主键哈希分层抽样）；更新状态 |
| `manifest --list/--snapshot/--rebuild/--compact` | 查询、快照、重建、压缩 jsonl |
| `compact --table --month` | 合并小文件，行数必须守恒 |
| `views` | 生成 `query/views.sql`；跳过尚无归档文件的表；有 `query/duckdb` 时构建 catalog |
| `query --sql` | 调 `query/duckdb` 执行 SQL |
| `purge` | 四道闸门 + 分批删除 + 审计（不可回滚） |
| `serve [--daemon/--once]` | 内置调度器，支持补跑（fire_time） |
| `status` / `stop` | 查看/停止常驻进程 |

月份意图三选一：`--month YYYY-MM|prev|current`、`--from --to`、`--missing-only`。
另有 `--before-months N`（见第 9 节）。

## 6. 退出码

0 成功 · 1 未分类 · 2 校验失败 · 3 配置错误 · 4 源端/权限 · 5 锁冲突 ·
6 磁盘不足 · 7 前置条件不满足（含 purge 闸门） · 8 部分失败 · 9 被中断 · 10 未实现

## 7. 目录与状态

```
out/<mysql|mongo>_<source>/<database>/<table>/year=YYYY/month=MM/
    part-0001.parquet  _manifest.json
state/manifest.jsonl       # 追加真源（同 table+month 以最后一条为准）
state/schema/<table>/schema_vN.json
state/checkpoints/         # 断点（成功后删除）
state/purge.jsonl          # 清理审计（含 account_mode）
state/jobs.jsonl           # 调度任务日志
state/scheduler_state.json
```

## 8. 清理（purge）的四道闸门

1. 记录状态必须是 VERIFIED/PURGE_PARTIAL，且校验时间在 `purge.max_verify_age` 内；
2. 每个 parquet 文件可读、sha256 与 manifest 一致；
3. 用记录的 month/fire_time 求窗口并重新 COUNT，必须等于归档行数（`--force` 可降级为告警）；
4. 账号权限边界与配置一致：
   - 双账号模式（`require_readonly_archive: true`，默认）：归档账号执行 `DELETE` 必须被拒绝；
   - 单账号模式（`false`）：归档即清理账号，要求它能 `DELETE`，行为记 WARN。

通过后分批删除：每批校验影响行数，按 `batch_sleep_ms` 休眠，周期性检查从库延迟；
单次超过 `max_rows_per_run` 需要 `--allow-large`。删除后再对账：为空 → PURGED，否则 PURGE_PARTIAL 并告警。

交互要求：TTY 下输入 `purge <table> <month>`；非 TTY 必须 `--yes`。
`--force` 必须同时给 `--reason`，且 `purge.allow_force` 不能为 false。

## 9. 调度器

- 5 段 cron，时区取 `scheduler.timezone`。
- 启动时按 `misfire_policy` 补跑：`run_once` 用**计划触发时刻**作为 FireTime，
  `month: prev` 因此解析到正确月份；`skip` 只记 MISFIRED。
- `on_overlap: skip|queue` 控制重叠执行；`max_concurrent_jobs` 限制并发；`job_timeout` 超时中断。
- `serve --daemon` 写 `state/archive.pid`，日志落 `logs/serve.log`。
- `run_window` 只约束调度触发的任务：窗口外记录 SKIPPED 并跳过，手动执行不受限制。
- 调度补跑在后台执行，不阻塞 cron 启动；退出时等待补跑结束。
- 任务失败（非 0 退出）会走 `notify` 配置发告警。

### 按"早于 N 个月"自动归档（推荐日跑）

每天把 3 个月前的完整月份全部归档，单月少于 100 万行则跳过：

```yaml
tables:
  - name: orders
    table: orders
    partition:
      by: month
      time_column: created_at     # 月份边界就按这一列切
    ...
    min_rows: 1000000             # 可选：单表默认阈值

scheduler:
  enabled: true
  jobs:
    - name: daily-archive-3m
      schedule: "0 2 * * *"
      action: export
      args:
        before_months: 3
        min_rows: 1000000
        table: [orders, order_items]   # 多张表各用各自的 time_column
```

语义：

- **时间列**固定在 `tables[].partition.time_column`，job 里不写；多张表各按各自的列切月。
- **截止月** = 触发时刻往前 N 个月所在的月份；只归档 `Start` 早于该月的完整月份
  （例如 2026-11 触发、N=3 → 归档到 2026-07，不含 2026-08）。
- **起点**：`partition.month_range[0]`；未配置时取源端 `MIN(时间列)` 所在月。
- 已 `VERIFIED`/`PURGED` 的月份自动跳过，所以日跑只处理新进入窗口的月份。
- `min_rows` 按**单月**判断；也可写在 `tables[].min_rows` 作为默认值，
  命令行 `--min-rows` 覆盖任务参数。
- 导出后按 `verify.level` 自动校验，成功即 `VERIFIED`；校验失败退出码 2。
- 导出前按预估占用 ×1.5 检查磁盘，不足直接退出码 6。
- 导出前记录主键上界（`key_bound`），整个扫描固定在该快照内；导出期间新写入的行不会被打包，
  `verify` 也用同一上界对账。没有上界的源会退化为普通扫描（日志 WARN）。
- 没有数据的月份只做一次 COUNT 后跳过，代价很低。

命令行等价用法（先试跑再交给调度器）：

```bash
./archive plan   --before-months 3 --min-rows 1000000 --table orders
./archive export --before-months 3 --min-rows 1000000 --table orders
```

## 10. 告警

`notify.webhook` + `notify.on_codes`（默认 `[2,7,8]`）命中时，export/verify/purge 以及
serve 的任务失败会 POST 一段 JSON：

```json
{"command":"verify","exit_code":7,"time":"2026-11-29T10:42:12+08:00",
 "summary":"orders/2025-04: 没有归档记录","host":"archive-01"}
```

发送失败只打印提示，不改变命令退出码。

## 11. 故障排查

| 现象 | 处理 |
|---|---|
| 退出码 4 且提示没有可用索引 | 给时间列加索引，或确认可全表扫后设 `allow_full_scan: true` |
| 时间戳偏移 | 检查 `timezone`；MySQL 会话时区会被设置为该偏移 |
| 退出码 5 | 已有 export 在跑（`state/archive.lock`） |
| `--resume` 报没有断点 | 先用普通 export 产生断点；断点粒度是分片，重跑当前分片不丢行 |
| purge 提示校验过旧 | 重新 `verify`，或调整 `purge.max_verify_age` |
| purge 提示账号可以 DELETE | 默认要求归档账号只读；单账号部署把 `require_readonly_archive` 设为 false |
| doctor 报 purge 账号连不上 | 检查 `sources.*.purge` 的账号密码；留空表示复用归档账号 |

## 12. 已知限制（使用视角）

- Mongo 的 `checksum` 抽样档暂不支持（count/count_range 可用）；Mongo purge 仅支持 ObjectID `_id`。
- 导出断点按分片粒度恢复：parquet 不能追加写，崩溃后重跑当前分片（不会重复或丢行）。
- 视图使用 `union_by_name = true`，加列后旧月份缺列会以 NULL 补齐；但删列/改类型仍需人工处理。
- v1 无 restore；purge 前请自行保留 Parquet 副本。
- 导出为串行单进程，`max_parallel_parts` 尚未实现；超大表按单表吞吐估算窗口。
- 1 亿行规模未压测；100 万行实测见 `docs/PERF.md`。

---

# 二、开发（构建、测试与约定）

> 改代码前先读 `AGENTS.md`（十条铁律 + 依赖纪律），冲突时以规格书为准。

## 构建

需要 Go 1.26、make。全程 `CGO_ENABLED=0`，产物为静态二进制。

```bash
export PATH=/usr/local/go/bin:$PATH GOTOOLCHAIN=go1.26.0
make verify                  # gofmt + go vet + go test，提交前必过
make build                   # 本机
make linux-amd64             # 主交付目标：dist/archive-linux-amd64
make vendor                  # 可选：生成 vendor/，离线构建用 GOFLAGS=-mod=vendor
bash scripts/fetch-duckdb.sh # 获取 DuckDB CLI（打包时自动调用）
bash scripts/pack.sh         # 生成 dist/archive-<ver>-linux-amd64.tar.gz（内含 query/duckdb）
```

DuckDB 不进 go.mod：交付包内的 `query/duckdb` 由 `scripts/fetch-duckdb.sh` 取
`duckdb_cli` wheel 解出（DuckDB 2.x，MIT，约 78 MB，tar 后约 30 MB）；脚本先试清华镜像，
失败回退官方 PyPI，也可用 `DUCKDB_INDEX` 指定源。

## CI 与发布

- `.github/workflows/build.yml`：push 到 main / PR 时跑 `make verify`，构建 amd64 与 arm64 并上传产物。
- `.github/workflows/release.yml`：推送 `v*` tag 时跑 `make verify` → `scripts/pack.sh`，
  创建 GitHub Release，上传 `archive-<tag>-linux-amd64.tar.gz`（含 `query/duckdb`）与 `SHA256SUMS`。

```bash
git tag -a v0.1 -m "v0.1" && git push origin v0.1   # 触发发布
```

## 测试与集成环境

```bash
make verify
bash test/gen_mysql_data.sh           # MySQL 3307：orders 5 个月 × 2 万行
GEN_BIG=1 bash test/gen_mysql_data.sh # 追加 orders_big 100 万行
bash test/gen_mongo_data.sh           # Mongo 27018：app_logs 3 个月 × 1 万条
```

- 集成环境：`test/docker-compose.yml`（MySQL 8.0 + Mongo 7）。
- 验收记录：`test/ACCEPTANCE.md`；压测：`docs/PERF.md`。
- 单账号 purge 的可复跑配置：`test/config.m6-single.yaml`。

## 代码结构与关键约束

```
main.go            只做 flag 解析、分发、os.Exit
cmd/               每个子命令一个文件，只做参数装配
internal/config    加载、env 展开、默认值、校验（全部在 Load 内完成）
internal/clock     唯一允许获取当前时间的地方
internal/infra     锁、断点、限速、重试、日志、守护进程
internal/source    MySQL / Mongo 只读实现 + purge 实现
internal/sink      Parquet 写入（.tmp → Close → rename）
internal/partition 月份窗口求解（禁止模块自己拼边界）
internal/verify    三档校验
internal/manifest  jsonl 真源 + 快照 / 重建
internal/executor  任务编排；internal/scheduler cron 与补跑
internal/purge     四道闸门、分批删除、审计
internal/notify    webhook 告警；internal/exitcode 退出码常量
```

开发时必须守住的点（完整版见 `AGENTS.md`）：

- `internal/` 不 `os.Exit`、不 `panic`、不裸 `time.Now()`；子命令返回 `(code, error)`。
- 写文件一律 `.tmp` → `Close()` → `os.Rename`。
- `archived_rows` 必须来自重新打开文件的 footer `NumRows()`，不信内存计数。
- 禁止 `OFFSET` 分页；只 keyset。
- 循环内传外层 `ctx`；时间窗口只走 `partition.Solve()`。
- 单批行数、row group 字节数由配置控制，内存有界。
- 日志用 `log/slog` 结构化输出，禁止 `fmt.Printf` 打进度。

## 依赖纪律

直接依赖只有 7 个（见规格书 §1.2），新增必须在任务卡里显式申请。
禁止：ORM、CLI 框架（cobra/urfave）、日志库（zap/logrus）、断言库（testify）、mock 框架。
日志用 `log/slog`，CLI 用 `flag`，断言用标准库。

## 设计文档索引

| 文档 | 内容 |
|---|---|
| `duckdb-archive-实施规格书-v1.0.md` | 权威规格：接口、闸门、里程碑任务卡 |
| `AGENTS.md` | 十条铁律、依赖纪律、目录职责 |
| `test/ACCEPTANCE.md` | 28 条验收项与实测证据 |
| `docs/PERF.md` | 吞吐、RSS、限速实测 |
| `config/config.example.yaml` | 全量配置字段与注释 |
