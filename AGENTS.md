# AGENTS.md — 项目约定

> 规格书：`duckdb-archive-实施规格书-v1.0.md`
> 优先级：规格书 > 产品方案 > 个人直觉。冲突时先停下报告，不要自行选择。

## 十条铁律（违反即返工）

| # | 规则 |
|---|---|
| 1 | 绝不用 `os.Exit` 离开 `internal/`，只在 `main.go` 用；子命令返回 `(code int, err error)` |
| 2 | 绝不在 `internal/` 里 `panic`（`Test` 除外），一律返回 error |
| 3 | 绝不直接写目标文件：先写 `xxx.parquet.tmp` → `Close()` 成功 → `os.Rename` |
| 4 | 绝不信任内存里的行数：`archived_rows` 必须来自 `writer.Close()` 后重新 `OpenFile` 读 footer 的 `NumRows()` |
| 5 | 绝不用 `OFFSET` 分页，只用 keyset（`WHERE key > ?`） |
| 6 | 绝不在循环里用 `context.Background()`，一律传外层 `ctx` 并检查 `ctx.Err()` |
| 7 | 绝不在业务代码里直接调 `time.Now()`，用 `clock.Clock` 注入 |
| 8 | 时间窗口计算只能调用 `partition.Solve()`，禁止任何模块自己拼月份边界 |
| 9 | 内存必须有界：单批 rows 数、row group 字节数都由配置控制 |
| 10 | 日志必须结构化（`slog` key-value），禁止 `fmt.Printf` 写进度 |

## 依赖纪律

- 直接依赖只有 7 个（见规格书 §1.2），新增必须在任务卡里显式申请。
- 禁止引入：ORM、CLI 框架（cobra/urfave）、日志库（zap/logrus）、断言库（testify）、mock 框架。
- 日志用 `log/slog`，CLI 用 `flag`，断言用标准库。
- 构建全程 `CGO_ENABLED=0`，二进制必须静态链接。

## 常用命令

```bash
make verify          # gofmt + go vet + go test，提交前必过
make build           # 本机构建
make linux-amd64     # 主交付目标
./archive doctor --config config/config.example.yaml
```

## 目录职责

- `main.go`：只做 flag 解析、分发、`os.Exit`。
- `cmd/`：每个子命令一个文件，只做参数装配。
- `internal/config`：加载、环境变量展开、默认值、校验，全部在 `Load()` 内完成。
- `internal/clock`：唯一允许获取当前时间的地方。
- `internal/infra`：锁、断点、限速、重试、日志、守护进程。
- 业务模块之间只通过规格书 §4 的接口通信，不跨模块引用具体实现。

## 里程碑纪律

一次只做一张任务卡（M0 → M7），卡内验收命令全过后打 `git tag mN`，并停下来等确认。

## 当前状态

- M0–M7 代码均已完成；验收记录见 `test/ACCEPTANCE.md`、压测见 `docs/PERF.md`。
- M3（Mongo 适配）：已用 MongoDB 7.0.48 完成导出/校验/purge 集成验证（Decimal128、嵌套 JSON、_extras、只读账号闸门）。
- M7：vendor 离线构建已通过；views/query 已用 DuckDB 2.0.1 验证；1 亿行压测未执行。
