# 实施规格书 v1.0 — DuckDB/Parquet 数据归档工具

> 状态：**实施终稿，可直接编码**　|　日期：2026-11-27
> 上游文档：`duckdb-archive-产品方案-v0.3.md`（需求与设计论证，本文不重复）
> 本文定位：**给编码者（人或 AI）的施工图**。产品方案说"为什么这么做"，本文说"具体写成什么样"。
> 所有 API 用法均已在 macOS + Go 1.25.5 + parquet-go v0.31.0 上实测通过，见 §12。

---

## 0. 怎么用这份文档

| 读者 | 读法 |
|---|---|
| 编码 AI（CodeBuddy / Claude Code） | 先读 `AGENTS.md` 的十条铁律 → 再读本文 §1–§4 建立全局 → 然后**只读当前里程碑对应的小节**（§9 任务卡指向具体章节）→ 编码 → 按任务卡的验收命令自测 |
| 人（评审/接手） | §1 基线、§5 模块规格、§7 错误码、§9 里程碑 |

**关键约束：不要通读全文再动手。** 本文按模块切分，每个里程碑只需读 2–4 节。通读会导致上下文超限和实现漂移。

**文档优先级**：本文 > 产品方案 v0.3 > 你的直觉。三者冲突时以本文为准，但**必须先停下来报告冲突**，不要自行选择。

---

## 1. 项目基线

### 1.1 语言与工具链

| 项 | 值 | 强制 |
|---|---|---|
| go | 1.26 | |
| CGO | **`CGO_ENABLED=0`**，全程禁用 | 是，二进制必须是静态的 |
| 格式化 | `gofmt -l .` 必须无输出 | 是 |
| 静态检查 | `go vet ./...` 必须无告警 | 是 |
| 模块代理 | `GOPROXY=https://goproxy.cn,direct` | 是（国内环境） |

### 1.2 依赖锁定（`go.mod` 精确版本，不得浮动）

```
github.com/parquet-go/parquet-go  v0.31.0
github.com/go-sql-driver/mysql     v1.10.2
go.mongodb.org/mongo-driver/v2     v2.10.1
gopkg.in/yaml.v3                   v3.0.1
golang.org/x/time                  v0.16.0
golang.org/x/sys                   v0.50.0
github.com/robfig/cron/v3          v3.0.1
```

**为什么 parquet-go 锁 v0.31.0 而不是最新的 v0.32.1**：v0.32.1 的 `go.mod` 要求 `go >= 1.26.0`，会触发 `GOTOOLCHAIN` 自动下载新工具链；v0.31.0 只要求 `go 1.24.9`，与 Go 1.25 兼容，构建链更少变数（尤其国内网络与离线环境）。两个版本的 API 与 `format.Statistics` 结构**实测完全一致**（§12 的结论对两者都成立），功能上无损失。

**升级到 v0.32.x 的前置条件**：先把构建机的 Go 升到 1.26，且 `go.mod` 的 `go` 指令同步改成 `1.26`，然后跑全量回归（尤其 `sink` 的列映射单测）。升级走独立 PR，不与其他改动混在一起。

**依赖纪律（硬性）：**

1. 上述 7 个是**全部直接依赖**。新增任何第三方包必须在任务卡里显式申请，不允许"顺手加一个"。
2. **禁止**引入：任何 ORM、任何 CLI 框架（cobra/urfave）、任何日志库（zap/logrus）、任何测试断言库（testify）、任何 mock 框架。
3. 日志用标准库 `log/slog`，CLI 用标准库 `flag`，断言用标准库 `if got != want { t.Fatalf }`。
4. `go.sum` 与 `vendor/` **都进 git**。CI/离线构建走 `GOFLAGS=-mod=vendor`。

`parquet-go` 的传递依赖（`pierrec/lz4/v4`、`twpayne/go-geom`、`google.golang.org/protobuf`、`golang.org/x/sys`）是它自带的，不需要也不要去用。

### 1.3 目录结构（一次建全，不留 TODO）

见产品方案 §4.1。本文补充每个文件的**唯一职责**，禁止把逻辑塞进 `main.go`：

```
duckdb-archive/
├── go.mod  go.sum  Makefile  AGENTS.md  README.md
├── main.go                     # 只做：flag 解析 → 分发到 cmd.Run* → os.Exit(code)
├── cmd/                        # 每个子命令一个文件，只做参数装配，不写业务
│   ├── plan.go export.go verify.go manifest.go doctor.go
│   ├── compact.go views.go query.go
│   ├── purge.go serve.go status.go stop.go
├── internal/
│   ├── config/                 # 加载 + 校验 + 默认值
│   ├── partition/              # 时间窗口计算（唯一真源，归档和 purge 共用）
│   ├── source/                 # mysql.go mongo.go + 各自的 purge_*.go
│   ├── sink/                   # parquet.go（动态 schema + 流式写）
│   ├── schema/                 # 快照、hash、diff、类型映射
│   ├── verify/                 # 三档校验
│   ├── manifest/               # jsonl 真源 + parquet 快照
│   ├── purge/                  # gate.go plan.go audit.go
│   ├── executor/               # CLI 与调度器共用执行器
│   ├── scheduler/              # cron.go misfire.go joblog.go
│   ├── infra/                  # lock checkpoint retry log daemon
│   └── clock/                  # 可注入时钟（见铁律 7）
├── config/
│   └── config.example.yaml
├── test/
│   └── docker-compose.yml      # mysql:8.0 + mongo:7，供集成测试
└── scripts/
    ├── crontab.example  archive.service  pack.sh
```

### 1.4 构建目标（Makefile 必须实现）

```makefile
BIN     := archive
VERSION := $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -s -w -X main.version=$(VERSION)
BUILD   := CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)"

build:            ## 本机
	$(BUILD) -o $(BIN) .
linux-amd64:      ## 主交付目标（麒麟 V10 / 通用 Linux）
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(BUILD) -o dist/$(BIN)-linux-amd64 .
linux-arm64:
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 $(BUILD) -o dist/$(BIN)-linux-arm64 .
test:
	go test ./... -count=1
verify:           ## 提交前必过
	gofmt -l . && go vet ./... && $(MAKE) test
vendor:
	go mod tidy && go mod vendor
```

**验收**：`make linux-amd64 && file dist/archive-linux-amd64` 显示 `statically linked`；`ldd` 报 `not a dynamic executable`。

---

## 2. 十条铁律（违反即返工）

产品方案里散落的设计意图，在这里收敛成可检查的规则。

| # | 铁律 | 违反后果 |
|---|---|---|
| 1 | **绝不用 `os.Exit` 离开 `internal/`**，只在 `main.go` 用；子命令返回 `(code int, err error)` | 测试无法覆盖，defer 不执行 |
| 2 | **绝不在 `internal/` 里 `panic`**（`Test` 除外）；一律返回 error | 常驻进程被单个坏表带崩 |
| 3 | **绝不直接写目标文件**：先写 `xxx.parquet.tmp` → `Close()` 成功 → `os.Rename` | 中途失败留下不可读的半个 parquet |
| 4 | **绝不信任内存里的行数**：`archived_rows` 必须来自 `writer.Close()` 后重新 `OpenFile` 读 footer 的 `NumRows()` | 写入失败但计数成功，账假平 |
| 5 | **绝不用 `OFFSET` 分页**，只用 keyset（`WHERE key > ?`） | 深翻页把主库拖死 |
| 6 | **绝不在循环里用 `context.Background()`**，一律传外层 `ctx` 并检查 `ctx.Err()` | SIGTERM 停不下来 |
| 7 | **绝不在业务代码里直接调 `time.Now()`**，用 `clock.Clock` 接口注入 | `month: prev` 的补跑逻辑无法测试 |
| 8 | **时间窗口计算只能调用 `partition.Solve()`**，不允许任何模块自己拼月份边界（含 purge） | 归档和 purge 窗口不一致 = 删错数据 |
| 9 | **内存必须有界**：单批 rows 数、row group 字节数都由配置控制，任何 `append` 循环都必须有上限 | 大表 OOM |
| 10 | **日志必须结构化**（`slog` key-value），禁止 `fmt.Printf` 写进度；TTY 进度用单独 writer | 日志无法被采集 |

补充两条软规则：

- **所有对外可见的输出（stdout 汇总、`--json`）必须稳定**：字段名一旦发布不改，只能加。
- **错误信息必须可执行**：写"表 orders 的时间列 created_at 无索引，请加索引或配置 allow_full_scan: true"，不写"query failed"。

---

## 3. 核心数据模型

以下结构体是**契约**，字段名与 json/yaml tag 不得改动。新增字段只能追加。

### 3.1 配置（`internal/config`）

```go
type Config struct {
	Version   int          `yaml:"version"`      // 固定 1，用于未来迁移
	OutDir    string       `yaml:"out_dir"`      // 默认 "./out"
	StateDir  string       `yaml:"state_dir"`    // 默认 "./state"
	LogDir    string       `yaml:"log_dir"`      // 默认 "./logs"
	Timezone  string       `yaml:"timezone"`     // 默认 "Asia/Shanghai"
	LogLevel  string       `yaml:"log_level"`    // debug|info|warn|error
	BatchRows int          `yaml:"batch_rows"`   // 默认 5000
	RowGroupMaxBytes int64 `yaml:"row_group_max_bytes"` // 默认 134217728 (128MiB)
	RunWindow string       `yaml:"run_window"`   // 如 "01:00-06:00"，空=不限
	Notify    NotifyConfig `yaml:"notify"`
	Throttle  ThrottleConfig `yaml:"throttle"`
	Scheduler SchedulerConfig `yaml:"scheduler"`
	Purge     PurgeConfig  `yaml:"purge"`
	Sources   map[string]SourceConfig `yaml:"sources"`
	Tables    []TableConfig `yaml:"tables"`
}

type ThrottleConfig struct {
	RowsPerSec int `yaml:"rows_per_sec"` // 默认 8000；无从库时 3000
	MBPerSec   int `yaml:"mb_per_sec"`   // 默认 8
	Adaptive   bool `yaml:"adaptive"`    // 默认 true：从库延迟超阈值自动降速
}

type SourceConfig struct {
	Type     string   `yaml:"type"`     // mysql | mongodb
	Host     string   `yaml:"host"`
	Port     int      `yaml:"port"`
	User     string   `yaml:"user"`
	Password string   `yaml:"password"`
	Database string   `yaml:"database"`
	URI      string   `yaml:"uri"`      // mongodb 用
	Params   map[string]string `yaml:"params"` // 如 charset=utf8mb4
	Replicas []ReplicaConfig   `yaml:"replicas"`
	PreferReplica   bool `yaml:"prefer_replica"`
	MaxReplicaLagSec int `yaml:"max_replica_lag_sec"` // 默认 60
	ReadPreference  string `yaml:"read_preference"`   // mongo: secondaryPreferred
	ReadConcern     string `yaml:"read_concern"`
	MaxTimeMS       int    `yaml:"max_time_ms"`
	AllowFullScan   bool   `yaml:"allow_full_scan"`   // 默认 false
	Purge    *PurgeAccount `yaml:"purge"`   // nil = 不允许清理该源
}

type PurgeAccount struct {
	Host     string `yaml:"host"`
	Port     int    `yaml:"port"`
	User     string `yaml:"user"`
	Password string `yaml:"password"`
	Enabled  bool   `yaml:"enabled"`
}

type TableConfig struct {
	Name      string `yaml:"name"`      // 逻辑名，manifest 和目录名用它
	Source    string `yaml:"source"`    // 引用 sources 的 key
	Table     string `yaml:"table"`     // mysql 表名
	Collection string `yaml:"collection"` // mongo 集合名
	Partition PartitionConfig `yaml:"partition"`
	Cursor    CursorConfig    `yaml:"cursor"`
	Schema    SchemaConfig    `yaml:"schema"`   // mongo 用
	Verify    VerifyConfig    `yaml:"verify"`
	Columns   ColumnsConfig   `yaml:"columns"`
	Where     string          `yaml:"where"`    // 附加过滤，会做 DML 关键字检查
	MaxParallelParts int      `yaml:"max_parallel_parts"` // 默认 1
}

type PartitionConfig struct {
	By         string   `yaml:"by"`          // 只支持 month
	TimeColumn string   `yaml:"time_column"`
	MonthRange []string `yaml:"month_range"` // ["2025-01","2025-12"]，可为空
	Timezone   string   `yaml:"timezone"`    // 覆盖全局
}

type CursorConfig struct {
	Mode       string   `yaml:"mode"`        // 只支持 keyset
	KeyColumns []string `yaml:"key_columns"` // 1 或 2 列，必须有唯一索引
	ShardCount int      `yaml:"shard_count"` // 默认 1
}

type SchemaConfig struct {
	Mode              string   `yaml:"mode"`               // infer | fixed
	InferSampleRows   int      `yaml:"infer_sample_rows"`  // 默认 5000
	OnTypeConflict    string   `yaml:"on_type_conflict"`   // string（唯一选项）
	KeepUnknownFields bool     `yaml:"keep_unknown_fields"`// 默认 true → _extras
	Columns           []string `yaml:"columns"`            // fixed 模式用
}

type VerifyConfig struct {
	Level              string `yaml:"level"`                // count | count_range | checksum
	ChecksumSampleRows int    `yaml:"checksum_sample_rows"` // 默认 10000
	FailOnNullMismatch bool   `yaml:"fail_on_null_mismatch"`// 默认 true
}

type ColumnsConfig struct {
	Include       []string `yaml:"include"`        // 空=全部
	Exclude       []string `yaml:"exclude"`
	AllOptional   bool     `yaml:"all_optional"`   // 默认 false
	UnsignedAsString bool  `yaml:"unsigned_as_string"` // 默认 true
}

type PurgeConfig struct {
	Enabled             bool   `yaml:"enabled"`              // 默认 false
	MinMonthAge         int    `yaml:"min_month_age"`        // 默认 2
	MaxVerifyAge        string `yaml:"max_verify_age"`       // 默认 "168h"
	MaxRowsPerRun       int64  `yaml:"max_rows_per_run"`     // 默认 500000
	BatchDeleteRows     int    `yaml:"batch_delete_rows"`    // 默认 500
	BatchSleepMS        int    `yaml:"batch_sleep_ms"`       // 默认 50
	ReplicaLagLimitSec  int    `yaml:"replica_lag_limit_sec"`// 默认 30
	ReplicaLagCheckEvery int   `yaml:"replica_lag_check_every"` // 默认 10
	RequireParquetSHA256 bool  `yaml:"require_parquet_sha256"`  // 默认 true
	RequireReadOnlyArchive bool `yaml:"require_readonly_archive"` // 默认 true；单账号部署设 false（见 §5.12 闸门 4）
	DeepVerify          bool   `yaml:"deep_verify"`            // 默认 false
	AllowForce          bool   `yaml:"allow_force"`            // 默认 true
	KeepHours           string `yaml:"keep_hours"`             // 如 "01:00-06:00"
}

type SchedulerConfig struct {
	Enabled          bool     `yaml:"enabled"`
	Timezone         string   `yaml:"timezone"`
	MisfirePolicy    string   `yaml:"misfire_policy"`   // run_once | skip
	CatchUpWindow    string   `yaml:"catch_up_window"`   // 默认 "7d"
	OnOverlap        string   `yaml:"on_overlap"`        // skip | queue
	MaxConcurrentJobs int     `yaml:"max_concurrent_jobs"` // 默认 1
	JobTimeout       string   `yaml:"job_timeout"`       // 默认 "6h"
	Jobs             []JobConfig `yaml:"jobs"`
}

type JobConfig struct {
	Name     string         `yaml:"name"`
	Schedule string         `yaml:"schedule"` // 5 段 cron
	Action   string         `yaml:"action"`   // export|verify|compact|views|manifest|purge
	Args     map[string]any `yaml:"args"`
}

type NotifyConfig struct {
	Webhook  string `yaml:"webhook"`
	OnCodes  []int  `yaml:"on_codes"`  // 默认 [2,7,8]
	Timeout  string `yaml:"timeout"`   // 默认 "5s"
}
```

### 3.2 分区窗口（`internal/partition`）

```go
// Window 是半开区间 [Start, End)，且保证 Start 是某月 1 日 00:00:00。
type Window struct {
	Year  int
	Month time.Month
	Start time.Time // 位于配置时区
	End   time.Time // 下月 1 日 00:00:00
}

func (w Window) Label() string          // "2025-01"
func (w Window) DirName() string        // "year=2025/month=01"
func (w Window) StartSQL() string       // "2025-01-01 00:00:00"（墙钟字符串，直接进 SQL）
func (w Window) EndSQL() string         // "2025-02-01 00:00:00"
func (w Window) StartMicros() int64     // UTC epoch micros，用于校验 parquet 边界
func (w Window) EndMicros() int64
```

**核心函数（唯一真源）：**

```go
// Solve 解析 --month / --from --to / --missing-only 等意图，产出有序窗口列表。
// now 由 clock 注入；relativePrev 表示 "prev" 要相对哪个时刻算。
func Solve(spec MonthSpec, now time.Time, loc *time.Location) ([]Window, error)

type MonthSpec struct {
	Month    string // "2025-01" | "prev" | "current"
	From     string
	To       string
	FireTime time.Time // 调度触发时刻；零值表示手动运行，用 now
}
```

**铁律 8 的落地**：`prev` 的计算基准是 `FireTime`（非零时），否则是 `now`。归档路径和 purge 路径**必须**都调用 `Solve`，且 purge 传入的是归档时记录的同一个 `fire_time`（从 manifest 读）。

### 3.3 Manifest 记录（`internal/manifest`）

```go
type Record struct {
	RunID        string `json:"run_id"`        // "<table>_<month>_<ts>_<rand4>"
	Source       string `json:"source"`
	Database     string `json:"database"`
	Table        string `json:"table"`
	Month        string `json:"month"`         // "2025-01"
	Dir          string `json:"dir"`           // 相对 out_dir 的路径
	Files        []FileRecord `json:"files"`
	ArchivedRows int64  `json:"archived_rows"` // 必须来自 footer
	SourceRows   int64  `json:"source_rows"`   // 归档时源端 COUNT
	Bytes        int64  `json:"bytes"`
	SchemaVer    int    `json:"schema_ver"`
	SchemaHash   string `json:"schema_hash"`
	VerifyLevel  string `json:"verify_level"`
	Status       string `json:"status"`        // 见 3.4
	StartedAt    time.Time `json:"started_at"`
	FinishedAt   time.Time `json:"finished_at"`
	FireTime     time.Time `json:"fire_time"`  // 调度触发时刻，purge 复用它算窗口
	VerifyAt     *time.Time `json:"verify_at,omitempty"`
	Purge        *PurgeInfo `json:"purge,omitempty"`
	Error        string     `json:"error,omitempty"`
}

type FileRecord struct {
	Name   string `json:"name"`   // part-0001.parquet
	Rows   int64  `json:"rows"`   // footer NumRows
	Bytes  int64  `json:"bytes"`
	SHA256 string `json:"sha256"`
}

type PurgeInfo struct {
	PurgedAt  time.Time `json:"purged_at"`
	PurgedRows int64    `json:"purged_rows"`
	Force     bool      `json:"force"`
	Reason    string    `json:"reason"`
	Status    string    `json:"purge_status"` // PURGED | PURGE_PARTIAL
}
```

存储：`state/manifest.jsonl`（append-only 真源，每行一个 Record）+ `state/manifest.parquet`（快照，由 `manifest --snapshot` 或每 N 次写入后重建）。

**追加语义**：同一 `(table, month)` 有多次 run 时，**以 jsonl 中最后一条为准**；`--rebuild` 扫目录时若无 jsonl 记录则按文件 mtime 排序取最后。

### 3.4 状态机

```
PENDING → RUNNING → { EXPORTED | FAILED | INTERRUPTED }
EXPORTED → VERIFYING → { VERIFIED | VERIFY_FAILED }
VERIFIED → (purge) → { PURGED | PURGE_PARTIAL }
```

| 状态 | 含义 | `export --missing-only` 是否重做 |
|---|---|---|
| `EXPORTED` | 文件写完，未校验 | 是（重新校验即可，不必重导） |
| `VERIFIED` | 校验通过 | 否 |
| `VERIFY_FAILED` | 校验不过 | 是 |
| `FAILED` | 导出异常 | 是 |
| `INTERRUPTED` | 收到 SIGTERM | 是（`--resume` 续） |
| `PURGED` | 源端已删，归档是唯一副本 | **否**（绝对不能重导） |
| `PURGE_PARTIAL` | 删了一部分 | 否，需人工介入 |

### 3.5 断点（`internal/infra/checkpoint.go`）

```go
type Checkpoint struct {
	RunID      string    `json:"run_id"`
	Table      string    `json:"table"`
	Month      string    `json:"month"`
	FileIdx    int       `json:"file_idx"`     // 当前第几个分片文件
	LastKey    []any     `json:"last_key"`     // keyset 游标（JSON 会丢类型，见下）
	LastKeyRaw []string  `json:"last_key_raw"` // 原始字符串表示，恢复时按列类型解析
	RowsInFile int64     `json:"rows_in_file"`
	RowsTotal  int64     `json:"rows_total"`
	UpdatedAt  time.Time `json:"updated_at"`
}
```

**坑（务必照做）**：`LastKey []any` 经 JSON 往返后数字变成 `float64`，int64 主键会精度丢失。因此恢复时**只用 `LastKeyRaw []string`**，按源列类型重新解析；`LastKey` 仅用于人看。

写入频率：每 10 批或每 5 秒，`原子写`（写 `.tmp` 再 rename）。

### 3.6 清理审计（`internal/purge`）

```go
type AuditRecord struct {
	PurgeID       string     `json:"purge_id"`
	Table         string     `json:"table"`
	Month         string     `json:"month"`
	Window        [2]string  `json:"window"`   // 两个墙钟字符串
	Where         string     `json:"where"`
	ArchivedRows  int64      `json:"archived_rows"`
	SourceRowsAtCheck int64  `json:"source_rows_at_check"`
	ExpectedDeleteRows int64 `json:"expected_delete_rows"`
	DeletedRows   int64      `json:"deleted_rows"`
	ParquetSHA256OK bool     `json:"parquet_sha256_ok"`
	VerifyAgeHours float64   `json:"verify_age_hours"`
	Force         bool       `json:"force"`
	Reason        string     `json:"reason"`
	Operator      string     `json:"operator"` // os.Getenv("USER")，空则 "unknown"
	Host          string     `json:"host"`
	StartedAt     time.Time  `json:"started_at"`
	FinishedAt    time.Time  `json:"finished_at"`
	Status        string     `json:"status"`   // PLANNED|RUNNING|PURGED|PURGE_PARTIAL|ABORTED
	Checkpoint    struct {
		LastID string `json:"last_id"` // 字符串，避免大整数精度问题
	} `json:"checkpoint"`
}
```

### 3.7 调度任务记录（`internal/scheduler/joblog.go`）

```go
type JobRecord struct {
	JobName   string    `json:"job_name"`
	FireTime  time.Time `json:"fire_time"`   // 计划触发时刻（补跑时是最早那次的）
	RunID     string    `json:"run_id"`
	Status    string    `json:"status"`      // RUNNING|OK|FAILED|SKIPPED|CRASHED|MISFIRED
	StartedAt time.Time `json:"started_at"`
	ExitCode  int       `json:"exit_code"`
	Error     string    `json:"error,omitempty"`
}
```

---

## 4. 模块接口

模块之间**只通过这些接口通信**，不允许跨模块直接引用具体实现。

```go
// internal/source —— 只读源
type Source interface {
	Name() string
	Ping(ctx context.Context) error
	// Columns 返回列元数据（按源顺序）
	Columns(ctx context.Context, t *config.TableConfig) ([]ColumnMeta, error)
	// Count 返回窗口内行数
	Count(ctx context.Context, t *config.TableConfig, w partition.Window) (int64, error)
	// Extract 按 keyset 分页拉取，emit 每批回调一次（batch 内不得被复用/持有）
	Extract(ctx context.Context, t *config.TableConfig, w partition.Window,
		resume *infra.Checkpoint, emit func(batch Batch) error) error
	// TimeBounds 返回窗口内时间列 min/max（用于边界校验）
	TimeBounds(ctx context.Context, t *config.TableConfig, w partition.Window) (time.Time, time.Time, error)
	// NullCounts 返回窗口内每列 null 数（key=列名）
	NullCounts(ctx context.Context, t *config.TableConfig, w partition.Window, cols []string) (map[string]int64, error)
	Close() error
}

type ColumnMeta struct {
	Name     string
	DBType   string // "bigint", "varchar(64)", "datetime" ...
	Nullable bool
	Unsigned bool
	IsPK     bool
	Ordinal  int
}

type Batch struct {
	Columns []string
	Rows    [][]any    // 行优先；nil 表示 NULL
	Bytes   int64      // 估算字节数，用于限速
}

// internal/source —— 可写源（purge 专用，独立连接）
type Purger interface {
	Ping(ctx context.Context) error
	// DeletePlan 返回本批待删主键（升序），空表示删完
	DeletePlan(ctx context.Context, t *config.TableConfig, w partition.Window,
		where string, afterKey string, limit int) (keys []string, err error)
	// DeleteBatch 删除指定主键，返回实际影响行数
	DeleteBatch(ctx context.Context, t *config.TableConfig, keys []string) (affected int64, err error)
	RecoveredKey(ctx context.Context, t *config.TableConfig, w partition.Window) (string, error)
	ReplicaLag(ctx context.Context) (time.Duration, error)
	Close() error
}

// internal/sink
type Writer interface {
	// Write 追加一批；内部按 row_group_max_bytes 自动 flush
	Write(ctx context.Context, b source.Batch) (rows int64, err error)
	// Close 写完 footer 并返回该文件的行数（来自写入侧计数，仅供日志）
	Close() (rows int64, err error)
	Path() string
}

// internal/verify
type Checker interface {
	Check(ctx context.Context, req VerifyRequest) (*VerifyResult, error)
}

type VerifyRequest struct {
	Record   *manifest.Record
	Table    *config.TableConfig
	Source   source.Source
	Window   partition.Window
	Level    string
	Expected ExpectedStats
}

type ExpectedStats struct {
	ArchivedRows int64
	SourceRows   int64
	TimeMin      time.Time
	TimeMax      time.Time
	NullCounts   map[string]int64
}

type VerifyResult struct {
	OK     bool
	Level  string
	Diffs  []Diff
	Elapsed time.Duration
}

type Diff struct {
	Kind     string // ROWS_MISMATCH|BOUND_MISMATCH|NULL_MISMATCH|SAMPLE_MISMATCH|FILE_UNREADABLE
	Column   string
	Expected string
	Actual   string
}
```

---

## 5. 模块实现规格

### 5.1 `internal/config`

**加载顺序**：读文件 → 展开 `${ENV:NAME}` → 填默认值 → 校验。

`${ENV:NAME}` 语法：整体替换。`${ENV:X}` 且 `X` 未设置时报错（不静默变空串），除非写成 `${ENV:X:-default}`。

**校验清单**：见产品方案 §6.2，全部在 `Load()` 里做完，**不通过直接返回 error，不进入执行**。

额外要求：

- `RunWindow` / `KeepHours` 解析成 `[]TimeRange`，校验 `start < end`。
- 未知 YAML 字段**报错**（`yaml.Decoder.KnownFields(true)`）。这一条很重要：拼错的配置必须立刻暴露，不能静默忽略。
- `Tables[i].Name` 必须全局唯一，且匹配 `^[a-zA-Z0-9_]+$`（要当目录名用）。
- `Where` 检查：含 `;`、`--`、`insert`、`update`、`delete`、`drop`、`truncate`、`union`（不分大小写，词边界）即拒绝。

### 5.2 `internal/partition`

见 §3.2。实现要点：

```go
func Solve(spec MonthSpec, now time.Time, loc *time.Location) ([]Window, error) {
	// 基准时刻
	base := now
	if !spec.FireTime.IsZero() {
		base = spec.FireTime
	}
	switch {
	case spec.Month == "prev":
		base = base.In(loc)
		y, m := base.Year(), base.Month()
		m--
		if m == 0 { y, m = y-1, 12 }
		return []Window{newWindow(y, m, loc)}, nil
	case spec.Month == "current":
		...
	case spec.Month != "":
		y, m := parseMonth(spec.Month)
		return []Window{newWindow(y, m, loc)}, nil
	case spec.From != "" || spec.To != "":
		// 展开区间，To 含当月
		...
	default:
		return nil, errors.New("必须指定 --month / --from --to / --missing-only")
	}
}

func newWindow(y int, m time.Month, loc *time.Location) Window {
	start := time.Date(y, m, 1, 0, 0, 0, 0, loc)
	return Window{Year: y, Month: m, Start: start, End: start.AddDate(0, 1, 0)}
}
```

**必须写的单测**（这几条不写等于没测）：

| 用例 | 断言 |
|---|---|
| `prev` + `now = 2025-03-15` + fire=0 | 得到 `2025-02` |
| `prev` + `fire = 2024-12-31T23:59:59` + `now = 2025-01-05` | 得到 `2024-11`（相对 fire，不是 now） |
| `prev` + now = 1 月 1 日 00:00 | 得到上一年 12 月 |
| `from=2025-01 to=2025-03` | 3 个窗口，顺序升序 |
| 跨时区：loc=Asia/Shanghai, now=2025-02-01T00:30Z | `prev` 得 2025-01（因为 UTC 那是 2/1 08:30，本地仍是 2 月） |
| `StartMicros` 与 `StartSQL` 一致性 | `time.UnixMicro(StartMicros)` 转回 loc 等于 Start |

### 5.3 `internal/infra/throttle`

双维度令牌桶：**行数**和**字节数**同时限速，取先到者。

```go
type Limiter struct {
	rows *rate.Limiter // limit = rows_per_sec, burst = max(rows_per_sec/10, 100)
	bytes *rate.Limiter // limit = mb_per_sec*1MB, burst = 2*limit
}

func (l *Limiter) Wait(ctx context.Context, n int, bytes int64) error {
	if err := l.rows.WaitN(ctx, n); err != nil { return err }
	return l.bytes.WaitN(ctx, int(bytes))
}
```

**自适应降速**（`adaptive: true`）：每 N 批查一次从库延迟（`SHOW REPLICA STATUS`），超阈值则把两个 limiter 的 limit 临时减半，恢复后逐步回升。实现上用 `rate.Limiter.SetLimit`，降速立即、升速每次 +10%，避免震荡。

**注意**：`WaitN` 的 `n` 不能超过 burst，否则永远阻塞。批大小可能超过 burst，所以实现要**拆成多次 WaitN**：

```go
func (l *Limiter) waitN(ctx context.Context, lim *rate.Limiter, n int) error {
	burst := lim.Burst()
	for n > 0 {
		k := n
		if k > burst { k = burst }
		if err := lim.WaitN(ctx, k); err != nil { return err }
		n -= k
	}
	return nil
}
```

### 5.4 `internal/source/mysql.go`

**连接**：DSN 必须带 `parseTime=true&loc=<urlencoded loc>&charset=utf8mb4&interpolateParams=false`。

从库优先：先 ping 主库（用于 COUNT 与权限探测），再从 `replicas` 里选延迟最小的做数据拉取。

**索引前置检查（`doctor` 和每次 export 前都跑）**：

```sql
EXPLAIN SELECT * FROM `db`.`t`
WHERE `created_at` >= '2025-01-01 00:00:00' AND `created_at` < '2025-02-01 00:00:00'
  AND `id` > 0
ORDER BY `id` LIMIT 1;
```

判定：输出 `type` 列出现 `ALL` → 全表扫

- `allow_full_scan: false`（默认）→ 返回错误，退出码 4
- `allow_full_scan: true` → 打 WARN 继续

注意 `EXPLAIN` 返回 12 列，用 `rows.Scan` 到 12 个 `sql.NullString` 再按列名取，**不要按位置硬编码**（MySQL 8 与 5.7 列顺序有差异）。

**keyset 分页 SQL（单列 key）**：

```sql
-- 第一批
SELECT `id`,`name`,`created_at` FROM `db`.`t`
WHERE `created_at` >= ? AND `created_at` < ? [AND (<where>)]
ORDER BY `id` ASC LIMIT ?;

-- 后续批次
SELECT ... WHERE `created_at` >= ? AND `created_at` < ? [AND (<where>)] AND `id` > ?
ORDER BY `id` ASC LIMIT ?;
```

**复合 key（2 列）**：用 MySQL 行比较，索引友好：

```sql
... AND (`k1`,`k2`) > (?,?)
ORDER BY `k1`,`k2` LIMIT ?;
```

**必做的三件事：**

1. **流式扫描**：循环 `rows.Next()` 到 batch 满了就 `emit`，**不要先 `rows.Next()` 全读再处理**。
2. **`sql.RawBytes` 陷阱**：`RawBytes` 在下次 `Next()` 后失效，必须**立即拷贝**。用 `scanTargets []any` 指向 `sql.RawBytes`，emit 前逐个 `append([]byte(nil), rb...)`。
3. **连接级保护**：`db.SetMaxOpenConns(2)`、`db.SetConnMaxLifetime(30*time.Minute)`；每批是独立隐式事务，**不要开显式事务**（避免长事务堆 undo）。若源库隔离级别是 REPEATABLE READ，可对会话执行 `SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED`（在连接建立钩子里，`driver.Connector` 包装或 DSN 参数）。

**类型转换**：见 §5.7 的映射表。`database/sql` 的返回值按 `ColumnType.DatabaseTypeName()` 决定怎么处理，不要靠 `reflect`。

### 5.5 `internal/source/mongo.go`

**连接**：`mongo.Connect(options.Client().ApplyURI(uri).SetReadPreference(...).SetReadConcern(...))`。

**schema 推断**：`Find` 取前 `infer_sample_rows` 条（带投影裁剪），递归合并字段类型。规则：

- 同一字段出现多种 BSON 类型 → 按 `on_type_conflict: string` 统一降级为 string
- 嵌套 document → 序列化为 JSON string
- array → 序列化为 JSON string（`mongo.array_as_json` 默认 true）
- 采样中未出现的字段：运行中若遇到，写入 `_extras`（JSON string）并 bump schema 版本

**游标（keyset）**：

```go
filter := bson.M{
    timeCol: bson.M{"$gte": w.Start, "$lt": w.End},
    "_id":    bson.M{"$gt": lastID},
}
opts := options.Find().
    SetSort(bson.D{{Key: "_id", Value: 1}}).
    SetBatchSize(int32(batchRows)).
    SetProjection(projection)
```

`lastID` 必须是 `bson.ObjectID` 原值，**不要转成字符串再比较**（会按字节序比较，遇非 ObjectID 主键直接错）。

**Decimal128**：`primitive.Decimal128.String()` 转 string 保留精度，**不要** `.Float64()`（丢精度，金额会错）。

### 5.6 `internal/sink/parquet.go` ← 最容易写错，逐条照做

**已验证的完整骨架**（可直接用，实测通过）：

```go
package sink

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/parquet-go/parquet-go"
)

type parquetWriter struct {
	f       *os.File
	w       *parquet.Writer
	schema  *parquet.Schema
	colIdx  map[string]int          // 列名 → 列索引（必须按 schema.Columns() 建，不能用声明顺序）
	fields  map[string]schema.Field // 列名 → 字段元数据（用于判断 nullable 与类型转换）
	path    string
	tmpPath string
	rows    int64
	maxBuf  int
}

func New(path string, fields []schema.Field, maxRowGroupBytes int64, batchHint int) (*parquetWriter, error) {
	ps, err := schema.BuildParquetSchema(fields) // 见 §5.7，返回 *parquet.Schema
	if err != nil {
		return nil, err
	}
	colIdx := make(map[string]int, len(fields))
	fieldByName := make(map[string]schema.Field, len(fields))
	for _, f := range fields {
		fieldByName[f.Name] = f
	}
	for i, c := range ps.Columns() {
		// Columns() 返回 [][]string，扁平表每项长度 1；顺序是按列名字典序，不是声明顺序
		colIdx[c[0]] = i
	}
	if len(colIdx) != len(fields) {
		return nil, fmt.Errorf("schema 列数不匹配: fields=%d columns=%d", len(fields), len(colIdx))
	}

	tmpPath := path + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	w := parquet.NewWriter(f,
		ps,
		parquet.Compression(&parquet.Zstd),
		parquet.MaxRowsPerRowGroup(int64(batchHint)*4), // 再配合字节上限手动 flush
	)
	return &parquetWriter{f: f, w: w, schema: ps, colIdx: colIdx, fields: fieldByName,
		path: path, tmpPath: tmpPath, maxBuf: batchHint}, nil
}

// Write 必须满足：row 长度 == len(colIdx)；每列按 colIdx 落位；level 正确
func (p *parquetWriter) Write(ctx context.Context, b source.Batch) (int64, error) {
	for _, src := range b.Rows {
		if err := ctx.Err(); err != nil {
			return p.rows, err
		}
		row := make(parquet.Row, len(p.colIdx))
		for i, name := range b.Columns {
			ci, ok := p.colIdx[name]
			if !ok {
				continue // 源多出的列（已 exclude），跳过
			}
			f := p.fields[name]
			v := src[i]
			if v == nil {
				// null：def level 0 表示空值
				row[ci] = parquet.NullValue().Level(0, 0, ci)
				continue
			}
			// defLevel：required=0，optional=1（见事实 3）
			def := 0
			if f.Nullable {
				def = 1
			}
			row[ci] = schema.ToValue(v, f).Level(0, def, ci)
		}
		if _, err := p.w.WriteRows([]parquet.Row{row}); err != nil {
			return p.rows, err
		}
		p.rows++
	}
	return p.rows, nil
}

// Close 写 footer → 校验 footer → 原子 rename
func (p *parquetWriter) Close() (int64, error) {
	if err := p.w.Close(); err != nil { // 必须调，否则文件没有 footer
		p.f.Close()
		os.Remove(p.tmpPath)
		return 0, err
	}
	if err := p.f.Sync(); err != nil {
		p.f.Close()
		os.Remove(p.tmpPath)
		return 0, err
	}
	if err := p.f.Close(); err != nil {
		os.Remove(p.tmpPath)
		return 0, err
	}
	// 铁律 4：行数以 footer 为准（重新打开文件读尾部，不信内存计数）
	footerRows, err := ReadFooterRows(p.tmpPath)
	if err != nil {
		os.Remove(p.tmpPath)
		return 0, fmt.Errorf("写入后 footer 不可读: %w", err)
	}
	if footerRows != p.rows {
		os.Remove(p.tmpPath)
		return 0, fmt.Errorf("行数不一致: 写入 %d, footer %d", p.rows, footerRows)
	}
	return footerRows, os.Rename(p.tmpPath, p.path)
}

// ReadFooterRows 读文件尾元数据，不扫数据页
func ReadFooterRows(path string) (int64, error) {
	f, err := os.Open(path)
	if err != nil { return 0, err }
	defer f.Close()
	st, err := f.Stat()
	if err != nil { return 0, err }
	pf, err := parquet.OpenFile(f, st.Size())
	if err != nil { return 0, err }
	return pf.NumRows(), nil
}
```

**四条必须遵守的事实**（§12 有实测依据，不要凭直觉改）：

| # | 事实 | 写错的后果 |
|---|---|---|
| 1 | `parquet.Group` 是 **map**，schema 列顺序是**按列名字典序**，不是声明顺序，且**每次稳定** | 按声明顺序填 Row → 数据写进错列，**静默错误**，最严重 |
| 2 | `parquet.Row` 必须是**稠密**的，长度 == 叶子列数，位置即列索引 | 长度不对直接 panic `index out of range` |
| 3 | 非空值的 definition level：**required 列 = 0，optional 列 = 1** | optional 列全变 null（我实测过，1000 行全 null） |
| 4 | `parquet.Timestamp(unit)` 返回的是 **Node 不是 Type**，**不要**包 `parquet.Leaf()` | 编译错误 |

**列顺序断言**：`New()` 里必须校验 `len(colIdx) == len(fields)`，并且**建议**在 debug 日志里打印 `colIdx`，方便排查。

**分文件（part）策略**：单月数据超过 `row_group_max_bytes * 8` 或行数超过 500 万时切新文件（`part-0002.parquet`）。切文件时旧的走完整 `Close()`，新的从当前游标继续。

### 5.7 `internal/schema`（类型映射）

**核心类型（契约，字段名不改）：**

```go
// Field 是源列到 Parquet 列的映射单元，同时序列化为 schema_vN.json
type Field struct {
	Name        string `json:"name"`         // 源列名，Parquet 列名与之一致
	DBType      string `json:"db_type"`      // "bigint" / "datetime" / "decimal(18,2)"
	ParquetType string `json:"parquet_type"` // 记录用，如 "INT64" / "BYTE_ARRAY" / "INT64(TIMESTAMP_MICROS)"
	Nullable    bool   `json:"nullable"`     // true → 用 parquet.Optional 包裹，写值时 def=1
	Ordinal     int    `json:"ordinal"`      // 源表列顺序，仅用于展示与 diff
}

// BuildParquetSchema 把 Field 列表编译成 parquet.Schema。
// 注意返回值的列顺序会被 parquet.Group 规范化成字典序，调用方不得假设等于入参顺序。
func BuildParquetSchema(fields []Field) (*parquet.Schema, error)

// ToValue 把 database/sql 扫出来的原始值转成 parquet.Value（不含 Level）。
// 调用方按 f.Nullable 决定 def level 后再 .Level(0, def, colIdx)。
func ToValue(v any, f Field) parquet.Value
```

**`ToValue` 的实现要点**：

```go
func ToValue(v any, f Field) parquet.Value {
	switch x := v.(type) {
	case int64:
		return parquet.Int64Value(x)
	case int32:
		return parquet.Int32Value(x)
	case int:
		return parquet.Int64Value(int64(x))
	case float64:
		return parquet.DoubleValue(x)
	case float32:
		return parquet.FloatValue(x)
	case bool:
		return parquet.BooleanValue(x)
	case string:
		return parquet.ValueOf(x) // BYTE_ARRAY(UTF8)
	case []byte:
		// 若目标列是 string，转成 string 再写（避免下游看到 binary）
		if f.ParquetType == "BYTE_ARRAY" && isStringType(f.DBType) {
			return parquet.ValueOf(string(x))
		}
		return parquet.ByteArrayValue(x)
	case time.Time:
		return parquet.Int64Value(x.UnixMicro())
	default:
		return parquet.ValueOf(fmt.Sprint(v)) // 兜底：转字符串，绝不 panic
	}
}
```

**MySQL → Parquet**（`BuildParquetSchema` 用）：

| MySQL 类型 | Parquet Node 表达式 | Go 值类型 | 说明 |
|---|---|---|---|
| TINYINT / SMALLINT / MEDIUMINT / INT | `parquet.Int(32)` | int32 | `Int(32)` 已含 Leaf，勿再包 |
| INT UNSIGNED | `parquet.Int(64)` | int64 | 防溢出 |
| BIGINT | `parquet.Leaf(parquet.Int64Type)` | int64 | |
| BIGINT UNSIGNED | `parquet.Optional(parquet.String())` | string | 默认降 string（`unsigned_as_string: true`）；置 false 则 int64 + 越界报错 |
| DECIMAL(p,s) | `parquet.Optional(parquet.String())` | string | **保留精度，不转 float** |
| FLOAT | `parquet.Leaf(parquet.FloatType)` | float32 | |
| DOUBLE | `parquet.Leaf(parquet.DoubleType)` | float64 | |
| DATE | `parquet.Date()` | int32 | 距 1970-01-01 的天数 |
| DATETIME / TIMESTAMP | `parquet.Timestamp(parquet.Microsecond)` | int64 | **UTC epoch micros** |
| TIME | `parquet.Optional(parquet.String())` | string | "HH:MM:SS"，避免 time-of-day 语义歧义 |
| YEAR | `parquet.Int(32)` | int32 | |
| CHAR/VARCHAR/TEXT/ENUM/SET/JSON | `parquet.Optional(parquet.String())` | string | |
| BINARY/VARBINARY/BLOB | `parquet.Optional(parquet.Leaf(parquet.ByteArrayType))` | []byte | |
| BIT | `parquet.Int(64)` | int64 | driver 返回 []byte，按大端解析 |
| GEOMETRY | 跳过 + WARN | — | 需显式 `include` 才处理，按 BLOB |

**nullable 判定**：`IS_NULLABLE = 'NO'` 且非 `all_optional` → 用 `parquet.Leaf(...)`（required）；否则用 `parquet.Optional(...)`。

**注意**：`parquet.String()` 已自带 optional？**不**——实测 `parquet.String()` 返回 required 的 UTF8 byte_array Node。要 optional 必须显式 `parquet.Optional(parquet.String())`。上面表里已按此写。

**DATETIME 时区处理（必须照做）**：

MySQL `DATETIME` 存的是**墙钟**，没有时区。转换为 UTC micros：

```go
// loc 来自 partition 的时区配置
t, err := time.ParseInLocation("2006-01-02 15:04:05", s, loc)
micros := t.UnixMicro()
```

**不能**用 `time.Parse`（会当 UTC）。这样存进去的是真实 UTC 瞬间，下游跨时区查询才正确。
SQL 窗口边界则**用墙钟字符串**（`Window.StartSQL()`），保持索引可用，不做函数转换。

**BSON → Parquet**（Mongo）：

| BSON | Parquet | Go 值 | 说明 |
|---|---|---|---|
| ObjectID | `Optional(String())` | string | hex，**仅存储用，游标仍用原生 ObjectID** |
| String | `Optional(String())` | string | |
| Int32 | `parquet.Int(32)` | int32 | |
| Int64 | `parquet.Leaf(parquet.Int64Type)` | int64 | |
| Double | `Leaf(DoubleType)` | float64 | |
| Decimal128 | `Optional(String())` | string | 保精度 |
| Boolean | `parquet.Leaf(parquet.BooleanType)` | bool | |
| Date | `Timestamp(Microsecond)` | int64 | UTC micros |
| BSON Timestamp | `parquet.Leaf(parquet.Int64Type)` | int64 | 原始 `int64(T)<<32 \| int64(I)` |
| Binary | `Optional(Leaf(ByteArrayType))` | []byte | |
| Array / Document | `Optional(String())` | string | JSON 序列化 |
| Null | 对应列 optional，无值 | nil | |
| 冲突/未知 | `Optional(String())` | string à 或进 `_extras` | |

**`schema_vN.json` 快照**：每张表每次 schema 变化都写一份，内容是 `[]Field`，字段：`name, dbType, parquetType, nullable, ordinal`。`SchemaHash` = 对规范化 JSON（字段按名排序）算 sha256 前 16 位。

### 5.8 `internal/verify`

**三档，逐档加严**。核心原则：**硬判据只用不会被截断的量**。

| 档 | 检查项 | 成本 | 默认 |
|---|---|---|---|
| `count` | ① 各文件 footer `NumRows` 之和 == manifest `archived_rows` ② 每个文件能 `OpenFile` 成功 | 毫秒级 | |
| `count_range` | ① + ③ 源端 `COUNT(*)` 窗口内 == 归档行数 ④ 时间列 footer min/max 落在 `[Window.StartMicros, Window.EndMicros)` 内 ⑤ 每列 footer `NullCount` 之和 == 源端 `SUM(col IS NULL)` | 秒级 | **推荐** |
| `checksum` | 以上 + ⑥ 抽样 `checksum_sample_rows` 行逐字段比对 ⑦ 可选全量有序 CRC32 | 分钟级 | 关键表 |

**关于 Parquet 统计的截断（重要修正）**：

产品方案 v0.3 说"检查 `is_min/max_value_exact`"。**parquet-go v0.31.0 不解析这两个字段**（`format.Statistics` 里根本没有，已在 §12 核实）。因此对策改为：

1. **`string` 列的 min/max 仅用于 WARN，不作为失败判据**（因为无法判断是否被截断）。
2. **硬边界校验只用时间列**：`Timestamp(Microsecond)` 是 int64 物理类型，统计永不截断，可靠。
3. **行数与 null 数永远是硬判据**：`NumRows`/`NullCount` 是整数计数，与截断无关。
4. 我们自己的 writer 实测**不截断**（源码 `writer.go` 直接 `AppendBytes` 全量），所以自产文件的 string 边界其实是准的——但**不要依赖这个实现细节**，它可能在未来版本变化。

**边界校验的正确写法**：

```go
// 读整个文件的 footer，聚合每列 min/max
func FileStats(path string) (*Stats, error) {
	f, _ := os.Open(path); defer f.Close()
	st, _ := f.Stat()
	pf, err := parquet.OpenFile(f, st.Size())
	if err != nil { return nil, err }
	out := &Stats{Rows: pf.NumRows(), Nulls: map[string]int64{}, Min: map[string][]byte{}, Max: map[string][]byte{}}
	for _, rg := range pf.Metadata().RowGroups {
		for _, cc := range rg.Columns {
			name := cc.MetaData.PathInSchema[0]
			s := cc.MetaData.Statistics
			out.Nulls[name] += s.NullCount
			if s.MinValue != nil && (out.Min[name] == nil || bytes.Compare(s.MinValue, out.Min[name]) < 0) {
				out.Min[name] = s.MinValue
			}
			if s.MaxValue != nil && (out.Max[name] == nil || bytes.Compare(s.MaxValue, out.Max[name]) > 0) {
				out.Max[name] = s.MaxValue
			}
		}
	}
	return out, nil
}
```

时间列边界解码：`int64` little-endian → `time.UnixMicro(v)`，断言 `Start <= v < End`。

**抽样逐字段比对**：按 keyset 顺序双向遍历（源端 `ORDER BY key` + parquet 读取顺序可能不一致，所以**不能按行号对齐**）。实现方式：抽样时只在源端取 `SELECT ... WHERE key IN (抽到的 key 集合)`，然后按 key 匹配 parquet 中同 key 的行——先在内存建 `key → 行` 的 map（样本量 1 万，内存可控）。

**失败输出**：`Diffs` 全部打印，格式 `[ROWS_MISMATCH] expected=1284332 actual=1284315 delta=-17`。

### 5.9 `internal/manifest`

- 追加：`O_APPEND|O_CREATE|O_WRONLY`，单行写，写完 `Sync()`（崩溃最多丢最后一行）。
- 读取：全量扫描到内存 `map[tableMonth]*Record`，后出现的覆盖先出现的。
- 快照：`manifest --snapshot` 把内存数据写成 parquet（用本工具的 sink，字段固定 schema）。
- `--rebuild`：遍历 `out_dir/*/*/*/year=*/month=*/`，对每个目录读 `_manifest.json`（每个归档目录都写一份，冗余设计）→ 重建 Record；缺 `_manifest.json` 时按 parquet 文件 mtime + footer 推断，`Status` 设 `EXPORTED`（不敢猜 VERIFIED）。

**每个归档目录里的 `_manifest.json`**：内容就是该月的 `Record`。这是"数据在哪元数据就在哪"的落地。

### 5.10 `internal/executor`

CLI 和调度器共用的唯一执行入口：

```go
type Task struct {
	Action   string            // export|verify|compact|views|manifest|purge
	Month    string
	From     string
	To       string
	Tables   []string
	MissingOnly bool
	Resume   bool
	DryRun   bool
	JSON     bool
	Force    bool
	Yes      bool
	Reason   string
	AllowLarge bool
	Plan     bool
	FireTime time.Time         // 调度器注入；零值=手动
}

func (e *Executor) Run(ctx context.Context, t Task) (Result, error)
```

`Result` 含 `ExitCode int`、`Tables []TableResult`、`StartedAt/FinishedAt`。

**铁律**：`cmd/*.go` 只做 flag → `Task` 的映射，然后 `executor.Run`，最后 `os.Exit(result.ExitCode)`。

### 5.11 `internal/scheduler`

用 `robfig/cron/v3`，**不要自己解析 cron**。

```go
c := cron.New(
	cron.WithLocation(loc),
	cron.WithChain(cron.Recover(logger), cron.SkipIfStillRunning(logger)),
)
c.AddFunc(job.Schedule, func() { e.fire(job, fireTimeOf(...)) })
```

**补跑（misfire）**——这是整个调度器最容易做错的地方：

1. 启动时读 `state/jobs.jsonl` + `state/scheduler_state.json`（记录每个 job 的 `last_fire`）。
2. 对每个 job，用 `entry.Next(lastFire)` 迭代出 `(lastFire, now]` 之间的所有计划时刻。
3. 按 `misfire_policy`：
   - `run_once`：只取**最早**那个时刻作为 `FireTime`，补跑一次
   - `skip`：全部丢弃，只更新 `last_fire = now`
4. `catch_up_window`：若最早时刻距今超过窗口 → 丢弃全部，记 `MISFIRED`。
5. **`FireTime` 必须传给 executor**，`partition.Solve` 用它算 `prev`。

**崩溃恢复**：启动时扫 `jobs.jsonl`，末尾状态为 `RUNNING` 的记为 `CRASHED`；若该 job 的 `action=export` 且留有 checkpoint，下次触发自动带 `Resume: true`。

**优雅停止**：`SIGTERM`/`SIGINT` → `c.Stop()`（等待运行中任务）→ 最多等 `job_timeout`，超时后取消 ctx（触发 sink 的 `Close()` 收尾）→ 再等 60 秒 → 仍不退出才 `os.Exit(9)`，此时文件仍是 `.tmp`。

**三层锁**（`internal/infra/lock.go`，用 `golang.org/x/sys/unix.Flock`）：
- 进程锁 `state/locks/scheduler.lock`：`serve` 单实例
- 任务锁 `state/locks/<table>_<month>.lock`：同一表月不并发
- purge 锁 `state/locks/purge.lock`：全局串行

抢锁失败 → `SKIPPED`，退出码 5。

### 5.12 `internal/purge`

**四道闸门（`gate.go`）**，顺序执行，任一失败返回 `ErrGateFailed` + 具体原因：

```go
func (c *Checker) Check(ctx context.Context, t *config.TableConfig, w partition.Window, rec *manifest.Record) (*Plan, error)
```

| 闸门 | 检查 | 失败码 |
|---|---|---|
| 1 归档状态 | `rec.Status == "VERIFIED"`（或 `PURGE_PARTIAL` 续删）；`time.Since(*rec.VerifyAt) <= MaxVerifyAge` | 7 |
| 2 归档健康 | 每个文件 `OpenFile` 成功 + `sha256` 与 `rec.Files[i].SHA256` 一致（`require_parquet_sha256`） | 7 |
| 3 账对上 | 用 `partition.Solve(MonthSpec{Month: rec.Month, FireTime: rec.FireTime})` 得窗口，重新 `COUNT(*)`；与 `rec.ArchivedRows` 比较 | 7（差异时若带 `--force` 则转 WARN 继续） |
| 4 权限 | 双账号模式（`require_readonly_archive=true`，默认）：归档连接的账号**执行 `DELETE` 被拒**才算通过（`DELETE ... WHERE 1=0` 探测，看是否报 1142/1143）；单账号模式（`false`）：归档账号即清理账号，要求它**能** DELETE，否则提前失败，并在 plan.Warnings 记 WARN | 7 |

**闸门 3 的窗口必须复用 `rec.FireTime`**，不能用当前时间：否则补跑场景下窗口会漂移，账永远对不上。

**单账号部署（v1.1 补充）**：实际环境常常只有一个读写账号。此时设置
`purge.require_readonly_archive: false`，并在源上写 `purge: { enabled: true }`（host/port/user 留空即复用归档账号）。
配置校验会在 `require_readonly_archive=true` 却复用同一账号时直接报错，避免"以为有隔离其实没有"。
代价是归档进程理论上具备删除能力，安全边界退化为代码路径（归档模块只发 SELECT）+ 闸门 1–3 + 审计。

**分批删除（`source/purge_mysql.go`）**：

```go
for {
	if err := ctx.Err(); err != nil { return code, err }
	keys, err := p.DeletePlan(ctx, t, w, where, lastKey, cfg.BatchDeleteRows)
	if err != nil { return code, err }
	if len(keys) == 0 { break }
	affected, err := p.DeleteBatch(ctx, t, keys)
	if err != nil { return code, err }
	if affected != int64(len(keys)) {
		// 外键/触发器拦了，立即停
		return code, fmt.Errorf("批内删除数不符: 计划 %d 实际 %d", len(keys), affected)
	}
	deleted += affected
	lastKey = keys[len(keys)-1]
	if deleted >= cfg.MaxRowsPerRun && !allowLarge { return code, ErrTooLarge }
	// 每 10 批查从库延迟
	if batchN%cfg.ReplicaLagCheckEvery == 0 {
		if lag, _ := p.ReplicaLag(ctx); lag > time.Duration(cfg.ReplicaLagLimitSec)*time.Second {
			waitUntilCaughtUp(ctx, p, ...)
		}
	}
	time.Sleep(time.Duration(cfg.BatchSleepMS) * time.Millisecond)
}
```

**收尾对账**：`deleted == expected` 且 `COUNT(*) == 0` → `PURGED`；否则 `PURGE_PARTIAL` + 告警。

**`--force` 三重条件**在 `cmd/purge.go` 里检查（先于任何 DB 操作）：
- 校验不一致 且 无 `--force` → 退出码 7
- `--force` 但无 `--reason` → 退出码 7
- `--force` 但 `purge.allow_force == false` → 退出码 7
- 非 TTY 且无 `--yes` → 退出码 7

**交互确认串**：TTY 下要求输入 `purge <table> <month>`（精确匹配，含单个空格）。

**Mongo purge**：`Find` 取 `_id` 批 → `DeleteMany({_id: {$in: ids}})`；`affected` 与 `len(ids)` 比对。分片集群下必须带 shard key，否则 `DeleteMany` 会广播到所有分片——若 `Cursor.KeyColumns` 里没有 shard key，`doctor` 报警。

### 5.13 `internal/infra` 其余

| 文件 | 职责 | 要点 |
|---|---|---|
| `lock.go` | flock 封装 | `unix.Flock(fd, LOCK_EX\|LOCK_NB)`；进程退出自动释放，不依赖删文件 |
| `checkpoint.go` | 原子读写 | `.tmp` + rename；`LastKeyRaw` 是唯一可信来源 |
| `retry.go` | 指数退避 | `base=1s, max=30s, jitter=±20%`；只重试**幂等**操作（SELECT/COUNT），**DELETE 不重试**（可能已删，重试会误判） |
| `log.go` | `slog` 封装 | JSON handler → `logs/archive-YYYYMMDD.log`；按天轮转（自己实现：写前检查文件名日期）；同时 `io.MultiWriter` 到 stderr（TTY 时） |
| `daemon.go` | 后台化 | `os.StartProcess` + `Setsid`，父进程写 pid 文件后退出；子进程重定向 stdout/stderr 到日志文件 |
| `clock` | 可注入时钟 | `type Clock interface { Now() time.Time }`；`Real{}` 与 `Fake{T}`；**所有业务代码从 config 或参数拿 Clock** |

---

## 6. CLI 规格

### 6.1 全局 flag

`--config`（默认 `./config.yaml`）、`--log-level`、`--json`、`--dry-run`、`--force`（仅 purge 有意义，其他命令给了就报错）。

配置文件查找顺序：`--config` 指定值 → `$PWD/config.yaml` → **二进制所在目录**的 `config.yaml`。找到后用其所在目录作为工作根（`out_dir` 等相对路径都相对它解析）。

### 6.2 各子命令

| 命令 | 必需参数 | 关键行为 | 退出码 |
|---|---|---|---|
| `doctor` | — | 连通性、只读权限、DELETE 被拒、索引检查、磁盘空间、purge 账号权限 | 0 / 4 |
| `plan` | 月份意图 | 只查信息不写文件：每表每月预估行数、字节、索引判定、是否已归档 | 0 |
| `export` | 月份意图 | 导出 + 落 manifest + 按 `verify.level` 顺带校验 | 0/2/3/4/5/6/8 |
| `verify` | `--month` 或 `--all` | 重跑校验，更新 manifest 状态 | 0/2 |
| `manifest` | `--list`/`--rebuild`/`--snapshot` | 查询、重建、导出快照 | 0 |
| `compact` | `--table --month` | 合并小文件（`MergeRowGroups`），行数必须守恒 | 0/2 |
| `views` | — | 生成 `query/views.sql`；若 `query/duckdb` 存在则创建 `catalog.duckdb` | 0 |
| `query` | `--sql` | 切到包根目录后调用 `query/duckdb`；不存在则报错提示 | 0 |
| `purge` | 月份意图 + `--yes`/TTY | 四道闸门 + 分批删 + 审计 | 0/7/8 |
| `serve` | — | 常驻；`--daemon` / `--once` / `--dry-run` | 0/5 |
| `status` | — | 读 pid + scheduler_state + jobs.jsonl 输出 | 0 |
| `stop` | — | 发 SIGTERM，等待退出 | 0 |
| `version` | — | 打印版本/commit/构建时间/go 版本 | 0 |

**`--month` 的取值**：`YYYY-MM` | `prev` | `current`。跨平台，不用 `date -d`。

### 6.3 月份意图的互斥规则

`--month` / `--from --to` / `--missing-only` 三者**互斥**，同时给多个 → 退出码 3 并说明。

`--missing-only` 单独使用时：遍历 `tables[].partition.month_range`，跳过 `VERIFIED`/`PURGED` 的月份。

---

## 7. 退出码

| 码 | 含义 | 典型场景 | 该不该告警 |
|---|---|---|---|
| 0 | 成功 | | 否 |
| 1 | 未分类错误 | 代码 bug | 是 |
| 2 | **校验失败** | 行数/边界/null/抽样不一致 | 是（最高优先级） |
| 3 | 配置错误 | YAML 语法、字段非法、参数互斥 | 否（改配置） |
| 4 | 源端不可用/权限不足 | 连不上、无 SELECT、全表扫被拒 | 是 |
| 5 | 锁冲突 | 已有实例在跑 | 否 |
| 6 | 磁盘空间不足 | `out_dir` 余量 < 预估 × 1.5 | 是 |
| 7 | **前置条件不满足** | purge 闸门未过、缺 `--force/--yes/--reason`、`allow_force=false` | 是 |
| 8 | 部分失败 | 多表批量里部分表失败 | 是 |
| 9 | 被信号中断 | SIGTERM/SIGINT | 否 |
| 10 | 未实现 | `restore` 等 | 否 |

---

## 8. 测试规格

### 8.1 单测（`go test ./...`，不依赖外部服务）

必须覆盖：

| 包 | 用例 | 断言要点 |
|---|---|---|
| `partition` | §5.2 表里全部 6 条 | 边界、时区、fire_time 优先 |
| `config` | 未知字段、`${ENV:}` 缺失、月份互斥、`where` 含 DML | 全部返回 error |
| `verify` | 用 fixture parquet 造 rows±1、边界越界、null 数差 1 | 分别命中对应 Diff.Kind |
| `purge` | `pending`/`failed`/陈旧校验时间/缺 `--reason` | 全部拒绝，退出码 7 |
| `sink` | 写 1000 行含 null、读回逐字段比对 | 值、类型、null 位一致 |
| `sink` | schema 列顺序与声明顺序不同 | 数据落到正确列（**最关键的一条单测**） |
| `schema` | §5.7 两表的每个类型 | 生成的 Node 的 `Type().String()` 与预期一致 |
| `manifest` | 追加/覆盖语义、`--rebuild` 缺 jsonl | 取最后一条 |

### 8.2 集成测试（`test/docker-compose.yml`，标 `//go:build integration`）

```yaml
services:
  mysql:
    image: mysql:8.0
    environment: { MYSQL_ROOT_PASSWORD: root, MYSQL_DATABASE: appdb }
    ports: ["3307:3306"]
  mongo:
    image: mongo:7
    ports: ["27018:27017"]
```

固定数据集（脚本生成，保证可复现）：

- MySQL `orders`：2024-11 ~ 2025-03 五个月，每月 20000 行，含 `decimal(18,2)`、`datetime`、`varchar`、可空列、100 行 NULL
- MySQL `orders_big`：单月 100 万行（压测用，`//go:build benchmark`）
- Mongo `app_logs`：3 个月，每月 10000 文档，含 Decimal128、嵌套文档、数组、ObjectID

集成用例清单：

1. `export --month 2025-01` → 文件存在、footer 行数 == 源端 COUNT、manifest 末条为 `VERIFIED`
2. 改源端 1 行（`UPDATE ... SET name='x'`）后 `verify --month 2025-01 --level count_range` → 退出码 2
3. 中途 `kill -9` → `--resume` → 行数与源端一致、无重复
4. 同月连跑 3 次 → 文件 sha256 一致（幂等）
5. 加列后跑新月份 → `schema_v2.json` 出现，旧月份文件仍可读
6. `purge --plan` → 不删任何行
7. `purge --yes`（校验一致）→ 源端窗口 COUNT=0、manifest `PURGED`、parquet sha256 不变
8. `purge --yes`（人为造差异）→ 退出码 7，行数不变
9. `purge --force --yes --reason x` → 删除成功，`purge.jsonl` 有 force/reason
10. `serve --daemon` + 2 分钟后触发的 job → 自动执行

### 8.3 交付前的手工验收（`test/ACCEPTANCE.md` 清单）

按产品方案 §19 的 28 条逐项打勾，重点：`ldd` 静态、`--json` 输出结构、退出码正确。

---

## 9. 里程碑任务卡

**执行纪律**：一次只做一张卡；卡内全部验收命令通过才算完成；完成后打 `git tag mN`。不允许跳卡、不允许并行多卡。

---

### M0 · 骨架与构建（预计 0.5 天）

**要建的文件**
```
go.mod  go.sum  Makefile  .gitignore  AGENTS.md
main.go
internal/config/config.go
internal/config/config_test.go
internal/clock/clock.go
internal/infra/log.go
cmd/version.go  cmd/doctor.go
config/config.example.yaml
```

**实现要点**
- `main.go`：`flag.NewFlagSet` 按子命令分发，未知子命令打印 usage 后退出码 3
- `config.Load`：`KnownFields(true)`、`${ENV:}` 展开、默认值、§5.1 校验
- `log.New`：slog JSON → 文件 + stderr
- `doctor`：此时只做配置校验 + 文件可写 + 目录创建，**不含任何 DB 逻辑**

**验收**
```bash
make verify                                   # gofmt/vet/test 全绿
make linux-amd64 && ldd dist/archive-linux-amd64   # 显示 not a dynamic executable
./archive version                              # 打印版本
./archive doctor --config config/config.example.yaml  # 退出码 0（此时不连库）
./archive unknown-cmd; echo $?                 # 3
```
**禁止**：写任何 DB 相关代码。

---

### M1 · MySQL 导出 → Parquet（预计 3 天，工作量最大）

**要建的文件**
```
internal/partition/partition.go + _test.go
internal/infra/throttle.go  internal/infra/checkpoint.go  internal/infra/lock.go  internal/infra/retry.go
internal/schema/mapping_mysql.go  internal/schema/snapshot.go  internal/schema/parquet_schema.go
internal/source/source.go（接口）  internal/source/mysql.go
internal/sink/parquet.go + _test.go
internal/manifest/manifest.go
internal/executor/executor.go
cmd/plan.go  cmd/export.go
test/docker-compose.yml  test/gen_mysql_data.sh
```

**必须先写的单测**（写完再写实现，否则会返工）
1. `partition` 的 6 条用例
2. `sink` 的"列顺序与声明顺序不同"用例——用 `parquet.Group{"z":..., "a":...}`，写 3 行，读回断言值在正确列

**实现顺序**
1. `partition`（纯函数，最快有反馈）
2. `schema.BuildParquetSchema`（照 §5.7 表）
3. `sink`（照 §5.6 骨架，先跑通单测再改）
4. `source/mysql` `Count` + `Extract`
5. `executor.Export`（串起来）
6. `manifest` 追加
7. `plan` 子命令

**验收**
```bash
docker compose -f test/docker-compose.yml up -d
bash test/gen_mysql_data.sh
./archive doctor                       # 连库 + 索引检查通过
./archive plan --month 2025-01         # 打印预估行数/字节
./archive export --month 2025-01       # 退出码 0
ls out/mysql_main/appdb/orders/year=2025/month=01/   # part-0001.parquet + _manifest.json
./archive export --month 2025-01       # 再跑一次，sha256 不变
```
**关键断言**：导出后 `manifest --list` 里 `archived_rows` 必须等于源端 `SELECT COUNT(*)`。

**禁止**：加 Mongo 代码、加调度器、加 purge。

---

### M2 · 三档校验（预计 2 天）

**要建的文件**：`internal/verify/verify.go + _test.go`、`cmd/verify.go`

**实现要点**：照 §5.8。**注意**：string 列 min/max 只 WARN，硬判据只有 rows/null/时间边界。

**验收**
```bash
./archive verify --month 2025-01 --level count          # < 1s
./archive verify --month 2025-01 --level count_range    # 与源端一致
mysql -e "UPDATE orders SET name='x' WHERE id=1;"
./archive verify --month 2025-01 --level count_range; echo $?   # 2，且 Diff 里 columns 指出 name 的 null 数变化
```
**禁止**：为了"证明校验有效"而放宽判据。

---

### M3 · Mongo 适配（预计 2 天）

**要建的文件**：`internal/schema/mapping_bson.go`、`internal/source/mongo.go`、`internal/schema/infer.go + _test.go`

**验收**
```bash
./archive export --table app_logs --month 2025-01
./archive verify --table app_logs --month 2025-01 --level count_range
# 断言：Decimal128 列是 string，值形如 "123.45"（不是 123.44999999999999）
# 断言：嵌套 document 列是 JSON string
```
**禁止**：为 Mongo 单独写一套 sink。

---

### M4 · 断点续传 + 限速 + 自适应（预计 1.5 天）

**要建的文件**：改 `source/mysql.go`（resume 逻辑）、`infra/throttle.go`（自适应）、`cmd/export.go`（`--resume`）

**验收**
```bash
# 大表中途杀
./archive export --table orders_big --month 2025-02 & PID=$!; sleep 5; kill -9 $PID
ls out/**/orders_big/year=2025/month=02/    # 只有 .tmp，无正式文件
./archive export --table orders_big --month 2025-02 --resume
# 断言：总行数 == 源端，且无重复主键
```
**禁止**：让 `--resume` 在没有 checkpoint 时"从头重跑但保留旧文件"（必须报错或清理）。

---

### M5 · 内置调度器（预计 2.5 天）

**要建的文件**：`internal/scheduler/{cron,misfire,joblog}.go + _test.go`、`internal/infra/daemon.go`、`cmd/{serve,status,stop}.go`、`scripts/archive.service`

**验收**
```bash
# 1. 到点触发
./archive serve --daemon
# 配置里加一个 "*/2 * * * *" 的 verify job，等 3 分钟，看 jobs.jsonl 有 OK 记录
./archive status      # 显示下次触发时间
./archive stop

# 2. 补跑用 fire_time（核心用例，必须单测覆盖）
# 单测：假时钟停在 2025-01-01 01:30，job schedule "30 1 1 * *"，last_fire=2024-12-01
# 断言：补跑的 FireTime == 2025-01-01T01:30，month:prev 解析为 2024-12
```
**禁止**：用 `time.Now()` 计算 `prev`。

---

### M6 · purge（预计 3 天）

**要建的文件**：`internal/purge/{gate,plan,audit}.go + _test.go`、`internal/source/purge_mysql.go`、`internal/source/purge_mongo.go`、`cmd/purge.go`

**实现顺序**：`--plan` 全通 → 闸门单测全通 → 分批删除 → 审计 → `--force`

**验收**：§8.2 的 6/7/8/9 四条集成用例全过，外加：
```bash
./archive purge --month 2025-01                 # 非 TTY 无 --yes → 7
./archive purge --month 2025-01 --yes --force   # 缺 reason → 7
./archive purge --month 2025-06 --yes           # 当月/上月 → 7（min_month_age）
```
**禁止**：
- 在 `--plan` 阶段执行任何 DELETE
- 把 force 判断放到闸门之后（必须最先判断）
- 删除 `out/` 下任何文件

---

### M7 · 打磨与交付（预计 2 天）

**要做的事**
```
internal/manifest 的 --snapshot / --rebuild
cmd/compact.go（MergeRowGroups）  cmd/views.go  cmd/query.go
scripts/pack.sh（打 tar，含二进制 + example config + README）
README.md（部署、配置、故障排查、**不可回滚声明**）
scripts/crontab.example
test/ACCEPTANCE.md（28 条逐项打勾结果）
压测报告：1 亿行表的实际吞吐与内存峰值
```

**验收**：`bash scripts/pack.sh` 出的 tar 拷到干净 Linux（或 docker `ubuntu:20.04`）解压后：
```bash
./archive version && ./archive doctor --config config.yaml
./archive export --month 2025-01     # 只改 config 就能跑
```

---

## 10. 交付前自检

逐条打勾，缺一条不发版。

- [ ] `make verify` 全绿，`gofmt -l .` 无输出
- [ ] `CGO_ENABLED=0 GOOS=linux GOARCH=amd64 make linux-amd64` 成功，`ldd` = not a dynamic executable
- [ ] `GOFLAGS=-mod=vendor GOPROXY=off make linux-amd64` 也能编译（离线构建）
- [ ] `go.mod` 直接依赖恰好 7 个，无新增
- [ ] 所有 `internal/` 包里没有 `os.Exit`、没有 `panic`、没有裸 `time.Now()`
- [ ] 所有写文件的地方都是 `.tmp` + rename
- [ ] `archived_rows` 全部来自 footer（grep 确认没有从内存计数直接赋值）
- [ ] 任何 SQL 拼接处都有参数化（grep 查 `fmt.Sprintf` 里带表名/where 的地方，逐个确认白名单）
- [ ] purge 四条闸门各有单测，且"闸门 3 用 rec.FireTime 而非 now"有专门断言
- [ ] README 显著位置写明 **purge 不可回滚，v1 无 restore**
- [ ] 28 条验收项全部打勾并留记录

---

## 11. 已知坑速查（踩到时先看这里）

| 症状 | 原因 | 解法 |
|---|---|---|
| 数据串列（id 列里是 name 的值） | 按声明顺序填 `parquet.Row` | 用 `schema.Columns()` 建 name→index 映射（§5.6 事实 1） |
| 某列全是 null | optional 列用了 def level 0 | 非空值用 `Level(0, 1, ci)`（§5.6 事实 3） |
| `index out of range` in WriteRows | `parquet.Row` 长度 != 叶子列数 | `make(parquet.Row, len(colIdx))` |
| `parquet.Leaf(parquet.Timestamp(...))` 编译错 | Timestamp 返回 Node 不是 Type | 直接 `parquet.Timestamp(parquet.Microsecond)` |
| parquet 文件读不了 | 没调 `writer.Close()` | 所有错误路径也要 Close（defer 或显式） |
| 恢复后主键变成浮点 | checkpoint JSON 往返丢精度 | 只用 `LastKeyRaw []string` |
| purge 永远删不完 | 中途重跑了闸门 3 | 用 `--resume` + 快照里的 expected |
| 补跑归档了错误的月份 | `prev` 相对 `now` 算 | 传 `FireTime` 进 `partition.Solve` |
| 限速不生效、还是打满主库 | `WaitN` 的 n 超过 burst 被截断 | 拆成多次 WaitN（§5.3） |
| 从库延迟爆表 | 长事务 | 每批独立隐式事务，不开显式事务 |
| 大数据 OOM | batch 无上限 | batch 由 `batch_rows` 控制，emit 后立即释放 |
| `sql.RawBytes` 值错乱 | 下次 `Next()` 后失效 | emit 前拷贝 |
| 调度任务重复执行 | 没加 `SkipIfStillRunning` | 用 cron Chain |
| 优雅停止后文件损坏 | 没等 `writer.Close()` | 停止流程必须走 Close，超时才 SIGKILL（此时是 .tmp） |

---

## 12. 附录：parquet-go v0.31.0 实测事实

以下均在 Go 1.25.5 / darwin-arm64 / parquet-go v0.31.0 实测。**不要凭其他版本的记忆改这些结论。**

### 12.1 可用的构造器

```go
// Type 常量（要 required 列时，用 parquet.Leaf() 包一层）
parquet.BooleanType  parquet.Int32Type  parquet.Int64Type  parquet.FloatType
parquet.DoubleType   parquet.ByteArrayType  parquet.FixedLenByteArrayType

// Node 构造（返回 Node，可直接放进 Group，或再套 Optional/Repeated）
parquet.Leaf(typ Type) Node            // 把 Type 包装成 required Node
parquet.String() Node                  // 内部就是 Leaf(&stringType{}) → required，不是 optional
parquet.Int(bitWidth int) Node         // 内部就是 Leaf(integerType(...)) → required，带 signed Int 逻辑类型
parquet.Uint(bitWidth int) Node        // 同上，unsigned
parquet.Timestamp(unit TimeUnit) Node  // = TimestampAdjusted(unit, true)，isAdjustedToUTC=true
parquet.Date() Node                    // int32 days since epoch
parquet.Decimal(scale, precision int, typ Type) Node
parquet.JSON() Node  parquet.UUID() Node  parquet.Enum() Node
parquet.List(of Node) Node  parquet.Map(key, value Node) Node
parquet.Optional(node Node) Node  parquet.Repeated(node Node) Node  parquet.Required(node Node) Node
```

**两个容易混的点（都已在源码核实）：**

1. `parquet.Int(n)` / `parquet.String()` 返回的是**已经包好的 required Node**，再套 `parquet.Leaf()` 会编译失败（`Leaf` 只吃 `Type`）。
2. `parquet.Timestamp(unit)` 设的是 `isAdjustedToUTC = true`，语义是"这个 int64 是 UTC 瞬间"。这与我们的设计（存 UTC epoch micros）一致，**不要**改成 `TimestampAdjusted(unit, false)`（那是本地墙钟语义，跨时区查询会错）。

### 12.2 schema 构建与列顺序

```go
schema := parquet.NewSchema("row", parquet.Group{
	"id":         parquet.Leaf(parquet.Int64Type),
	"name":       parquet.Optional(parquet.String()),
	"created_at": parquet.Timestamp(parquet.Microsecond),
})
// 实测输出（5 次调用完全一致）：
// schema.Columns() = [[created_at] [id] [name]]
// schema.Fields()  = [created_at(required) id(required) name(optional)]
```

**`parquet.Group` 是 `map[string]Node`，所以列顺序被规范化为字典序，且稳定。** 声明顺序完全不可依赖。

### 12.3 写入

```go
w := parquet.NewWriter(file, schema,
	parquet.Compression(&parquet.Zstd),
	parquet.MaxRowsPerRowGroup(300),   // 实测生成 4 个 row group（300+300+300+100）
)
row := make(parquet.Row, len(schema.Columns()))
row[colIdx["id"]]         = parquet.Int64Value(1).Level(0, 0, colIdx["id"])
row[colIdx["name"]]       = parquet.ValueOf("user-0001").Level(0, 1, colIdx["name"]) // optional 非空
// null: parquet.NullValue().Level(0, 0, colIdx["name"])
_, err := w.WriteRows([]parquet.Row{row})
err = w.Close()   // 必调，否则无 footer
```

`parquet.Value` 可用构造器：`ValueOf(v any)`、`Int64Value(int64)`、`Int32Value(int32)`、`ByteArrayValue([]byte)`、`BooleanValue(bool)`、`FloatValue`、`DoubleValue`、`NullValue()`。

### 12.4 读 footer

```go
f, _ := os.Open(path); defer f.Close()
st, _ := f.Stat()
pf, err := parquet.OpenFile(f, st.Size())
rows := pf.NumRows()                        // int64，所有 row group 之和
for _, rg := range pf.Metadata().RowGroups {
	_ = rg.NumRows                          // int64 字段（不是方法）
	for _, cc := range rg.Columns {
		_ = cc.MetaData.PathInSchema        // []string，扁平表长度 1
		_ = cc.MetaData.NumValues           // int64，含 null 的个数
		_ = cc.MetaData.Codec               // 实测 ZSTD
		s := cc.MetaData.Statistics         // format.Statistics
		_ = s.NullCount                     // int64
		_ = s.MinValue                      // []byte，PLAIN 编码
		_ = s.MaxValue                      // []byte
	}
}
```

`format.Statistics` 的完整字段（v0.31.0）：`Max, Min []byte`（deprecated）、`NullCount int64`、`DistinctCount int64`、`MaxValue, MinValue []byte`。实测 `grep -rn "Exact" format/*.go` 无结果。

**没有 `IsMinValueExact` / `IsMaxValueExact`** —— 该版本不解析 Parquet 规范的这两个字段。因此 §5.8 的降级策略是必须的。

### 12.5 读回数据（校验抽样用）

```go
r := parquet.NewReader(f)      // f 实现 io.ReaderAt
defer r.Close()
buf := make([]parquet.Row, 100)
for {
	n, err := r.ReadRows(buf)
	if n == 0 && err != nil { break }
	for i := 0; i < n; i++ {
		row := buf[i]
		for j, v := range row {
			v.DefinitionLevel()  // 0 = null（optional 列）
			v.Kind()             // parquet.Int64 / ByteArray / ...
			v.Int64() / v.ByteArray() / v.String()
		}
	}
}
r.SeekToRow(int64(n))   // 跳行
```

### 12.6 依赖树（vendor 体积参考）

`parquet-go v0.31.0` 的传递依赖：`pierrec/lz4/v4`、`twpayne/go-geom`、`google.golang.org/protobuf`、`golang.org/x/sys`。全部纯 Go，`CGO_ENABLED=0` 可编译。预计 `vendor/` 约 25–35 MB，二进制 22–28 MB。

---

## 13. 交接说明

### 13.1 给 CodeBuddy 的开场指令

把下面这段贴给它（或直接让它读本文件）：

```
你要实现一个 Go 项目，规格见 duckdb-archive-实施规格书-v1.0.md，项目约定见 AGENTS.md。

规则：
1. 先读 AGENTS.md 的十条铁律，再读实施规格书 §1-§4。
2. 然后只读当前里程碑对应的章节，不要通读全文。
3. 一次只做一个里程碑（M0→M7），完成一张卡的全部验收命令后停下来等我确认。
4. 遇到规格书与你的直觉冲突，停下来问我，不要自行决定。
5. 不允许新增第三方依赖。
6. 关键 API 用法以 §12 实测事实为准，不要凭记忆写。

现在开始 M0。
```

### 13.2 评审时优先看什么

| 优先级 | 看什么 | 为什么 |
|---|---|---|
| P0 | `sink/parquet.go` 的列映射与 level | 写错是静默错误，数据看着正常但列是错的 |
| P0 | `purge/gate.go` 的窗口来源 | 用了 `now` 而不是 `rec.FireTime` 会删错月 |
| P1 | `partition.Solve` 的单测 | 所有月份逻辑的地基 |
| P1 | `archived_rows` 的来源 | 必须来自 footer |
| P2 | SQL 拼装的参数化 | 注入风险 |
| P2 | `.tmp` + rename 是否到处都有 | 中断后的文件完整性 |

### 13.3 本规格书没覆盖、需要现场决定的

1. **MySQL 从库的实际可用性**——没有从库时把 `throttle.rows_per_sec` 降到 3000，并在 `doctor` 里提示
2. **purge 账号的真实权限边界**——申请下来后先用 `doctor` 验一遍，把 `SHOW GRANTS` 输出留档
3. **实际表量级**——M1 完成后用真实表校准 `batch_rows` 与 `row_group_max_bytes`
4. **是否加最小 restore**——若不接受"不可回滚"，需追加 M8（整月回灌到临时表，约 3 天）
