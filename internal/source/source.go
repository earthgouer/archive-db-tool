// Package source 定义数据源接口与通用数据类型。
package source

import (
	"context"
	"time"

	"duckdb-archive/internal/config"
	"duckdb-archive/internal/infra"
	"duckdb-archive/internal/partition"
)

// ColumnMeta 是源列元数据，按源顺序返回。
type ColumnMeta struct {
	Name     string
	DBType   string // "bigint" / "varchar(64)" / "datetime" ...
	Nullable bool
	Unsigned bool
	IsPK     bool
	Ordinal  int
}

// Batch 是一批源数据。Rows 中的值类型由 Source 保证，sink 只做 Parquet 编码。
type Batch struct {
	Columns []string
	Rows    [][]any
	Bytes   int64
}

// SampleRow 是抽样比对返回的源端行，Columns 与 Values 一一对应。
type SampleRow struct {
	Columns []string
	Values  []any
}

// Purger 是清理专用接口（独立连接、独立账号）。
type Purger interface {
	Ping(ctx context.Context) error
	// DeletePlan 返回本批待删主键（升序），空表示删完。
	DeletePlan(ctx context.Context, t *config.TableConfig, w partition.Window,
		where string, afterKey string, limit int) (keys []string, err error)
	// DeleteBatch 删除指定主键，返回实际影响行数。
	DeleteBatch(ctx context.Context, t *config.TableConfig, keys []string) (int64, error)
	RecoveredKey(ctx context.Context, t *config.TableConfig, w partition.Window) (string, error)
	ReplicaLag(ctx context.Context) (time.Duration, error)
	Close() error
}

// Source 是只读源接口。
type Source interface {
	Name() string
	Ping(ctx context.Context) error
	// Columns 返回列元数据（按源顺序）。
	Columns(ctx context.Context, t *config.TableConfig) ([]ColumnMeta, error)
	// Count 返回窗口内行数。
	Count(ctx context.Context, t *config.TableConfig, w partition.Window) (int64, error)
	// Extract 按 keyset 分页拉取，每批调用一次 emit；batch 在回调返回后即失效。
	Extract(ctx context.Context, t *config.TableConfig, w partition.Window,
		resume *infra.Checkpoint, emit func(batch Batch) error) error
	// TimeBounds 返回窗口内时间列 min/max。
	TimeBounds(ctx context.Context, t *config.TableConfig, w partition.Window) (time.Time, time.Time, error)
	// NullCounts 返回窗口内每列 null 数（key=列名）。
	NullCounts(ctx context.Context, t *config.TableConfig, w partition.Window, cols []string) (map[string]int64, error)
	Close() error
}
