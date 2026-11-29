package purge

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"duckdb-archive/internal/config"
	"duckdb-archive/internal/source"
)

// ExecOptions 控制分批删除。
type ExecOptions struct {
	BatchRows     int
	SleepMS       int
	MaxRowsPerRun int64
	AllowLarge    bool
	LagLimit      time.Duration
	LagEvery      int
}

// ExecResult 是删除结果。
type ExecResult struct {
	Deleted int64
	Batches int
	Status  string
}

// Execute 按主键分批删除，直到删完或达到上限。
func Execute(ctx context.Context, p source.Purger, t *config.TableConfig, plan *Plan, opt ExecOptions, logger *slog.Logger) (ExecResult, error) {
	res := ExecResult{Status: "PURGE_PARTIAL"}
	if opt.BatchRows <= 0 {
		opt.BatchRows = 500
	}
	if opt.LagEvery <= 0 {
		opt.LagEvery = 10
	}
	if logger == nil {
		logger = slog.Default()
	}
	keyCols := t.Cursor.KeyColumns
	if len(keyCols) != 1 {
		return res, fmt.Errorf("purge 只支持单列主键，当前 %d 列", len(keyCols))
	}
	var lastKey string
	for {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		keys, err := p.DeletePlan(ctx, t, plan.Window, t.Where, lastKey, opt.BatchRows)
		if err != nil {
			return res, err
		}
		if len(keys) == 0 {
			break
		}
		affected, err := p.DeleteBatch(ctx, t, keys)
		if err != nil {
			return res, err
		}
		if affected != int64(len(keys)) {
			return res, fmt.Errorf("批内删除数不符: 计划 %d 实际 %d（可能有外键/触发器）", len(keys), affected)
		}
		res.Deleted += affected
		res.Batches++
		lastKey = keys[len(keys)-1]
		if res.Deleted >= opt.MaxRowsPerRun && !opt.AllowLarge {
			return res, fmt.Errorf("本次已删除 %d 行，达到 purge.max_rows_per_run=%d；确认可加 --allow-large", res.Deleted, opt.MaxRowsPerRun)
		}
		if res.Batches%opt.LagEvery == 0 {
			if lag, err := p.ReplicaLag(ctx); err == nil && opt.LagLimit > 0 && lag > opt.LagLimit {
				logger.Warn("从库延迟超阈值，暂停删除", "lag", lag, "limit", opt.LagLimit)
				if err := waitLag(ctx, p, opt.LagLimit, logger); err != nil {
					return res, err
				}
			}
		}
		if opt.SleepMS > 0 {
			select {
			case <-ctx.Done():
				return res, ctx.Err()
			case <-time.After(time.Duration(opt.SleepMS) * time.Millisecond):
			}
		}
	}
	// 收尾对账：再取一批，确认已删空。
	left, err := p.DeletePlan(ctx, t, plan.Window, t.Where, lastKey, 1)
	if err != nil {
		return res, err
	}
	if len(left) == 0 {
		res.Status = "PURGED"
	}
	return res, nil
}

func waitLag(ctx context.Context, p source.Purger, limit time.Duration, logger *slog.Logger) error {
	for {
		lag, err := p.ReplicaLag(ctx)
		if err == nil && lag <= limit {
			return nil
		}
		logger.Info("等待从库追上", "lag", lag)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
		}
	}
}
