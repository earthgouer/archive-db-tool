// Package purge 实现清理前的四道闸门、分批删除与审计。
package purge

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"duckdb-archive/internal/clock"
	"duckdb-archive/internal/config"
	"duckdb-archive/internal/manifest"
	"duckdb-archive/internal/partition"
	"duckdb-archive/internal/source"
)

// ErrGateFailed 表示 purge 闸门未通过。
var ErrGateFailed = errors.New("purge 闸门未通过")

// Plan 是通过闸门后的清理计划。
type Plan struct {
	Table        string
	Month        string
	Window       partition.Window
	ArchivedRows int64
	SourceRows   int64
	Files        []manifest.FileRecord
	AccountMode  string
	Warnings     []string
}

// Checker 执行四道闸门。
type Checker struct {
	Cfg   *config.Config
	Clock clock.Clock
	Log   *slog.Logger
	Force bool
}

// WindowOf 用记录里的 month 与 fire_time 求解窗口（禁止用 now 推导月份）。
func WindowOf(rec *manifest.Record, loc *time.Location, now time.Time) (partition.Window, error) {
	ws, err := partition.Solve(partition.MonthSpec{Month: rec.Month, FireTime: rec.FireTime}, now, loc)
	if err != nil {
		return partition.Window{}, err
	}
	if len(ws) != 1 {
		return partition.Window{}, fmt.Errorf("期望 1 个窗口，得到 %d", len(ws))
	}
	return ws[0], nil
}

// Check 依次执行四道闸门。
func (c *Checker) Check(ctx context.Context, src source.Source, t *config.TableConfig, rec *manifest.Record) (*Plan, error) {
	now := c.Clock.Now()
	loc := c.Cfg.Location
	if t.Partition.Timezone != "" {
		l, err := time.LoadLocation(t.Partition.Timezone)
		if err != nil {
			return nil, gateErr("partition.timezone 无法加载: %v", err)
		}
		loc = l
	}
	w, err := WindowOf(rec, loc, now)
	if err != nil {
		return nil, gateErr("计算窗口失败: %v", err)
	}
	plan := &Plan{Table: t.Name, Month: rec.Month, Window: w, ArchivedRows: rec.ArchivedRows}

	// 闸门 0：月份年龄（与闸门 1 同属前置条件）。
	age := (now.Year()-w.Year)*12 + int(now.Month()-w.Month)
	if age < c.Cfg.Purge.MinMonthAge {
		return nil, gateErr("月份 %s 距今 %d 个月，小于 purge.min_month_age=%d", rec.Month, age, c.Cfg.Purge.MinMonthAge)
	}

	// 闸门 1：归档状态与校验新鲜度。
	if rec.Status != manifest.StatusVerified && rec.Status != manifest.StatusPurgePartial {
		return nil, gateErr("归档状态为 %s，只有 VERIFIED/PURGE_PARTIAL 才允许清理", rec.Status)
	}
	if rec.VerifyAt == nil {
		return nil, gateErr("记录缺少 verify_at，无法判断校验新鲜度")
	}
	maxAge, err := config.ParseDuration(c.Cfg.Purge.MaxVerifyAge)
	if err != nil {
		return nil, gateErr("purge.max_verify_age 非法: %v", err)
	}
	if now.Sub(*rec.VerifyAt) > maxAge {
		return nil, gateErr("上次校验在 %s，已超过 purge.max_verify_age=%s", rec.VerifyAt.Format(time.RFC3339), c.Cfg.Purge.MaxVerifyAge)
	}

	// 闸门 2：归档文件可读且 sha256 一致。
	requireSHA := config.BoolOr(c.Cfg.Purge.RequireParquetSHA256, true)
	for _, f := range rec.Files {
		path := filepath.Join(c.Cfg.OutDir, rec.Dir, f.Name)
		sum, _, err := fileSHA256(path)
		if err != nil {
			return nil, gateErr("归档文件 %s 不可读: %v", f.Name, err)
		}
		if requireSHA && f.SHA256 != "" && sum != f.SHA256 {
			return nil, gateErr("归档文件 %s 的 sha256 与 manifest 不一致", f.Name)
		}
	}
	plan.Files = rec.Files

	// 闸门 3：重新 COUNT，账必须对上（force 时降级为 WARN）。
	n, err := src.Count(ctx, t, w)
	if err != nil {
		return nil, gateErr("源端 COUNT 失败: %v", err)
	}
	plan.SourceRows = n
	if n != rec.ArchivedRows {
		msg := fmt.Sprintf("源端行数 %d 与归档行数 %d 不一致", n, rec.ArchivedRows)
		if !c.Force {
			return nil, gateErr("%s（确认无误可加 --force --reason）", msg)
		}
		plan.Warnings = append(plan.Warnings, msg+"（force 继续）")
	}

	// 闸门 4：账号权限边界。
	// 双账号模式（默认）：归档账号必须不能 DELETE，清理交给独立账号。
	// 单账号模式（purge.require_readonly_archive=false）：归档与清理共用一个读写账号，
	//   此时改为要求该账号确实能 DELETE，避免删到一半才发现没有权限。
	prober, ok := src.(interface {
		CanDelete(ctx context.Context, t *config.TableConfig) (bool, error)
	})
	if !ok {
		return nil, gateErr("数据源不支持 DELETE 权限探测")
	}
	canDelete, err := prober.CanDelete(ctx, t)
	if err != nil {
		return nil, gateErr("DELETE 权限探测失败: %v", err)
	}
	requireRO := config.BoolOr(c.Cfg.Purge.RequireReadOnlyArchive, true)
	shared := !requireRO && srcSharesArchiveAccount(c.Cfg, t.Source)
	switch {
	case requireRO && canDelete:
		return nil, gateErr("归档账号竟然可以执行 DELETE，要求只读；单账号部署请设置 purge.require_readonly_archive=false")
	case shared && !canDelete:
		return nil, gateErr("单账号模式下归档账号即清理账号，但它没有 DELETE 权限，清理会失败")
	case shared:
		plan.AccountMode = "single"
		plan.Warnings = append(plan.Warnings, "单账号模式：归档账号同时具备 DELETE 权限，清理范围完全依赖闸门 1-3 与审计")
	case requireRO:
		plan.AccountMode = "dual"
	default:
		plan.AccountMode = "custom"
	}
	return plan, nil
}

// srcSharesArchiveAccount 判断该源的清理账号是否复用归档账号。
func srcSharesArchiveAccount(cfg *config.Config, sourceName string) bool {
	sc, ok := cfg.Sources[sourceName]
	if !ok || sc.Purge == nil || !sc.Purge.Enabled {
		return false
	}
	return sc.Purge.SharesArchiveAccount(sc)
}

func gateErr(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrGateFailed, fmt.Sprintf(format, args...))
}

func fileSHA256(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}
