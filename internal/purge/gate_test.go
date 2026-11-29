package purge

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"duckdb-archive/internal/clock"
	"duckdb-archive/internal/config"
	"duckdb-archive/internal/infra"
	"duckdb-archive/internal/manifest"
	"duckdb-archive/internal/partition"
	"duckdb-archive/internal/schema"
	"duckdb-archive/internal/sink"
	"duckdb-archive/internal/source"
)

type fakeSource struct {
	count     int64
	canDelete bool
}

func (f *fakeSource) Name() string                   { return "fake" }
func (f *fakeSource) Ping(ctx context.Context) error { return nil }
func (f *fakeSource) Close() error                   { return nil }
func (f *fakeSource) Columns(ctx context.Context, t *config.TableConfig) ([]source.ColumnMeta, error) {
	return nil, nil
}
func (f *fakeSource) Count(ctx context.Context, t *config.TableConfig, w partition.Window) (int64, error) {
	return f.count, nil
}
func (f *fakeSource) Extract(ctx context.Context, t *config.TableConfig, w partition.Window, c *infra.Checkpoint, emit func(source.Batch) error) error {
	return nil
}
func (f *fakeSource) TimeBounds(ctx context.Context, t *config.TableConfig, w partition.Window) (time.Time, time.Time, error) {
	return time.Time{}, time.Time{}, nil
}
func (f *fakeSource) NullCounts(ctx context.Context, t *config.TableConfig, w partition.Window, cols []string) (map[string]int64, error) {
	return nil, nil
}
func (f *fakeSource) CanDelete(ctx context.Context, t *config.TableConfig) (bool, error) {
	return f.canDelete, nil
}

func fixedClock(t *testing.T) clock.Clock {
	t.Helper()
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	return clock.NewFake(time.Date(2026, 11, 15, 12, 0, 0, 0, loc))
}

func testCfg(t *testing.T) *config.Config {
	t.Helper()
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	yes := true
	return &config.Config{
		OutDir:   t.TempDir(),
		Location: loc,
		Purge: config.PurgeConfig{
			MinMonthAge: 2, MaxVerifyAge: "168h",
			RequireParquetSHA256: &yes,
		},
		Sources: map[string]config.SourceConfig{
			"main": {
				Type: "mysql", Host: "127.0.0.1", Port: 3307, User: "root", Database: "appdb",
				// 单账号部署：清理账号留空，复用归档账号。
				Purge: &config.PurgeAccount{Enabled: true},
			},
		},
	}
}

func testTable() *config.TableConfig {
	return &config.TableConfig{
		Name:      "orders",
		Source:    "main",
		Partition: config.PartitionConfig{By: "month", TimeColumn: "created_at"},
		Cursor:    config.CursorConfig{Mode: "keyset", KeyColumns: []string{"id"}},
	}
}

func fixtureRecord(t *testing.T, cfg *config.Config) *manifest.Record {
	t.Helper()
	dir := "mysql_main/appdb/orders/year=2024/month=11"
	full := filepath.Join(cfg.OutDir, dir)
	if err := os.MkdirAll(full, 0o755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(full, "part-0001.parquet")
	fields := []schema.Field{
		{Name: "id", DBType: "bigint", ParquetType: schema.TypeInt64},
		{Name: "created_at", DBType: "datetime", ParquetType: schema.TypeTimestamp},
	}
	w, err := sink.New(path, fields, sink.Options{})
	if err != nil {
		t.Fatal(err)
	}
	rows := [][]any{{int64(1), time.Date(2024, 11, 5, 0, 0, 0, 0, cfg.Location)}}
	if _, err := w.Write(context.Background(), source.Batch{Columns: []string{"id", "created_at"}, Rows: rows}); err != nil {
		t.Fatal(err)
	}
	n, err := w.Close()
	if err != nil {
		t.Fatal(err)
	}
	sum, size, err := fileSHA256(path)
	if err != nil {
		t.Fatal(err)
	}
	verified := time.Date(2026, 11, 15, 10, 0, 0, 0, cfg.Location)
	return &manifest.Record{
		Table: "orders", Month: "2024-11", Dir: dir, Status: manifest.StatusVerified,
		ArchivedRows: n, VerifyAt: &verified,
		Files: []manifest.FileRecord{{Name: "part-0001.parquet", Rows: n, Bytes: size, SHA256: sum}},
	}
}

func TestGateHappyPath(t *testing.T) {
	cfg := testCfg(t)
	rec := fixtureRecord(t, cfg)
	src := &fakeSource{count: rec.ArchivedRows}
	checker := &Checker{Cfg: cfg, Clock: fixedClock(t)}
	plan, err := checker.Check(context.Background(), src, testTable(), rec)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Window.Label() != "2024-11" || plan.SourceRows != rec.ArchivedRows {
		t.Fatalf("plan = %+v", plan)
	}
}

func TestGateRejectsUnverified(t *testing.T) {
	cfg := testCfg(t)
	rec := fixtureRecord(t, cfg)
	rec.Status = manifest.StatusExported
	checker := &Checker{Cfg: cfg, Clock: fixedClock(t)}
	_, err := checker.Check(context.Background(), &fakeSource{count: rec.ArchivedRows}, testTable(), rec)
	if !errors.Is(err, ErrGateFailed) {
		t.Fatalf("期望闸门失败，得到 %v", err)
	}
}

func TestGateRejectsStaleVerify(t *testing.T) {
	cfg := testCfg(t)
	rec := fixtureRecord(t, cfg)
	old := time.Date(2026, 10, 1, 0, 0, 0, 0, cfg.Location)
	rec.VerifyAt = &old
	checker := &Checker{Cfg: cfg, Clock: fixedClock(t)}
	if _, err := checker.Check(context.Background(), &fakeSource{count: rec.ArchivedRows}, testTable(), rec); !errors.Is(err, ErrGateFailed) {
		t.Fatalf("校验过旧应被拒绝，得到 %v", err)
	}
}

func TestGateRejectsRecentMonth(t *testing.T) {
	cfg := testCfg(t)
	rec := fixtureRecord(t, cfg)
	rec.Month = "2026-10" // 距 2026-11 只有 1 个月
	checker := &Checker{Cfg: cfg, Clock: fixedClock(t)}
	if _, err := checker.Check(context.Background(), &fakeSource{count: rec.ArchivedRows}, testTable(), rec); !errors.Is(err, ErrGateFailed) {
		t.Fatalf("min_month_age 应拒绝，得到 %v", err)
	}
}

func TestGateRejectsSHAMismatch(t *testing.T) {
	cfg := testCfg(t)
	rec := fixtureRecord(t, cfg)
	rec.Files[0].SHA256 = "deadbeef"
	checker := &Checker{Cfg: cfg, Clock: fixedClock(t)}
	if _, err := checker.Check(context.Background(), &fakeSource{count: rec.ArchivedRows}, testTable(), rec); !errors.Is(err, ErrGateFailed) {
		t.Fatalf("sha256 不一致应被拒绝，得到 %v", err)
	}
}

func TestGateRejectsCountMismatch(t *testing.T) {
	cfg := testCfg(t)
	rec := fixtureRecord(t, cfg)
	checker := &Checker{Cfg: cfg, Clock: fixedClock(t)}
	if _, err := checker.Check(context.Background(), &fakeSource{count: rec.ArchivedRows + 1}, testTable(), rec); !errors.Is(err, ErrGateFailed) {
		t.Fatalf("账不平时应被拒绝，得到 %v", err)
	}
	checker.Force = true
	plan, err := checker.Check(context.Background(), &fakeSource{count: rec.ArchivedRows + 1}, testTable(), rec)
	if err != nil {
		t.Fatalf("force 时应继续: %v", err)
	}
	if len(plan.Warnings) == 0 {
		t.Fatal("force 时应记录 WARN")
	}
}

func TestGateRejectsDeletePermission(t *testing.T) {
	cfg := testCfg(t)
	rec := fixtureRecord(t, cfg)
	checker := &Checker{Cfg: cfg, Clock: fixedClock(t)}
	if _, err := checker.Check(context.Background(), &fakeSource{count: rec.ArchivedRows, canDelete: true}, testTable(), rec); !errors.Is(err, ErrGateFailed) {
		t.Fatalf("归档账号可 DELETE 应被拒绝，得到 %v", err)
	}
}

// 单账号模式：归档账号可 DELETE 属预期，闸门放行但留 WARN。
func TestGateSingleAccountAllowsDelete(t *testing.T) {
	cfg := testCfg(t)
	no := false
	cfg.Purge.RequireReadOnlyArchive = &no
	rec := fixtureRecord(t, cfg)
	checker := &Checker{Cfg: cfg, Clock: fixedClock(t)}
	plan, err := checker.Check(context.Background(), &fakeSource{count: rec.ArchivedRows, canDelete: true}, testTable(), rec)
	if err != nil {
		t.Fatalf("单账号模式应放行: %v", err)
	}
	if len(plan.Warnings) == 0 {
		t.Fatal("单账号模式应记录 WARN")
	}
}

// 单账号模式下复用归档账号却没有 DELETE 权限，清理必然失败，必须提前拦住。
func TestGateSingleAccountRequiresDelete(t *testing.T) {
	cfg := testCfg(t)
	no := false
	cfg.Purge.RequireReadOnlyArchive = &no
	rec := fixtureRecord(t, cfg)
	checker := &Checker{Cfg: cfg, Clock: fixedClock(t)}
	if _, err := checker.Check(context.Background(), &fakeSource{count: rec.ArchivedRows, canDelete: false}, testTable(), rec); !errors.Is(err, ErrGateFailed) {
		t.Fatalf("单账号无 DELETE 权限应被拒绝，得到 %v", err)
	}
}

// 闸门 3 的窗口必须来自记录的 month，而不是当前时间。
func TestWindowUsesRecordMonthNotNow(t *testing.T) {
	cfg := testCfg(t)
	loc := cfg.Location
	rec := &manifest.Record{Month: "2024-12", FireTime: time.Date(2025, 1, 1, 1, 30, 0, 0, loc)}
	now := time.Date(2026, 11, 15, 0, 0, 0, 0, loc)
	w, err := WindowOf(rec, loc, now)
	if err != nil {
		t.Fatal(err)
	}
	if w.Label() != "2024-12" {
		t.Fatalf("窗口 = %s, want 2024-12", w.Label())
	}
	if w.End.Sub(w.Start) != 31*24*time.Hour {
		t.Fatalf("窗口长度异常: %v", w.End.Sub(w.Start))
	}
}
