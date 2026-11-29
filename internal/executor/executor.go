// Package executor 是 CLI 与调度器共用的唯一执行入口。
package executor

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"duckdb-archive/internal/clock"
	"duckdb-archive/internal/config"
	"duckdb-archive/internal/exitcode"
	"duckdb-archive/internal/infra"
	"duckdb-archive/internal/manifest"
	"duckdb-archive/internal/partition"
	"duckdb-archive/internal/purge"
	"duckdb-archive/internal/schema"
	"duckdb-archive/internal/sink"
	"duckdb-archive/internal/source"
	"duckdb-archive/internal/verify"
)

// Task 是一次执行的完整意图。
type Task struct {
	Action      string
	Month       string
	From        string
	To          string
	Tables      []string
	MissingOnly bool
	Resume      bool
	DryRun      bool
	JSON        bool
	Force       bool
	Yes         bool
	Reason      string
	AllowLarge  bool
	Plan        bool
	All         bool
	Level       string
	// BeforeMonths > 0 时归档"早于 N 个月"的全部完整月份。
	BeforeMonths int
	// MinRows > 0 时，单月源端行数低于该值则跳过。
	MinRows  int64
	FireTime time.Time
}

// TableResult 是单表单窗口的执行结果，字段名对外稳定。
type TableResult struct {
	Table          string                `json:"table"`
	Month          string                `json:"month"`
	SourceRows     int64                 `json:"source_rows"`
	ArchivedRows   int64                 `json:"archived_rows"`
	Bytes          int64                 `json:"bytes"`
	EstimatedBytes int64                 `json:"estimated_bytes,omitempty"`
	Files          []manifest.FileRecord `json:"files,omitempty"`
	IndexOK        bool                  `json:"index_ok"`
	Diffs          []verify.Diff         `json:"diffs,omitempty"`
	DeletedRows    int64                 `json:"deleted_rows,omitempty"`
	Status         string                `json:"status"`
	Dir            string                `json:"dir,omitempty"`
	Error          string                `json:"error,omitempty"`

	code int
}

// Result 是一次执行的汇总。
type Result struct {
	ExitCode   int           `json:"exit_code"`
	Tables     []TableResult `json:"tables"`
	StartedAt  time.Time     `json:"started_at"`
	FinishedAt time.Time     `json:"finished_at"`
}

// Executor 持有配置、日志、时钟与源连接。
type Executor struct {
	cfg     *config.Config
	log     *slog.Logger
	clk     clock.Clock
	store   *manifest.Store
	limiter *infra.Limiter

	mu      sync.Mutex
	sources map[string]source.Source
	purgers map[string]source.Purger
}

// New 创建执行器。
func New(cfg *config.Config, logger *slog.Logger, clk clock.Clock) *Executor {
	if logger == nil {
		logger = slog.Default()
	}
	if clk == nil {
		clk = clock.Real{}
	}
	return &Executor{
		cfg:     cfg,
		log:     logger,
		clk:     clk,
		store:   manifest.Open(filepath.Join(cfg.StateDir, "manifest.jsonl")),
		limiter: infra.NewLimiter(cfg.Throttle.RowsPerSec, cfg.Throttle.MBPerSec),
		sources: make(map[string]source.Source),
		purgers: make(map[string]source.Purger),
	}
}

// Close 关闭所有已打开的源连接。
func (e *Executor) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	var errs []error
	for name, s := range e.sources {
		if err := s.Close(); err != nil {
			errs = append(errs, fmt.Errorf("关闭源 %s: %w", name, err))
		}
		delete(e.sources, name)
	}
	for name, p := range e.purgers {
		if err := p.Close(); err != nil {
			errs = append(errs, fmt.Errorf("关闭清理连接 %s: %w", name, err))
		}
		delete(e.purgers, name)
	}
	return errors.Join(errs...)
}

// Run 执行任务。
func (e *Executor) Run(ctx context.Context, t Task) Result {
	res := Result{StartedAt: e.clk.Now(), ExitCode: exitcode.OK}
	switch t.Action {
	case "export":
		res.Tables, res.ExitCode = e.runExport(ctx, t)
	case "plan":
		res.Tables, res.ExitCode = e.runPlan(ctx, t)
	case "verify":
		res.Tables, res.ExitCode = e.runVerify(ctx, t)
	case "purge":
		res.Tables, res.ExitCode = e.runPurge(ctx, t)
	default:
		res.ExitCode = exitcode.Unimplemented
		res.Tables = []TableResult{{Error: fmt.Sprintf("不支持的动作 %q", t.Action), code: exitcode.Unimplemented}}
	}
	res.FinishedAt = e.clk.Now()
	return res
}

func (e *Executor) runExport(ctx context.Context, task Task) ([]TableResult, int) {
	tables, err := e.selectTables(task.Tables)
	if err != nil {
		return []TableResult{{Error: err.Error(), code: exitcode.Config}}, exitcode.Config
	}
	if err := os.MkdirAll(e.cfg.StateDir, 0o755); err != nil {
		return []TableResult{{Error: fmt.Sprintf("创建 state_dir 失败: %v", err), code: exitcode.Generic}}, exitcode.Generic
	}
	lock, err := infra.Acquire(filepath.Join(e.cfg.StateDir, "archive.lock"))
	if err != nil {
		if errors.Is(err, infra.ErrLocked) {
			return []TableResult{{Error: "已有导出实例在运行（state/archive.lock 被占用）", code: exitcode.Locked}}, exitcode.Locked
		}
		return []TableResult{{Error: err.Error(), code: exitcode.Generic}}, exitcode.Generic
	}
	defer func() {
		if relErr := lock.Release(); relErr != nil {
			e.log.Warn("释放锁失败", "error", relErr)
		}
	}()

	var results []TableResult
	failures := 0
	firstCode := 0
	for _, t := range tables {
		windows, err := e.windowsFor(ctx, t, task)
		if err != nil {
			results = append(results, TableResult{Table: t.Name, Error: err.Error(), code: exitcode.Config})
			failures++
			if firstCode == 0 {
				firstCode = exitcode.Config
			}
			continue
		}
		for _, w := range windows {
			if err := ctx.Err(); err != nil {
				res := TableResult{Table: t.Name, Month: w.Label(), Status: manifest.StatusInterrupted, Error: "收到中断信号", code: exitcode.Interrupted}
				results = append(results, res)
				return results, exitcode.Interrupted
			}
			tr := e.exportOne(ctx, t, w, task)
			results = append(results, tr)
			if tr.Error != "" {
				failures++
				if firstCode == 0 {
					firstCode = tr.code
				}
			}
		}
	}
	if ctx.Err() != nil {
		return results, exitcode.Interrupted
	}
	verifyFailed := false
	for _, tr := range results {
		if len(tr.Diffs) > 0 {
			verifyFailed = true
		}
	}
	switch {
	case verifyFailed:
		return results, exitcode.VerifyFailed
	case failures == 0:
		return results, exitcode.OK
	case failures < len(results):
		return results, exitcode.Partial
	default:
		return results, firstCode
	}
}

func (e *Executor) exportOne(ctx context.Context, t *config.TableConfig, w partition.Window, task Task) TableResult {
	res := TableResult{Table: t.Name, Month: w.Label(), IndexOK: true}
	srcCfg := e.cfg.Sources[t.Source]
	dir := filepath.Join(e.cfg.OutDir, sourceDirName(srcCfg.Type, t.Source), srcCfg.Database, t.Name, w.DirName())

	src, err := e.sourceFor(t.Source)
	if err != nil {
		return fail(res, err, exitcode.Unimplemented)
	}
	if err := ctx.Err(); err != nil {
		return fail(res, err, exitcode.Interrupted)
	}

	if checker, ok := src.(interface {
		CheckIndex(context.Context, *config.TableConfig, partition.Window) error
	}); ok {
		if err := checker.CheckIndex(ctx, t, w); err != nil {
			res.IndexOK = false
			if errors.Is(err, source.ErrFullScan) {
				return fail(res, err, exitcode.Source)
			}
			return fail(res, err, exitcode.Source)
		}
	}

	src, keyBound := e.boundSource(ctx, src, t, w)
	count, err := src.Count(ctx, t, w)
	if err != nil {
		return fail(res, err, exitcode.Source)
	}
	res.SourceRows = count
	threshold := minRowsFor(task, t)
	if threshold > 0 && count < threshold {
		res.Status = "SKIPPED"
		e.log.Info("源端行数低于阈值，跳过归档", "table", t.Name, "month", w.Label(),
			"rows", count, "min_rows", threshold)
		return res
	}

	metas, err := src.Columns(ctx, t)
	if err != nil {
		return fail(res, err, exitcode.Source)
	}
	cols, err := source.OutputColumns(metas, t)
	if err != nil {
		return fail(res, err, exitcode.Config)
	}
	fields, err := BuildFields(srcCfg.Type, cols, t, e.log)
	if err != nil {
		return fail(res, err, exitcode.Config)
	}

	if !task.DryRun && count > 0 {
		if err := e.checkDiskSpace(src, t, count); err != nil {
			return fail(res, err, exitcode.Disk)
		}
	}

	if task.DryRun {
		res.Status = "PLANNED"
		res.Dir = relDir(e.cfg.OutDir, dir)
		e.log.Info("dry-run：将导出", "table", t.Name, "month", w.Label(), "rows", count, "dir", res.Dir)
		return res
	}

	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fail(res, fmt.Errorf("创建归档目录 %s 失败: %w", dir, err), exitcode.Generic)
	}
	schemaVer, schemaHash, err := schema.SaveSnapshot(filepath.Join(e.cfg.StateDir, "schema"), t.Name, fields)
	if err != nil {
		return fail(res, err, exitcode.Generic)
	}

	started := e.clk.Now()
	runID := newRunID(t.Name, w.Label(), started)
	ckPath := e.checkpointPath(t.Name, w.Label())
	startIdx := 1
	var existing []manifest.FileRecord
	var rowsExisting int64
	var resumeCursor *infra.Checkpoint
	var partStartKey []string
	if task.Resume {
		ck, err := infra.LoadCheckpoint(ckPath)
		if err != nil {
			if os.IsNotExist(err) {
				return fail(res, fmt.Errorf("表 %s 的 %s 没有断点文件，无法 --resume；请先普通导出", t.Name, w.Label()), exitcode.Precondition)
			}
			return fail(res, err, exitcode.Generic)
		}
		startIdx = ck.FileIdx
		if startIdx < 1 {
			startIdx = 1
		}
		existing, rowsExisting, err = existingParts(dir, startIdx)
		if err != nil {
			return fail(res, err, exitcode.Generic)
		}
		partStartKey = ck.PartStartKeyRaw
		if len(partStartKey) > 0 {
			resumeCursor = &infra.Checkpoint{LastKeyRaw: partStartKey}
		}
		cleanupTmpParts(dir)
		e.log.Info("从断点恢复导出", "table", t.Name, "month", w.Label(),
			"next_part", startIdx, "existing_rows", rowsExisting)
	} else {
		os.Remove(ckPath)
		cleanupTmpParts(dir)
	}

	parts := newPartSet(dir, fields, sink.Options{
		MaxRowGroupBytes: e.cfg.RowGroupMaxBytes,
		BatchHint:        e.cfg.BatchRows,
	}, e.log, startIdx)
	rowsBefore := rowsExisting
	saveCk := func(fileIdx int, rowsInFile int64, lastKey []string) {
		ck := &infra.Checkpoint{
			RunID: runID, Table: t.Name, Month: w.Label(), FileIdx: fileIdx,
			LastKeyRaw: lastKey, PartStartKeyRaw: partStartKey,
			RowsInFile: rowsInFile, RowsTotal: rowsBefore, UpdatedAt: e.clk.Now(),
		}
		if err := infra.SaveCheckpoint(ckPath, ck); err != nil {
			e.log.Warn("保存断点失败", "table", t.Name, "month", w.Label(), "error", err)
		}
	}
	parts.onClose = func(idx int, rows int64, key []string) {
		rowsBefore += rows
		partStartKey = key
		saveCk(idx+1, 0, key)
	}

	batchNo := 0
	lastSave := e.clk.Now()
	extractErr := src.Extract(ctx, t, w, resumeCursor, func(b source.Batch) error {
		if err := e.limiter.Wait(ctx, len(b.Rows), b.Bytes); err != nil {
			return err
		}
		if err := parts.Write(ctx, b); err != nil {
			return err
		}
		batchNo++
		key := batchLastKey(b, t.Cursor.KeyColumns)
		parts.SetLastKey(key)
		if batchNo%10 == 0 || e.clk.Now().Sub(lastSave) >= 5*time.Second {
			saveCk(parts.CurrentIdx(), parts.CurrentRows(), key)
			lastSave = e.clk.Now()
		}
		if batchNo%10 == 0 {
			e.tuneThrottle(ctx, src, t.Source)
		}
		return nil
	})
	if extractErr != nil {
		parts.Abort()
		code := exitcode.Source
		if errors.Is(extractErr, context.Canceled) {
			code = exitcode.Interrupted
		}
		return fail(res, extractErr, code)
	}
	newFiles, newRows, newBytes, err := parts.Close()
	if err != nil {
		return fail(res, err, exitcode.Generic)
	}
	files := append(append([]manifest.FileRecord{}, existing...), newFiles...)
	totalRows := rowsBefore
	if totalRows != rowsExisting+newRows {
		totalRows = rowsExisting + newRows
	}
	totalBytes := newBytes
	for _, f := range existing {
		totalBytes += f.Bytes
	}
	pruneParts(dir, files)
	os.Remove(ckPath)
	res.ArchivedRows = totalRows
	res.Bytes = totalBytes
	res.Files = files
	res.Dir = relDir(e.cfg.OutDir, dir)
	res.Status = manifest.StatusExported

	rec := &manifest.Record{
		RunID:        runID,
		Source:       t.Source,
		Database:     srcCfg.Database,
		Table:        t.Name,
		Month:        w.Label(),
		Dir:          res.Dir,
		Files:        files,
		ArchivedRows: totalRows,
		SourceRows:   count,
		Bytes:        totalBytes,
		SchemaVer:    schemaVer,
		SchemaHash:   schemaHash,
		VerifyLevel:  t.Verify.Level,
		KeyBound:     keyBound,
		Status:       manifest.StatusExported,
		StartedAt:    started,
		FinishedAt:   e.clk.Now(),
		FireTime:     task.FireTime,
	}
	if err := manifest.WriteDirManifest(dir, rec); err != nil {
		return fail(res, err, exitcode.Generic)
	}
	if err := e.store.Append(rec); err != nil {
		return fail(res, err, exitcode.Generic)
	}
	if count != totalRows {
		e.log.Warn("归档行数与源端 COUNT 不一致（等待 verify 判定）",
			"table", t.Name, "month", w.Label(), "source_rows", count, "archived_rows", totalRows)
	}
	e.log.Info("导出完成", "table", t.Name, "month", w.Label(),
		"rows", totalRows, "bytes", totalBytes, "files", len(files), "schema_ver", schemaVer)

	// 规格书 §6.2：导出后按 verify.level 顺带校验，避免日跑任务反复重导。
	if t.Verify.Level != "" {
		vres := e.verifyOne(ctx, t, w, Task{Level: t.Verify.Level})
		res.Diffs = vres.Diffs
		if vres.Error != "" {
			res.Error = vres.Error
			res.code = vres.code
			e.log.Warn("导出后校验执行失败", "table", t.Name, "month", w.Label(), "error", vres.Error)
			return res
		}
		res.Status = vres.Status
		if len(vres.Diffs) > 0 {
			res.Error = summarizeDiffs(vres.Diffs)
			res.code = exitcode.VerifyFailed
		}
	}
	return res
}

func (e *Executor) runPlan(ctx context.Context, task Task) ([]TableResult, int) {
	tables, err := e.selectTables(task.Tables)
	if err != nil {
		return []TableResult{{Error: err.Error(), code: exitcode.Config}}, exitcode.Config
	}
	latest, err := e.store.Latest()
	if err != nil {
		return []TableResult{{Error: err.Error(), code: exitcode.Generic}}, exitcode.Generic
	}
	var results []TableResult
	for _, t := range tables {
		windows, err := e.windowsFor(ctx, t, task)
		if err != nil {
			results = append(results, TableResult{Table: t.Name, Error: err.Error(), code: exitcode.Config})
			continue
		}
		src, err := e.sourceFor(t.Source)
		if err != nil {
			results = append(results, TableResult{Table: t.Name, Error: err.Error(), code: exitcode.Unimplemented})
			continue
		}
		avg := int64(256)
		if est, ok := src.(interface {
			AvgRowBytes(context.Context, *config.TableConfig) (int64, error)
		}); ok {
			if v, err := est.AvgRowBytes(ctx, t); err == nil && v > 0 {
				avg = v
			}
		}
		for _, w := range windows {
			tr := TableResult{Table: t.Name, Month: w.Label(), IndexOK: true, Status: "PLAN"}
			n, err := src.Count(ctx, t, w)
			if err != nil {
				tr.Error = err.Error()
				tr.code = exitcode.Source
				results = append(results, tr)
				continue
			}
			tr.SourceRows = n
			tr.EstimatedBytes = n * avg
			if limit := minRowsFor(task, t); limit > 0 && n < limit {
				tr.Status = fmt.Sprintf("SKIP(min_rows=%d)", limit)
			}
			if checker, ok := src.(interface {
				CheckIndex(context.Context, *config.TableConfig, partition.Window) error
			}); ok {
				if err := checker.CheckIndex(ctx, t, w); err != nil {
					tr.IndexOK = false
					if !errors.Is(err, source.ErrFullScan) {
						tr.Error = err.Error()
						tr.code = exitcode.Source
					}
				}
			}
			if rec, ok := latest[manifest.Key(t.Name, w.Label())]; ok {
				tr.Status = rec.Status
				tr.ArchivedRows = rec.ArchivedRows
				tr.Bytes = rec.Bytes
				tr.Dir = rec.Dir
			}
			results = append(results, tr)
		}
	}
	failures := 0
	firstCode := 0
	for _, tr := range results {
		if tr.Error != "" {
			failures++
			if firstCode == 0 {
				firstCode = tr.code
			}
		}
	}
	switch {
	case failures == 0:
		return results, exitcode.OK
	case failures < len(results):
		return results, exitcode.Partial
	default:
		if firstCode == 0 {
			firstCode = exitcode.Generic
		}
		return results, firstCode
	}
}

func (e *Executor) selectTables(names []string) ([]*config.TableConfig, error) {
	if len(names) == 0 {
		out := make([]*config.TableConfig, 0, len(e.cfg.Tables))
		for i := range e.cfg.Tables {
			out = append(out, &e.cfg.Tables[i])
		}
		return out, nil
	}
	byName := make(map[string]*config.TableConfig, len(e.cfg.Tables))
	for i := range e.cfg.Tables {
		byName[e.cfg.Tables[i].Name] = &e.cfg.Tables[i]
	}
	var out []*config.TableConfig
	for _, n := range names {
		t, ok := byName[n]
		if !ok {
			return nil, fmt.Errorf("表 %q 不在配置的 tables 中", n)
		}
		out = append(out, t)
	}
	return out, nil
}

func (e *Executor) windowsFor(ctx context.Context, t *config.TableConfig, task Task) ([]partition.Window, error) {
	loc := e.cfg.Location
	if t.Partition.Timezone != "" {
		l, err := time.LoadLocation(t.Partition.Timezone)
		if err != nil {
			return nil, fmt.Errorf("表 %s 的 partition.timezone 无法加载: %w", t.Name, err)
		}
		loc = l
	}
	if task.BeforeMonths > 0 {
		if task.Month != "" || task.From != "" || task.To != "" || task.MissingOnly {
			return nil, errors.New("--before-months 不能与 --month/--from/--to/--missing-only 同时使用")
		}
		base := e.clk.Now()
		if !task.FireTime.IsZero() {
			base = task.FireTime
		}
		cutoff, err := partition.MonthsBefore(base, loc, task.BeforeMonths)
		if err != nil {
			return nil, err
		}
		start, err := e.startMonth(ctx, t, loc)
		if err != nil {
			return nil, err
		}
		latest, err := e.store.Latest()
		if err != nil {
			return nil, err
		}
		var out []partition.Window
		for y, m := start.Year, start.Month; ; {
			w := partition.MonthOf(time.Date(y, m, 1, 0, 0, 0, 0, loc), loc)
			if !w.Start.Before(cutoff.Start) {
				break
			}
			if rec, ok := latest[manifest.Key(t.Name, w.Label())]; ok {
				if rec.Status == manifest.StatusVerified || rec.Status == manifest.StatusPurged {
					m++
					if m > 12 {
						y, m = y+1, time.January
					}
					continue
				}
			}
			out = append(out, w)
			m++
			if m > 12 {
				y, m = y+1, time.January
			}
		}
		return out, nil
	}
	if !task.MissingOnly {
		return partition.Solve(partition.MonthSpec{
			Month: task.Month, From: task.From, To: task.To, FireTime: task.FireTime,
		}, e.clk.Now(), loc)
	}
	if len(t.Partition.MonthRange) != 2 {
		return nil, fmt.Errorf("表 %s 使用 --missing-only 时必须配置 partition.month_range", t.Name)
	}
	from, err := partition.FromLabel(t.Partition.MonthRange[0], loc)
	if err != nil {
		return nil, fmt.Errorf("表 %s 的 month_range: %w", t.Name, err)
	}
	to, err := partition.FromLabel(t.Partition.MonthRange[1], loc)
	if err != nil {
		return nil, fmt.Errorf("表 %s 的 month_range: %w", t.Name, err)
	}
	latest, err := e.store.Latest()
	if err != nil {
		return nil, err
	}
	var out []partition.Window
	for y, m := from.Year, from.Month; !(y > to.Year || (y == to.Year && m > to.Month)); {
		w := partition.Window{Year: y, Month: m, Start: time.Date(y, m, 1, 0, 0, 0, 0, loc)}
		w.End = w.Start.AddDate(0, 1, 0)
		if rec, ok := latest[manifest.Key(t.Name, w.Label())]; ok {
			if rec.Status == manifest.StatusVerified || rec.Status == manifest.StatusPurged {
				m++
				if m > 12 {
					y, m = y+1, time.January
				}
				continue
			}
		}
		out = append(out, w)
		m++
		if m > 12 {
			y, m = y+1, time.January
		}
	}
	return out, nil
}

func (e *Executor) sourceFor(name string) (source.Source, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if s, ok := e.sources[name]; ok {
		return s, nil
	}
	sc, ok := e.cfg.Sources[name]
	if !ok {
		return nil, fmt.Errorf("source %q 不存在", name)
	}
	var s source.Source
	switch sc.Type {
	case "mysql":
		ms, err := source.NewMySQL(name, sc, e.cfg.Location, e.cfg.BatchRows, e.log)
		if err != nil {
			return nil, err
		}
		s = ms
	case "mongodb":
		ms, err := source.NewMongo(name, sc, e.cfg.Location, e.cfg.BatchRows, e.log)
		if err != nil {
			return nil, err
		}
		s = ms
	default:
		return nil, fmt.Errorf("source %q 的类型 %q 不支持", name, sc.Type)
	}
	e.sources[name] = s
	return s, nil
}

// BuildFields 把源列映射成 Parquet 字段；不同类型源使用不同映射。
func BuildFields(srcType string, cols []source.ColumnMeta, t *config.TableConfig, logger *slog.Logger) ([]schema.Field, error) {
	out := make([]schema.Field, 0, len(cols))
	if srcType == "mongodb" {
		for _, m := range cols {
			f, err := schema.FieldForBSON(m.Name, m.DBType, m.Ordinal)
			if err != nil {
				return nil, err
			}
			out = append(out, f)
		}
		if len(out) == 0 {
			return nil, fmt.Errorf("表 %s 没有可归档的列", t.Name)
		}
		return out, nil
	}
	opt := schema.Options{
		AllOptional:      t.Columns.AllOptional,
		UnsignedAsString: config.BoolOr(t.Columns.UnsignedAsString, true),
	}
	for _, m := range cols {
		f, skip, err := schema.FieldFor(m.Name, m.DBType, m.Nullable, m.Unsigned, m.Ordinal, opt)
		if err != nil {
			return nil, err
		}
		if skip {
			if logger != nil {
				logger.Warn("跳过不支持的列（需要归档请改用 columns.include 显式指定并扩展映射）",
					"table", t.Name, "column", m.Name, "db_type", m.DBType)
			}
			continue
		}
		out = append(out, f)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("表 %s 没有可归档的列", t.Name)
	}
	return out, nil
}

// checkDiskSpace 按行数与平均行长估算磁盘占用（×1.5），不足时退出码 6。
func (e *Executor) checkDiskSpace(src source.Source, t *config.TableConfig, rows int64) error {
	avg := int64(256)
	if est, ok := src.(interface {
		AvgRowBytes(ctx context.Context, t *config.TableConfig) (int64, error)
	}); ok {
		if v, err := est.AvgRowBytes(context.Background(), t); err == nil && v > 0 {
			avg = v
		}
	}
	need := uint64(float64(rows*avg) * 1.5)
	probe := e.cfg.OutDir
	if _, err := os.Stat(probe); err != nil {
		probe = e.cfg.BaseDir
	}
	free, err := infra.DiskFree(probe)
	if err != nil {
		e.log.Warn("无法读取磁盘空间，跳过预检", "error", err)
		return nil
	}
	if free < need {
		return fmt.Errorf("磁盘空间不足：需要约 %d MiB，可用 %d MiB（out_dir=%s）",
			need/(1<<20), free/(1<<20), e.cfg.OutDir)
	}
	return nil
}

// boundSource 在扫描前捕获主键上界，后续 COUNT/Extract 都带 key <= 上界，
// 避免导出过程中新写入的行造成漏归档或行数漂移。
func (e *Executor) boundSource(ctx context.Context, src source.Source, t *config.TableConfig, w partition.Window) (source.Source, []string) {
	mk, ok := src.(interface {
		MaxKey(ctx context.Context, t *config.TableConfig, w partition.Window) ([]string, error)
	})
	if !ok {
		return src, nil
	}
	b, ok := src.(interface{ WithBound([]string) source.Source })
	if !ok {
		return src, nil
	}
	upper, err := mk.MaxKey(ctx, t, w)
	if err != nil {
		e.log.Warn("读取主键上界失败，本次导出不加界", "table", t.Name, "month", w.Label(), "error", err)
		return src, nil
	}
	if len(upper) == 0 {
		return src, nil
	}
	e.log.Debug("捕获主键上界", "table", t.Name, "month", w.Label(), "bound", upper)
	return b.WithBound(upper), upper
}

func minRowsFor(task Task, t *config.TableConfig) int64 {
	if task.MinRows > 0 {
		return task.MinRows
	}
	return t.MinRows
}

func fail(res TableResult, err error, code int) TableResult {
	res.Error = err.Error()
	res.code = code
	if code == exitcode.Interrupted {
		res.Status = manifest.StatusInterrupted
	} else {
		res.Status = manifest.StatusFailed
	}
	return res
}

func relDir(outDir, dir string) string {
	rel, err := filepath.Rel(outDir, dir)
	if err != nil {
		return dir
	}
	return filepath.ToSlash(rel)
}

// SourceDirName 返回归档目录中的源目录名（mysql_main / mongo_main）。
func SourceDirName(srcType, key string) string { return sourceDirName(srcType, key) }

func sourceDirName(srcType, key string) string {
	prefix := srcType
	if prefix == "mongodb" {
		prefix = "mongo"
	}
	return prefix + "_" + key
}

func newRunID(table, month string, now time.Time) string {
	buf := make([]byte, 2)
	if _, err := rand.Read(buf); err != nil {
		buf = []byte{0, 0}
	}
	return fmt.Sprintf("%s_%s_%s_%s", table, month, now.Format("20060102T150405"), hex.EncodeToString(buf))
}

// partSet 管理一个月份目录下的 part-0001.parquet 系列文件与分片轮转。
type partSet struct {
	dir      string
	fields   []schema.Field
	opt      sink.Options
	log      *slog.Logger
	cur      sink.Writer
	idx      int
	curRows  int64
	curBytes int64
	files    []manifest.FileRecord
	maxRows  int64
	maxBytes int64
	lastKey  []string
	onClose  func(idx int, rows int64, lastKey []string)
}

func newPartSet(dir string, fields []schema.Field, opt sink.Options, logger *slog.Logger, startIdx int) *partSet {
	if startIdx < 1 {
		startIdx = 1
	}
	return &partSet{
		dir: dir, fields: fields, opt: opt, log: logger,
		idx:      startIdx - 1,
		maxRows:  5_000_000,
		maxBytes: opt.MaxRowGroupBytes * 8,
	}
}

// SetLastKey 记录当前批次最后一个主键，用于分片边界断点。
func (p *partSet) SetLastKey(key []string) { p.lastKey = key }

// CurrentIdx 返回当前正在写入的分片编号。
func (p *partSet) CurrentIdx() int { return p.idx }

// CurrentRows 返回当前分片已写入行数。
func (p *partSet) CurrentRows() int64 { return p.curRows }

func (p *partSet) Write(ctx context.Context, b source.Batch) error {
	if p.cur == nil {
		if err := p.open(); err != nil {
			return err
		}
	}
	if p.curRows >= p.maxRows || (p.maxBytes > 0 && p.curBytes >= p.maxBytes) {
		if err := p.closeCurrent(); err != nil {
			return err
		}
		if err := p.open(); err != nil {
			return err
		}
	}
	n, err := p.cur.Write(ctx, b)
	if err != nil {
		return err
	}
	p.curRows = n
	p.curBytes += b.Bytes
	return nil
}

func (p *partSet) open() error {
	p.idx++
	path := filepath.Join(p.dir, fmt.Sprintf("part-%04d.parquet", p.idx))
	w, err := sink.New(path, p.fields, p.opt)
	if err != nil {
		return fmt.Errorf("创建 %s 失败: %w", path, err)
	}
	p.cur = w
	p.curRows = 0
	p.curBytes = 0
	return nil
}

func (p *partSet) closeCurrent() error {
	if p.cur == nil {
		return nil
	}
	rows, err := p.cur.Close()
	if err != nil {
		return err
	}
	path := p.cur.Path()
	sum, size, err := fileSHA256(path)
	if err != nil {
		return err
	}
	p.files = append(p.files, manifest.FileRecord{
		Name:   filepath.Base(path),
		Rows:   rows,
		Bytes:  size,
		SHA256: sum,
	})
	idx := p.idx
	key := p.lastKey
	p.cur = nil
	if p.onClose != nil {
		p.onClose(idx, rows, key)
	}
	return nil
}

// Close 关闭当前分片并返回文件清单与合计。
func (p *partSet) Close() ([]manifest.FileRecord, int64, int64, error) {
	if err := p.closeCurrent(); err != nil {
		return nil, 0, 0, err
	}
	var rows, bytes int64
	for _, f := range p.files {
		rows += f.Rows
		bytes += f.Bytes
	}
	return p.files, rows, bytes, nil
}

// Abort 丢弃当前未完成的分片。
func (p *partSet) Abort() {
	if p.cur == nil {
		return
	}
	if a, ok := p.cur.(interface{ Abort() error }); ok {
		if err := a.Abort(); err != nil && p.log != nil {
			p.log.Warn("清理未完成的 parquet 失败", "error", err)
		}
	}
	p.cur = nil
}

func fileSHA256(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, fmt.Errorf("打开 %s 计算 sha256 失败: %w", path, err)
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, fmt.Errorf("计算 %s 的 sha256 失败: %w", path, err)
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

// runVerify 按档位重跑校验并更新 manifest 状态。
func (e *Executor) runVerify(ctx context.Context, task Task) ([]TableResult, int) {
	latest, err := e.store.Latest()
	if err != nil {
		return []TableResult{{Error: err.Error(), code: exitcode.Generic}}, exitcode.Generic
	}
	type target struct {
		table *config.TableConfig
		w     partition.Window
	}
	var targets []target

	if task.All {
		for i := range e.cfg.Tables {
			t := &e.cfg.Tables[i]
			var months []string
			for _, rec := range latest {
				if rec.Table == t.Name {
					months = append(months, rec.Month)
				}
			}
			sort.Strings(months)
			for _, m := range months {
				w, err := e.windowForLabel(t, m)
				if err != nil {
					return []TableResult{{Table: t.Name, Month: m, Error: err.Error(), code: exitcode.Config}}, exitcode.Config
				}
				targets = append(targets, target{table: t, w: w})
			}
		}
	} else {
		tables, err := e.selectTables(task.Tables)
		if err != nil {
			return []TableResult{{Error: err.Error(), code: exitcode.Config}}, exitcode.Config
		}
		for _, t := range tables {
			windows, err := e.windowsFor(ctx, t, task)
			if err != nil {
				return []TableResult{{Table: t.Name, Error: err.Error(), code: exitcode.Config}}, exitcode.Config
			}
			for _, w := range windows {
				targets = append(targets, target{table: t, w: w})
			}
		}
	}

	var results []TableResult
	failed := false
	errCode := 0
	for _, tg := range targets {
		if err := ctx.Err(); err != nil {
			results = append(results, TableResult{Table: tg.table.Name, Month: tg.w.Label(), Status: manifest.StatusInterrupted, Error: "收到中断信号", code: exitcode.Interrupted})
			return results, exitcode.Interrupted
		}
		tr := e.verifyOne(ctx, tg.table, tg.w, task)
		results = append(results, tr)
		if len(tr.Diffs) > 0 {
			failed = true
		}
		if tr.Error != "" && errCode == 0 {
			errCode = tr.code
		}
	}
	switch {
	case failed:
		return results, exitcode.VerifyFailed
	case errCode != 0:
		return results, errCode
	default:
		return results, exitcode.OK
	}
}

func (e *Executor) verifyOne(ctx context.Context, t *config.TableConfig, w partition.Window, task Task) TableResult {
	res := TableResult{Table: t.Name, Month: w.Label()}
	lock, err := infra.Acquire(infra.TableLockPath(e.cfg.StateDir, t.Name, w.Label()))
	if err != nil {
		if errors.Is(err, infra.ErrLocked) {
			return fail(res, fmt.Errorf("表 %s 的 %s 正在被其他任务处理", t.Name, w.Label()), exitcode.Locked)
		}
		return fail(res, err, exitcode.Generic)
	}
	defer func() {
		if relErr := lock.Release(); relErr != nil {
			e.log.Warn("释放表锁失败", "table", t.Name, "month", w.Label(), "error", relErr)
		}
	}()
	rec, err := e.store.LatestFor(t.Name, w.Label())
	if err != nil {
		return fail(res, err, exitcode.Generic)
	}
	if rec == nil {
		return fail(res, fmt.Errorf("表 %s 的 %s 没有归档记录，请先 export", t.Name, w.Label()), exitcode.Precondition)
	}
	src, err := e.sourceFor(t.Source)
	if err != nil {
		return fail(res, err, exitcode.Unimplemented)
	}
	if len(rec.KeyBound) > 0 {
		if b, ok := src.(interface{ WithBound([]string) source.Source }); ok {
			src = b.WithBound(rec.KeyBound)
		}
	}
	level := task.Level
	if level == "" {
		level = t.Verify.Level
	}
	switch level {
	case "count", "count_range", "checksum":
	default:
		return fail(res, fmt.Errorf("未知校验档位 %q（可选 count|count_range|checksum）", level), exitcode.Config)
	}
	archiveDir := filepath.Join(e.cfg.OutDir, rec.Dir)
	expected := verify.ExpectedStats{ArchivedRows: rec.ArchivedRows}
	if level != "count" {
		n, err := src.Count(ctx, t, w)
		if err != nil {
			return fail(res, err, exitcode.Source)
		}
		expected.SourceRows = n
		minT, maxT, err := src.TimeBounds(ctx, t, w)
		if err != nil {
			return fail(res, err, exitcode.Source)
		}
		expected.TimeMin, expected.TimeMax = minT, maxT
		cols := archivedColumns(archiveDir, rec.Files)
		nulls, err := src.NullCounts(ctx, t, w, cols)
		if err != nil {
			return fail(res, err, exitcode.Source)
		}
		expected.NullCounts = nulls
	}

	checker := verify.Checker{Clock: e.clk, Log: e.log}
	result, err := checker.Check(ctx, verify.VerifyRequest{
		Record:     rec,
		Table:      t,
		Source:     src,
		Window:     w,
		Level:      level,
		Expected:   expected,
		ArchiveDir: archiveDir,
	})
	if err != nil {
		return fail(res, err, exitcode.Generic)
	}

	now := e.clk.Now()
	updated := *rec
	updated.VerifyLevel = level
	updated.VerifyAt = &now
	if result.OK {
		updated.Status = manifest.StatusVerified
		updated.Error = ""
	} else {
		updated.Status = manifest.StatusVerifyFailed
		updated.Error = summarizeDiffs(result.Diffs)
	}
	if err := e.store.Append(&updated); err != nil {
		return fail(res, err, exitcode.Generic)
	}
	if err := manifest.WriteDirManifest(archiveDir, &updated); err != nil {
		return fail(res, err, exitcode.Generic)
	}

	res.SourceRows = expected.SourceRows
	res.ArchivedRows = rec.ArchivedRows
	res.Bytes = rec.Bytes
	res.Files = rec.Files
	res.Dir = rec.Dir
	res.Status = updated.Status
	res.Diffs = result.Diffs
	if result.OK {
		e.log.Info("校验通过", "table", t.Name, "month", w.Label(), "level", level, "elapsed", result.Elapsed)
	} else {
		e.log.Warn("校验未通过", "table", t.Name, "month", w.Label(), "level", level,
			"diffs", len(result.Diffs), "elapsed", result.Elapsed)
	}
	return res
}

func (e *Executor) windowForLabel(t *config.TableConfig, label string) (partition.Window, error) {
	loc := e.cfg.Location
	if t.Partition.Timezone != "" {
		l, err := time.LoadLocation(t.Partition.Timezone)
		if err != nil {
			return partition.Window{}, fmt.Errorf("表 %s 的 partition.timezone 无法加载: %w", t.Name, err)
		}
		loc = l
	}
	w, err := partition.FromLabel(label, loc)
	if err != nil {
		return partition.Window{}, fmt.Errorf("表 %s 的记录月份 %q 非法: %w", t.Name, label, err)
	}
	return w, nil
}

// archivedColumns 从归档文件 footer 读取列名。
func archivedColumns(dir string, files []manifest.FileRecord) []string {
	seen := map[string]bool{}
	var out []string
	for _, f := range files {
		st, err := verify.FileStats(filepath.Join(dir, f.Name))
		if err != nil {
			continue
		}
		for _, c := range st.Columns {
			if !seen[c] {
				seen[c] = true
				out = append(out, c)
			}
		}
	}
	return out
}

func summarizeDiffs(diffs []verify.Diff) string {
	const max = 5
	parts := make([]string, 0, max)
	for i, d := range diffs {
		if i >= max {
			parts = append(parts, fmt.Sprintf("…共 %d 处差异", len(diffs)))
			break
		}
		col := d.Column
		if col == "" {
			col = "-"
		}
		parts = append(parts, fmt.Sprintf("[%s]%s expected=%s actual=%s", d.Kind, col, d.Expected, d.Actual))
	}
	return strings.Join(parts, "; ")
}

// replicaPinger 是可选的从库延迟探测能力。
type replicaPinger interface {
	ReplicaLag(ctx context.Context) (time.Duration, error)
}

// tuneThrottle 根据从库延迟调整限速：超阈值立即减半，恢复后每次 +10%。
func (e *Executor) tuneThrottle(ctx context.Context, src source.Source, srcName string) {
	if !config.BoolOr(e.cfg.Throttle.Adaptive, true) {
		return
	}
	r, ok := src.(replicaPinger)
	if !ok {
		return
	}
	lag, err := r.ReplicaLag(ctx)
	if err != nil {
		e.log.Debug("读取从库延迟失败", "source", srcName, "error", err)
		return
	}
	limitSec := e.cfg.Sources[srcName].MaxReplicaLagSec
	if limitSec <= 0 {
		limitSec = 60
	}
	f := e.limiter.Fraction()
	if lag > time.Duration(limitSec)*time.Second {
		e.limiter.SetFraction(f * 0.5)
		e.log.Warn("从库延迟超阈值，降速", "source", srcName, "lag", lag, "fraction", e.limiter.Fraction())
		return
	}
	if f < 1 {
		next := f * 1.1
		if next > 1 {
			next = 1
		}
		e.limiter.SetFraction(next)
		e.log.Info("从库延迟恢复，升速", "source", srcName, "lag", lag, "fraction", next)
	}
}

func (e *Executor) checkpointPath(table, month string) string {
	return filepath.Join(e.cfg.StateDir, "checkpoints", fmt.Sprintf("%s_%s.json", table, month))
}

func batchLastKey(b source.Batch, keyCols []string) []string {
	if len(b.Rows) == 0 || len(keyCols) == 0 {
		return nil
	}
	idx := make(map[string]int, len(b.Columns))
	for i, c := range b.Columns {
		idx[c] = i
	}
	last := b.Rows[len(b.Rows)-1]
	out := make([]string, len(keyCols))
	for i, k := range keyCols {
		p, ok := idx[k]
		if !ok || p >= len(last) {
			continue
		}
		out[i] = rawValueString(last[p])
	}
	return out
}

func rawValueString(v any) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case time.Time:
		return x.Format("2006-01-02 15:04:05")
	case []byte:
		return string(x)
	default:
		return fmt.Sprint(v)
	}
}

// existingParts 读出编号小于 beforeIdx 的已完成分片。
func existingParts(dir string, beforeIdx int) ([]manifest.FileRecord, int64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, 0, nil
		}
		return nil, 0, fmt.Errorf("读取归档目录失败: %w", err)
	}
	var files []manifest.FileRecord
	var rows int64
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, "part-") || !strings.HasSuffix(name, ".parquet") {
			continue
		}
		idx, err := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(name, "part-"), ".parquet"))
		if err != nil || idx >= beforeIdx {
			continue
		}
		path := filepath.Join(dir, name)
		n, err := sink.ReadFooterRows(path)
		if err != nil {
			return nil, 0, fmt.Errorf("读取 %s footer 失败: %w", name, err)
		}
		sum, size, err := fileSHA256(path)
		if err != nil {
			return nil, 0, err
		}
		files = append(files, manifest.FileRecord{Name: name, Rows: n, Bytes: size, SHA256: sum})
		rows += n
	}
	return files, rows, nil
}

// cleanupTmpParts 清理崩溃遗留的 .tmp 分片。
func cleanupTmpParts(dir string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, "part-") && strings.HasSuffix(name, ".parquet.tmp") {
			os.Remove(filepath.Join(dir, name))
		}
	}
}

// pruneParts 删除不在本次记录中的多余分片。
func pruneParts(dir string, keep []manifest.FileRecord) {
	keepSet := make(map[string]bool, len(keep))
	for _, f := range keep {
		keepSet[f.Name] = true
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, "part-") || !strings.HasSuffix(name, ".parquet") {
			continue
		}
		if !keepSet[name] {
			os.Remove(filepath.Join(dir, name))
		}
	}
}

// runPurge 执行四道闸门与分批清理。
func (e *Executor) runPurge(ctx context.Context, task Task) ([]TableResult, int) {
	if !e.cfg.Purge.Enabled {
		return []TableResult{{Error: "purge.enabled=false，清理未启用", code: exitcode.Precondition}}, exitcode.Precondition
	}
	tables, err := e.selectTables(task.Tables)
	if err != nil {
		return []TableResult{{Error: err.Error(), code: exitcode.Config}}, exitcode.Config
	}
	var results []TableResult
	failed := false
	errCode := 0
	partial := false
	for _, t := range tables {
		windows, err := e.windowsFor(ctx, t, task)
		if err != nil {
			results = append(results, TableResult{Table: t.Name, Error: err.Error(), code: exitcode.Config})
			failed = true
			if errCode == 0 {
				errCode = exitcode.Config
			}
			continue
		}
		for _, w := range windows {
			if err := ctx.Err(); err != nil {
				results = append(results, TableResult{Table: t.Name, Month: w.Label(), Status: "ABORTED", Error: "收到中断信号", code: exitcode.Interrupted})
				return results, exitcode.Interrupted
			}
			tr := e.purgeOne(ctx, t, w, task)
			results = append(results, tr)
			if tr.Error != "" {
				failed = true
				if errCode == 0 {
					errCode = tr.code
				}
			}
			if tr.Status == manifest.StatusPurgePartial {
				partial = true
			}
		}
	}
	switch {
	case errCode == exitcode.Interrupted:
		return results, exitcode.Interrupted
	case partial:
		return results, exitcode.Partial
	case failed && errCode != 0:
		return results, errCode
	case failed:
		return results, exitcode.Partial
	default:
		return results, exitcode.OK
	}
}

func (e *Executor) purgeOne(ctx context.Context, t *config.TableConfig, w partition.Window, task Task) TableResult {
	res := TableResult{Table: t.Name, Month: w.Label()}
	lock, err := infra.Acquire(infra.TableLockPath(e.cfg.StateDir, t.Name, w.Label()))
	if err != nil {
		if errors.Is(err, infra.ErrLocked) {
			return fail(res, fmt.Errorf("表 %s 的 %s 正在被其他任务处理", t.Name, w.Label()), exitcode.Locked)
		}
		return fail(res, err, exitcode.Generic)
	}
	defer func() {
		if relErr := lock.Release(); relErr != nil {
			e.log.Warn("释放表锁失败", "table", t.Name, "month", w.Label(), "error", relErr)
		}
	}()
	rec, err := e.store.LatestFor(t.Name, w.Label())
	if err != nil {
		return fail(res, err, exitcode.Generic)
	}
	if rec == nil {
		return fail(res, fmt.Errorf("表 %s 的 %s 没有归档记录", t.Name, w.Label()), exitcode.Precondition)
	}
	src, err := e.sourceFor(t.Source)
	if err != nil {
		return fail(res, err, exitcode.Unimplemented)
	}
	checker := purge.Checker{Cfg: e.cfg, Clock: e.clk, Log: e.log, Force: task.Force}
	plan, err := checker.Check(ctx, src, t, rec)
	if err != nil {
		code := exitcode.Source
		if errors.Is(err, purge.ErrGateFailed) {
			code = exitcode.Precondition
		}
		return fail(res, err, code)
	}
	res.ArchivedRows = plan.ArchivedRows
	res.SourceRows = plan.SourceRows
	res.Dir = rec.Dir
	for _, warn := range plan.Warnings {
		e.log.Warn(warn, "table", t.Name, "month", w.Label())
	}
	if task.Plan {
		res.Status = "PLANNED"
		return res
	}

	purger, err := e.purgerFor(t.Source)
	if err != nil {
		return fail(res, err, exitcode.Unimplemented)
	}
	opt := purge.ExecOptions{
		BatchRows:     e.cfg.Purge.BatchDeleteRows,
		SleepMS:       e.cfg.Purge.BatchSleepMS,
		MaxRowsPerRun: e.cfg.Purge.MaxRowsPerRun,
		AllowLarge:    task.AllowLarge,
		LagLimit:      time.Duration(e.cfg.Purge.ReplicaLagLimitSec) * time.Second,
		LagEvery:      e.cfg.Purge.ReplicaLagCheckEvery,
	}
	started := e.clk.Now()
	execRes, execErr := purge.Execute(ctx, purger, t, plan, opt, e.log)
	finished := e.clk.Now()

	status := execRes.Status
	if status == "" {
		status = manifest.StatusPurgePartial
	}
	if execErr != nil && status != manifest.StatusPurged {
		status = manifest.StatusPurgePartial
	}
	// 审计落盘（失败也要留痕）。
	operator := os.Getenv("USER")
	if operator == "" {
		operator = "unknown"
	}
	host, _ := os.Hostname()
	audit := &purge.AuditRecord{
		PurgeID:            fmt.Sprintf("%s_%s_%s", t.Name, w.Label(), finished.Format("20060102T150405")),
		Table:              t.Name,
		Month:              w.Label(),
		Window:             [2]string{w.StartSQL(), w.EndSQL()},
		Where:              t.Where,
		ArchivedRows:       rec.ArchivedRows,
		SourceRowsAtCheck:  plan.SourceRows,
		ExpectedDeleteRows: plan.SourceRows,
		DeletedRows:        execRes.Deleted,
		ParquetSHA256OK:    true,
		AccountMode:        plan.AccountMode,
		Force:              task.Force,
		Reason:             task.Reason,
		Operator:           operator,
		Host:               host,
		StartedAt:          started,
		FinishedAt:         finished,
		Status:             status,
	}
	if rec.VerifyAt != nil {
		audit.VerifyAgeHours = finished.Sub(*rec.VerifyAt).Hours()
	}
	if err := purge.AppendAudit(e.cfg.StateDir, audit); err != nil {
		return fail(res, err, exitcode.Generic)
	}

	updated := *rec
	updated.Status = status
	updated.Purge = &manifest.PurgeInfo{
		PurgedAt: finished, PurgedRows: execRes.Deleted,
		Force: task.Force, Reason: task.Reason, Status: status,
	}
	if err := e.store.Append(&updated); err != nil {
		return fail(res, err, exitcode.Generic)
	}
	if err := manifest.WriteDirManifest(filepath.Join(e.cfg.OutDir, rec.Dir), &updated); err != nil {
		return fail(res, err, exitcode.Generic)
	}

	res.DeletedRows = execRes.Deleted
	res.Status = status
	res.Bytes = rec.Bytes
	res.Files = rec.Files
	if execErr != nil {
		code := exitcode.Partial
		if errors.Is(execErr, context.Canceled) {
			code = exitcode.Interrupted
		}
		return fail(res, fmt.Errorf("删除未完成（已删 %d 行）: %w", execRes.Deleted, execErr), code)
	}
	e.log.Info("清理完成", "table", t.Name, "month", w.Label(),
		"deleted", execRes.Deleted, "status", status, "force", task.Force)
	return res
}

func (e *Executor) purgerFor(name string) (source.Purger, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if p, ok := e.purgers[name]; ok {
		return p, nil
	}
	sc, ok := e.cfg.Sources[name]
	if !ok {
		return nil, fmt.Errorf("source %q 不存在", name)
	}
	loc := e.cfg.Location
	var p source.Purger
	var err error
	switch sc.Type {
	case "mysql":
		p, err = source.NewMySQLPurger(name, sc, loc, e.log)
	case "mongodb":
		p, err = source.NewMongoPurger(name, sc, loc, e.log)
	default:
		return nil, fmt.Errorf("source %q 的类型 %q 不支持清理", name, sc.Type)
	}
	if err != nil {
		return nil, err
	}
	e.purgers[name] = p
	return p, nil
}

// startMonth 解析 --before-months 的起始月份：优先 month_range[0]，否则问源端最早月份。
func (e *Executor) startMonth(ctx context.Context, t *config.TableConfig, loc *time.Location) (partition.Window, error) {
	if len(t.Partition.MonthRange) == 2 {
		return partition.FromLabel(t.Partition.MonthRange[0], loc)
	}
	src, err := e.sourceFor(t.Source)
	if err != nil {
		return partition.Window{}, err
	}
	est, ok := src.(interface {
		EarliestMonth(ctx context.Context, t *config.TableConfig) (string, error)
	})
	if !ok {
		return partition.Window{}, fmt.Errorf("表 %s 使用 --before-months 时需要配置 partition.month_range[0]，或数据源支持最早月份查询", t.Name)
	}
	label, err := est.EarliestMonth(ctx, t)
	if err != nil {
		return partition.Window{}, fmt.Errorf("查询表 %s 的最早月份失败: %w", t.Name, err)
	}
	if label == "" {
		return partition.Window{}, fmt.Errorf("表 %s 在源端没有任何数据", t.Name)
	}
	w, err := partition.FromLabel(label, loc)
	if err != nil {
		return partition.Window{}, fmt.Errorf("表 %s 的最早月份 %q 非法: %w", t.Name, label, err)
	}
	return w, nil
}
