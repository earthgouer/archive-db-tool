package cmd

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"

	"github.com/parquet-go/parquet-go"

	"duckdb-archive/internal/clock"
	"duckdb-archive/internal/config"
	"duckdb-archive/internal/executor"
	"duckdb-archive/internal/manifest"
	"duckdb-archive/internal/partition"
	"duckdb-archive/internal/schema"
	"duckdb-archive/internal/sink"
	"duckdb-archive/internal/source"
)

// RunCompact 把同一 table+month 的多个 part 合并成一个，行数必须守恒。
func RunCompact(args []string, stdout io.Writer) (int, error) {
	fs := flag.NewFlagSet("compact", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	var g Globals
	RegisterGlobals(fs, &g)
	var m MonthFlags
	registerMonthFlags(fs, &m)
	var tables stringList
	fs.Var(&tables, "table", "要合并的表（必填，可重复）")
	if err := fs.Parse(args); err != nil {
		return ExitConfig, nil
	}
	if fs.NArg() > 0 {
		return ExitConfig, fmt.Errorf("compact 不接受多余参数 %q", fs.Arg(0))
	}
	if err := g.RejectForce("compact"); err != nil {
		return ExitConfig, err
	}
	if m.BeforeMonths > 0 {
		return ExitConfig, fmt.Errorf("compact 不支持 --before-months")
	}
	if m.Month == "" && (m.From == "" || m.To == "") {
		return ExitConfig, fmt.Errorf("compact 需要 --month 或 --from --to")
	}
	cfg, err := g.LoadConfig()
	if err != nil {
		return ExitConfig, err
	}
	logger, closeLog, err := newLogger(g, cfg)
	if err != nil {
		return ExitSource, err
	}
	defer closeLog()

	store := manifest.Open(filepath.Join(cfg.StateDir, "manifest.jsonl"))
	windows, err := partition.Solve(partition.MonthSpec{Month: m.Month, From: m.From, To: m.To}, clock.Real{}.Now(), cfg.Location)
	if err != nil {
		return ExitConfig, err
	}
	var results []executor.TableResult
	for _, name := range tables {
		var table *config.TableConfig
		for i := range cfg.Tables {
			if cfg.Tables[i].Name == name {
				table = &cfg.Tables[i]
				break
			}
		}
		if table == nil {
			return ExitConfig, fmt.Errorf("表 %q 不在配置中", name)
		}
		for _, w := range windows {
			tr := compactOne(cfg, store, table, w, logger)
			results = append(results, tr)
		}
	}
	if g.JSON {
		enc := json.NewEncoder(stdout)
		enc.SetEscapeHTML(false)
		enc.SetIndent("", "  ")
		_ = enc.Encode(results)
	} else {
		fmt.Fprintf(stdout, "%-18s %-8s %12s  %s\n", "TABLE", "MONTH", "ROWS", "STATUS")
		for _, tr := range results {
			status := tr.Status
			if tr.Error != "" {
				status = "FAILED: " + tr.Error
			}
			fmt.Fprintf(stdout, "%-18s %-8s %12d  %s\n", tr.Table, tr.Month, tr.ArchivedRows, status)
		}
	}
	for _, tr := range results {
		if tr.Error != "" {
			if tr.Status == "ROWS_MISMATCH" {
				return ExitVerifyFailed, nil
			}
			return ExitGeneric, nil
		}
	}
	return ExitOK, nil
}

func compactOne(cfg *config.Config, store *manifest.Store, t *config.TableConfig, w partition.Window, logger *slog.Logger) executor.TableResult {
	res := executor.TableResult{Table: t.Name, Month: w.Label()}
	rec, err := store.LatestFor(t.Name, w.Label())
	if err != nil {
		res.Error = err.Error()
		return res
	}
	if rec == nil {
		res.Error = "没有归档记录"
		return res
	}
	res.ArchivedRows = rec.ArchivedRows
	if len(rec.Files) <= 1 {
		res.Status = "SKIPPED(单文件)"
		return res
	}
	fields, err := loadSnapshotFields(cfg, t.Name, rec.SchemaVer)
	if err != nil {
		res.Error = err.Error()
		return res
	}
	dir := filepath.Join(cfg.OutDir, rec.Dir)
	merged := filepath.Join(dir, "compact-merged.parquet")
	cols := make([]string, len(fields))
	for i, f := range fields {
		cols[i] = f.Name
	}
	out, err := sink.New(merged, fields, sink.Options{MaxRowGroupBytes: cfg.RowGroupMaxBytes, BatchHint: cfg.BatchRows})
	if err != nil {
		res.Error = err.Error()
		return res
	}
	var total int64
	for _, fr := range rec.Files {
		if err := copyParquetFile(filepath.Join(dir, fr.Name), fields, cols, out); err != nil {
			if a, ok := out.(interface{ Abort() error }); ok {
				_ = a.Abort()
			}
			os.Remove(merged)
			res.Error = err.Error()
			return res
		}
	}
	newRows, err := out.Close()
	if err != nil {
		os.Remove(merged)
		res.Error = err.Error()
		return res
	}
	_ = total
	if newRows != rec.ArchivedRows {
		os.Remove(merged)
		res.Status = "ROWS_MISMATCH"
		res.Error = fmt.Sprintf("合并后行数 %d != 原记录 %d", newRows, rec.ArchivedRows)
		return res
	}
	for _, fr := range rec.Files {
		os.Remove(filepath.Join(dir, fr.Name))
	}
	final := filepath.Join(dir, "part-0001.parquet")
	if err := os.Rename(merged, final); err != nil {
		res.Error = err.Error()
		return res
	}
	sum, size, err := fileSHA256(final)
	if err != nil {
		res.Error = err.Error()
		return res
	}
	updated := *rec
	updated.Files = []manifest.FileRecord{{Name: "part-0001.parquet", Rows: newRows, Bytes: size, SHA256: sum}}
	updated.ArchivedRows = newRows
	updated.Bytes = size
	if err := store.Append(&updated); err != nil {
		res.Error = err.Error()
		return res
	}
	if err := manifest.WriteDirManifest(dir, &updated); err != nil {
		res.Error = err.Error()
		return res
	}
	res.ArchivedRows = newRows
	res.Bytes = size
	res.Files = updated.Files
	res.Status = "COMPACTED"
	logger.Info("合并完成", "table", t.Name, "month", w.Label(), "rows", newRows, "files_before", len(rec.Files))
	return res
}

func loadSnapshotFields(cfg *config.Config, table string, ver int) ([]schema.Field, error) {
	path := filepath.Join(cfg.StateDir, "schema", table, fmt.Sprintf("schema_v%d.json", ver))
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("读取 schema 快照失败（%s）: %w", path, err)
	}
	var fields []schema.Field
	if err := json.Unmarshal(data, &fields); err != nil {
		return nil, err
	}
	return fields, nil
}

func copyParquetFile(path string, fields []schema.Field, cols []string, out sink.Writer) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	r := parquet.NewReader(f)
	defer r.Close()
	idx := map[string]int{}
	for i, c := range r.Schema().Columns() {
		idx[c[0]] = i
	}
	buf := make([]parquet.Row, 512)
	batch := make([][]any, 0, 512)
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if _, err := out.Write(context.Background(), source.Batch{Columns: cols, Rows: batch}); err != nil {
			return err
		}
		batch = batch[:0]
		return nil
	}
	for {
		n, err := r.ReadRows(buf)
		for i := 0; i < n; i++ {
			row := buf[i]
			vals := make([]any, len(fields))
			for j, fd := range fields {
				pos, ok := idx[fd.Name]
				if !ok || pos >= len(row) {
					continue
				}
				vals[j] = parquetValueToGo(row[pos], fd)
			}
			batch = append(batch, vals)
			if len(batch) >= 512 {
				if err := flush(); err != nil {
					return err
				}
			}
		}
		if err != nil {
			break
		}
		if n == 0 {
			break
		}
	}
	return flush()
}

func parquetValueToGo(v parquet.Value, f schema.Field) any {
	if v.IsNull() {
		return nil
	}
	switch f.ParquetType {
	case schema.TypeInt32, schema.TypeDate:
		return v.Int32()
	case schema.TypeInt64, schema.TypeTimestamp:
		return v.Int64()
	case schema.TypeFloat:
		return v.Float()
	case schema.TypeDouble:
		return v.Double()
	case schema.TypeBoolean:
		return v.Boolean()
	case schema.TypeString:
		return string(v.ByteArray())
	case schema.TypeByteArray:
		out := make([]byte, len(v.ByteArray()))
		copy(out, v.ByteArray())
		return out
	default:
		return v.String()
	}
}
