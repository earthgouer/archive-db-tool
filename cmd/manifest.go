package cmd

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"duckdb-archive/internal/manifest"
	"duckdb-archive/internal/schema"
	"duckdb-archive/internal/sink"
	"duckdb-archive/internal/source"
)

// RunManifest 查询归档记录。--snapshot/--rebuild 属于 M7。
func RunManifest(args []string, stdout io.Writer) (int, error) {
	fs := flag.NewFlagSet("manifest", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	var g Globals
	RegisterGlobals(fs, &g)
	list := fs.Bool("list", false, "列出每个 table+month 的最新记录")
	snapshot := fs.Bool("snapshot", false, "生成 manifest.parquet 快照（M7）")
	rebuild := fs.Bool("rebuild", false, "从归档目录重建 manifest")
	compactM := fs.Bool("compact", false, "压缩 jsonl，只保留每个 table+month 的最新记录")
	var tables stringList
	fs.Var(&tables, "table", "只显示指定表（可重复）")
	if err := fs.Parse(args); err != nil {
		return ExitConfig, nil
	}
	if fs.NArg() > 0 {
		return ExitConfig, fmt.Errorf("manifest 不接受多余参数 %q", fs.Arg(0))
	}
	if err := g.RejectForce("manifest"); err != nil {
		return ExitConfig, err
	}
	switch {
	case *snapshot:
		return runSnapshot(g, stdout)
	case *rebuild:
		return runRebuild(g, stdout)
	case *compactM:
		return runCompactManifest(g, stdout)
	case !*list:
		return ExitConfig, fmt.Errorf("manifest 需要 --list / --snapshot / --rebuild 之一")
	}
	cfg, err := g.LoadConfig()
	if err != nil {
		return ExitConfig, err
	}
	store := manifest.Open(filepath.Join(cfg.StateDir, "manifest.jsonl"))
	latest, err := store.Latest()
	if err != nil {
		return ExitGeneric, err
	}
	only := make(map[string]bool, len(tables))
	for _, n := range tables {
		only[n] = true
	}
	recs := make([]*manifest.Record, 0, len(latest))
	for _, r := range latest {
		if len(only) > 0 && !only[r.Table] {
			continue
		}
		recs = append(recs, r)
	}
	sort.Slice(recs, func(i, j int) bool {
		if recs[i].Table != recs[j].Table {
			return recs[i].Table < recs[j].Table
		}
		return recs[i].Month < recs[j].Month
	})
	if g.JSON {
		enc := json.NewEncoder(stdout)
		enc.SetEscapeHTML(false)
		enc.SetIndent("", "  ")
		if err := enc.Encode(recs); err != nil {
			return ExitGeneric, err
		}
		return ExitOK, nil
	}
	fmt.Fprintf(stdout, "%-18s %-8s %12s %12s %-14s %s\n", "TABLE", "MONTH", "ROWS", "BYTES", "STATUS", "DIR")
	for _, r := range recs {
		fmt.Fprintf(stdout, "%-18s %-8s %12d %12d %-14s %s\n",
			r.Table, r.Month, r.ArchivedRows, r.Bytes, r.Status, r.Dir)
	}
	return ExitOK, nil
}

// runSnapshot 把最新记录导出为 manifest.parquet。
func runSnapshot(g Globals, stdout io.Writer) (int, error) {
	cfg, err := g.LoadConfig()
	if err != nil {
		return ExitConfig, err
	}
	store := manifest.Open(filepath.Join(cfg.StateDir, "manifest.jsonl"))
	latest, err := store.Latest()
	if err != nil {
		return ExitGeneric, err
	}
	recs := make([]*manifest.Record, 0, len(latest))
	for _, r := range latest {
		recs = append(recs, r)
	}
	sort.Slice(recs, func(i, j int) bool {
		if recs[i].Table != recs[j].Table {
			return recs[i].Table < recs[j].Table
		}
		return recs[i].Month < recs[j].Month
	})
	fields := []schema.Field{
		{Name: "table", DBType: "varchar", ParquetType: schema.TypeString},
		{Name: "month", DBType: "varchar", ParquetType: schema.TypeString},
		{Name: "run_id", DBType: "varchar", ParquetType: schema.TypeString, Nullable: true},
		{Name: "source", DBType: "varchar", ParquetType: schema.TypeString, Nullable: true},
		{Name: "database_name", DBType: "varchar", ParquetType: schema.TypeString, Nullable: true},
		{Name: "dir", DBType: "varchar", ParquetType: schema.TypeString, Nullable: true},
		{Name: "archived_rows", DBType: "bigint", ParquetType: schema.TypeInt64},
		{Name: "source_rows", DBType: "bigint", ParquetType: schema.TypeInt64},
		{Name: "bytes", DBType: "bigint", ParquetType: schema.TypeInt64},
		{Name: "schema_ver", DBType: "int", ParquetType: schema.TypeInt32},
		{Name: "schema_hash", DBType: "varchar", ParquetType: schema.TypeString, Nullable: true},
		{Name: "verify_level", DBType: "varchar", ParquetType: schema.TypeString, Nullable: true},
		{Name: "status", DBType: "varchar", ParquetType: schema.TypeString, Nullable: true},
		{Name: "error", DBType: "varchar", ParquetType: schema.TypeString, Nullable: true},
		{Name: "started_at", DBType: "datetime", ParquetType: schema.TypeTimestamp, Nullable: true},
		{Name: "finished_at", DBType: "datetime", ParquetType: schema.TypeTimestamp, Nullable: true},
		{Name: "fire_time", DBType: "datetime", ParquetType: schema.TypeTimestamp, Nullable: true},
	}
	cols := make([]string, len(fields))
	for i, f := range fields {
		cols[i] = f.Name
	}
	path := filepath.Join(cfg.StateDir, "manifest.parquet")
	w, err := sink.New(path, fields, sink.Options{MaxRowGroupBytes: cfg.RowGroupMaxBytes, BatchHint: cfg.BatchRows})
	if err != nil {
		return ExitGeneric, err
	}
	rows := make([][]any, 0, len(recs))
	for _, r := range recs {
		var errMsg any
		if r.Error != "" {
			errMsg = r.Error
		}
		rows = append(rows, []any{
			r.Table, r.Month, r.RunID, r.Source, r.Database, r.Dir,
			r.ArchivedRows, r.SourceRows, r.Bytes, int32(r.SchemaVer), r.SchemaHash,
			r.VerifyLevel, r.Status, errMsg, r.StartedAt, r.FinishedAt, r.FireTime,
		})
	}
	if len(rows) > 0 {
		if _, err := w.Write(context.Background(), source.Batch{Columns: cols, Rows: rows}); err != nil {
			return ExitGeneric, err
		}
	}
	n, err := w.Close()
	if err != nil {
		return ExitGeneric, err
	}
	fmt.Fprintf(stdout, "manifest 快照已生成：%s（%d 条记录）\n", path, n)
	return ExitOK, nil
}

// runRebuild 从归档目录重建记录并追加到 manifest.jsonl。
func runRebuild(g Globals, stdout io.Writer) (int, error) {
	cfg, err := g.LoadConfig()
	if err != nil {
		return ExitConfig, err
	}
	store := manifest.Open(filepath.Join(cfg.StateDir, "manifest.jsonl"))
	rebuilt, err := rebuildFromDirs(cfg.OutDir)
	if err != nil {
		return ExitGeneric, err
	}
	for _, rec := range rebuilt {
		if err := store.Append(rec); err != nil {
			return ExitGeneric, err
		}
	}
	fmt.Fprintf(stdout, "已重建 %d 条记录并追加到 manifest\n", len(rebuilt))
	return ExitOK, nil
}

func rebuildFromDirs(outDir string) ([]*manifest.Record, error) {
	var out []*manifest.Record
	err := filepath.Walk(outDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return nil
		}
		if !info.IsDir() || !strings.HasPrefix(info.Name(), "month=") {
			return nil
		}
		month := strings.TrimPrefix(info.Name(), "month=")
		year := strings.TrimPrefix(filepath.Base(filepath.Dir(path)), "year=")
		rel, relErr := filepath.Rel(outDir, path)
		if relErr != nil {
			return nil
		}
		if rec, err := manifest.ReadDirManifest(path); err == nil {
			out = append(out, rec)
			return nil
		}
		parts := strings.Split(filepath.ToSlash(rel), "/")
		var sourceName, database, table string
		if len(parts) >= 4 {
			sourceName, database, table = parts[0], parts[1], parts[2]
		}
		entries, err := os.ReadDir(path)
		if err != nil {
			return nil
		}
		rec := &manifest.Record{
			Source: sourceName, Database: database, Table: table,
			Month: year + "-" + month, Dir: filepath.ToSlash(rel),
			Status: manifest.StatusExported,
		}
		for _, e := range entries {
			if e.IsDir() || !strings.HasSuffix(e.Name(), ".parquet") {
				continue
			}
			full := filepath.Join(path, e.Name())
			rows, err := sink.ReadFooterRows(full)
			if err != nil {
				continue
			}
			st, _ := os.Stat(full)
			sum, size, err := fileSHA256(full)
			if err != nil {
				continue
			}
			rec.Files = append(rec.Files, manifest.FileRecord{Name: e.Name(), Rows: rows, Bytes: size, SHA256: sum})
			rec.ArchivedRows += rows
			rec.Bytes += size
			if st != nil && st.ModTime().After(rec.FinishedAt) {
				rec.FinishedAt = st.ModTime()
				rec.StartedAt = st.ModTime()
			}
		}
		out = append(out, rec)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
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

// runCompactManifest 重写 manifest.jsonl，只保留每个 table+month 的最后一条。
func runCompactManifest(g Globals, stdout io.Writer) (int, error) {
	cfg, err := g.LoadConfig()
	if err != nil {
		return ExitConfig, err
	}
	path := filepath.Join(cfg.StateDir, "manifest.jsonl")
	store := manifest.Open(path)
	all, err := store.LoadAll()
	if err != nil {
		return ExitGeneric, err
	}
	last := make(map[string]*manifest.Record, len(all))
	for _, r := range all {
		last[manifest.Key(r.Table, r.Month)] = r
	}
	// 按最后出现顺序写回，保持时间线可读。
	order := make([]string, 0, len(last))
	seen := make(map[string]bool, len(last))
	for i := len(all) - 1; i >= 0; i-- {
		k := manifest.Key(all[i].Table, all[i].Month)
		if !seen[k] {
			seen[k] = true
			order = append(order, k)
		}
	}
	for i, j := 0, len(order)-1; i < j; i, j = i+1, j-1 {
		order[i], order[j] = order[j], order[i]
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return ExitGeneric, err
	}
	enc := json.NewEncoder(f)
	for _, k := range order {
		if err := enc.Encode(last[k]); err != nil {
			f.Close()
			os.Remove(tmp)
			return ExitGeneric, err
		}
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmp)
		return ExitGeneric, err
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return ExitGeneric, err
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return ExitGeneric, err
	}
	fmt.Fprintf(stdout, "manifest 已压缩：%d 条 → %d 条\n", len(all), len(order))
	return ExitOK, nil
}
