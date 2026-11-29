package verify

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"duckdb-archive/internal/config"
	"duckdb-archive/internal/infra"
	"duckdb-archive/internal/manifest"
	"duckdb-archive/internal/partition"
	"duckdb-archive/internal/schema"
	"duckdb-archive/internal/sink"
	"duckdb-archive/internal/source"
)

type fakeSource struct {
	sample []source.SampleRow
}

func (f *fakeSource) Name() string                   { return "fake" }
func (f *fakeSource) Ping(ctx context.Context) error { return nil }
func (f *fakeSource) Columns(ctx context.Context, t *config.TableConfig) ([]source.ColumnMeta, error) {
	return nil, nil
}
func (f *fakeSource) Count(ctx context.Context, t *config.TableConfig, w partition.Window) (int64, error) {
	return 0, nil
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
func (f *fakeSource) Close() error { return nil }
func (f *fakeSource) SampleRows(ctx context.Context, t *config.TableConfig, w partition.Window, keyCols []string, keys [][]string) ([]source.SampleRow, error) {
	return f.sample, nil
}

func loc(t *testing.T) *time.Location {
	t.Helper()
	l, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func table() *config.TableConfig {
	return &config.TableConfig{
		Name:      "orders",
		Partition: config.PartitionConfig{TimeColumn: "ts", By: "month"},
		Cursor:    config.CursorConfig{KeyColumns: []string{"id"}, Mode: "keyset"},
		Verify:    config.VerifyConfig{Level: "count_range", ChecksumSampleRows: 10},
	}
}

const fixtureRows = 10

func fixture(t *testing.T) (string, *manifest.Record, partition.Window) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "part-0001.parquet")
	fields := []schema.Field{
		{Name: "id", DBType: "bigint", ParquetType: schema.TypeInt64},
		{Name: "name", DBType: "varchar(64)", ParquetType: schema.TypeString, Nullable: true},
		{Name: "ts", DBType: "datetime", ParquetType: schema.TypeTimestamp},
	}
	w, err := sink.New(path, fields, sink.Options{BatchHint: 4})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2025, 1, 1, 0, 0, 0, 0, loc(t))
	rows := make([][]any, 0, fixtureRows)
	for i := 0; i < fixtureRows; i++ {
		var name any = "user-" + string(rune('a'+i))
		if i == 2 {
			name = nil
		}
		rows = append(rows, []any{int64(i), name, base.Add(time.Duration(i) * time.Second)})
	}
	if _, err := w.Write(context.Background(), source.Batch{Columns: []string{"id", "name", "ts"}, Rows: rows}); err != nil {
		t.Fatal(err)
	}
	n, err := w.Close()
	if err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	rec := &manifest.Record{
		Table: "orders", Month: "2025-01", Status: manifest.StatusExported,
		ArchivedRows: n,
		Files:        []manifest.FileRecord{{Name: "part-0001.parquet", Rows: n, Bytes: st.Size()}},
	}
	win, err := partition.FromLabel("2025-01", loc(t))
	if err != nil {
		t.Fatal(err)
	}
	return dir, rec, win
}

func runCheck(t *testing.T, dir string, rec *manifest.Record, win partition.Window, level string, exp ExpectedStats, src source.Source) *VerifyResult {
	t.Helper()
	c := &Checker{}
	res, err := c.Check(context.Background(), VerifyRequest{
		Record: rec, Table: table(), Source: src, Window: win, Level: level,
		Expected: exp, ArchiveDir: dir,
	})
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	return res
}

func TestCountOK(t *testing.T) {
	dir, rec, win := fixture(t)
	res := runCheck(t, dir, rec, win, "count", ExpectedStats{}, &fakeSource{})
	if !res.OK {
		t.Fatalf("应通过，diffs=%+v", res.Diffs)
	}
}

func TestCountRowsMismatch(t *testing.T) {
	dir, rec, win := fixture(t)
	rec.ArchivedRows++
	res := runCheck(t, dir, rec, win, "count", ExpectedStats{}, &fakeSource{})
	if len(res.Diffs) != 1 || res.Diffs[0].Kind != KindRowsMismatch {
		t.Fatalf("期望 ROWS_MISMATCH，得到 %+v", res.Diffs)
	}
}

func TestFileUnreadable(t *testing.T) {
	dir, rec, win := fixture(t)
	rec.Files = append(rec.Files, manifest.FileRecord{Name: "part-0002.parquet", Rows: 1})
	res := runCheck(t, dir, rec, win, "count", ExpectedStats{}, &fakeSource{})
	found := false
	for _, d := range res.Diffs {
		if d.Kind == KindFileUnreadable {
			found = true
		}
	}
	if !found {
		t.Fatalf("期望 FILE_UNREADABLE，得到 %+v", res.Diffs)
	}
}

func TestRangeNullMismatch(t *testing.T) {
	dir, rec, win := fixture(t)
	exp := ExpectedStats{
		SourceRows: rec.ArchivedRows,
		NullCounts: map[string]int64{"id": 0, "name": 0, "ts": 0},
	}
	res := runCheck(t, dir, rec, win, "count_range", exp, &fakeSource{})
	found := false
	for _, d := range res.Diffs {
		if d.Kind == KindNullMismatch && d.Column == "name" && d.Expected == "0" && d.Actual == "1" {
			found = true
		}
	}
	if !found {
		t.Fatalf("期望 name 的 NULL_MISMATCH，得到 %+v", res.Diffs)
	}
}

func TestRangeBoundMismatch(t *testing.T) {
	dir, rec, win := fixture(t)
	other, err := partition.FromLabel("2024-12", loc(t))
	if err != nil {
		t.Fatal(err)
	}
	exp := ExpectedStats{SourceRows: rec.ArchivedRows, NullCounts: map[string]int64{"name": 1}}
	res := runCheck(t, dir, rec, other, "count_range", exp, &fakeSource{})
	found := false
	for _, d := range res.Diffs {
		if d.Kind == KindBoundMismatch && d.Column == "ts" {
			found = true
		}
	}
	if !found {
		t.Fatalf("期望 ts 的 BOUND_MISMATCH，得到 %+v", res.Diffs)
	}
	if win.Start.Equal(other.Start) {
		t.Fatal("窗口应不同")
	}
}

func TestRangeRowsMismatch(t *testing.T) {
	dir, rec, win := fixture(t)
	exp := ExpectedStats{SourceRows: rec.ArchivedRows - 3, NullCounts: map[string]int64{"name": 1}}
	res := runCheck(t, dir, rec, win, "count_range", exp, &fakeSource{})
	if len(res.Diffs) == 0 || res.Diffs[0].Kind != KindRowsMismatch {
		t.Fatalf("期望 ROWS_MISMATCH，得到 %+v", res.Diffs)
	}
}

func TestChecksumSampleMismatch(t *testing.T) {
	dir, rec, win := fixture(t)
	base := time.Date(2025, 1, 1, 0, 0, 0, 0, loc(t))
	rows := make([]source.SampleRow, 0, fixtureRows)
	for i := 0; i < fixtureRows; i++ {
		name := "user-" + string(rune('a'+i))
		if i == 2 {
			name = "tampered"
		}
		rows = append(rows, source.SampleRow{
			Columns: []string{"id", "name", "ts"},
			Values:  []any{int64(i), name, base.Add(time.Duration(i) * time.Second)},
		})
	}
	exp := ExpectedStats{SourceRows: rec.ArchivedRows, NullCounts: map[string]int64{"name": 1}}
	res := runCheck(t, dir, rec, win, "checksum", exp, &fakeSource{sample: rows})
	found := false
	for _, d := range res.Diffs {
		if d.Kind == KindSampleMismatch && d.Column == "name" {
			found = true
		}
	}
	if !found {
		t.Fatalf("期望 name 的 SAMPLE_MISMATCH，得到 %+v", res.Diffs)
	}
}

func TestChecksumOK(t *testing.T) {
	dir, rec, win := fixture(t)
	base := time.Date(2025, 1, 1, 0, 0, 0, 0, loc(t))
	rows := make([]source.SampleRow, 0, fixtureRows)
	for i := 0; i < fixtureRows; i++ {
		var name any = "user-" + string(rune('a'+i))
		if i == 2 {
			name = nil
		}
		rows = append(rows, source.SampleRow{
			Columns: []string{"id", "name", "ts"},
			Values:  []any{int64(i), name, base.Add(time.Duration(i) * time.Second)},
		})
	}
	exp := ExpectedStats{SourceRows: rec.ArchivedRows, NullCounts: map[string]int64{"name": 1}}
	res := runCheck(t, dir, rec, win, "checksum", exp, &fakeSource{sample: rows})
	if !res.OK {
		t.Fatalf("checksum 应通过，diffs=%+v", res.Diffs)
	}
}

func TestHashSamplingCoversWholeFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "part-0001.parquet")
	fields := []schema.Field{
		{Name: "id", DBType: "bigint", ParquetType: schema.TypeInt64},
		{Name: "name", DBType: "varchar(64)", ParquetType: schema.TypeString, Nullable: true},
		{Name: "ts", DBType: "datetime", ParquetType: schema.TypeTimestamp},
	}
	w, err := sink.New(path, fields, sink.Options{BatchHint: 50})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2025, 1, 1, 0, 0, 0, 0, loc(t))
	const total = 200
	rows := make([][]any, 0, total)
	for i := 0; i < total; i++ {
		rows = append(rows, []any{int64(i), "u" + string(rune('a'+i%26)), base.Add(time.Duration(i) * time.Second)})
	}
	if _, err := w.Write(context.Background(), source.Batch{Columns: []string{"id", "name", "ts"}, Rows: rows}); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Close(); err != nil {
		t.Fatal(err)
	}
	files := []manifest.FileRecord{{Name: "part-0001.parquet"}}
	sampled, keys, err := readArchivedSample(dir, files, []string{"id"}, 20, total)
	if err != nil {
		t.Fatal(err)
	}
	if len(sampled) == 0 || len(sampled) != len(keys) {
		t.Fatalf("样本为空或 key 数不一致: %d/%d", len(sampled), len(keys))
	}
	if len(sampled) > 80 {
		t.Fatalf("样本量失控: %d", len(sampled))
	}
	maxID := -1
	for _, parts := range keys {
		var id int
		if _, err := fmt.Sscanf(parts[0], "%d", &id); err != nil {
			t.Fatalf("key %q 解析失败: %v", parts[0], err)
		}
		if id > maxID {
			maxID = id
		}
	}
	if maxID < 20 {
		t.Fatalf("抽样只覆盖了前段数据，maxID=%d", maxID)
	}
}
