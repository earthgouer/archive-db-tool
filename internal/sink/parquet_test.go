package sink

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"

	"duckdb-archive/internal/schema"
	"duckdb-archive/internal/source"
)

type testRow struct {
	id    int64
	name  *string
	score *float64
	ts    int64
	day   int32
}

func readAll(t *testing.T, path string) ([]testRow, *parquet.Schema) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("打开 parquet 失败: %v", err)
	}
	defer f.Close()
	r := parquet.NewReader(f)
	defer r.Close()
	ps := r.Schema()
	idx := map[string]int{}
	for i, c := range ps.Columns() {
		idx[c[0]] = i
	}
	var out []testRow
	buf := make([]parquet.Row, 64)
	for {
		n, err := r.ReadRows(buf)
		for i := 0; i < n; i++ {
			row := buf[i]
			var tr testRow
			tr.id = row[idx["id"]].Int64()
			if v := row[idx["name"]]; v.DefinitionLevel() > 0 {
				s := v.String()
				tr.name = &s
			}
			if v := row[idx["score"]]; v.DefinitionLevel() > 0 {
				d := v.Double()
				tr.score = &d
			}
			tr.ts = row[idx["ts"]].Int64()
			tr.day = row[idx["day"]].Int32()
			out = append(out, tr)
		}
		if err != nil {
			break
		}
	}
	return out, ps
}

func fields() []schema.Field {
	return []schema.Field{
		{Name: "id", DBType: "bigint", ParquetType: schema.TypeInt64, Ordinal: 0},
		{Name: "name", DBType: "varchar(64)", ParquetType: schema.TypeString, Nullable: true, Ordinal: 1},
		{Name: "score", DBType: "double", ParquetType: schema.TypeDouble, Nullable: true, Ordinal: 2},
		{Name: "ts", DBType: "datetime", ParquetType: schema.TypeTimestamp, Ordinal: 3},
		{Name: "day", DBType: "date", ParquetType: schema.TypeDate, Ordinal: 4},
	}
}

func TestWriteReadRoundTripWithNulls(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "part-0001.parquet")
	w, err := New(path, fields(), Options{MaxRowGroupBytes: 64 << 10, BatchHint: 100})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	base := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	const total = 1000
	cols := []string{"id", "name", "score", "ts", "day"}
	for start := 0; start < total; start += 100 {
		rows := make([][]any, 0, 100)
		for i := start; i < start+100; i++ {
			var name any
			var score any
			if i%7 == 0 {
				name = nil
			} else {
				name = fmt.Sprintf("user-%04d", i)
			}
			if i%11 == 0 {
				score = nil
			} else {
				score = float64(i) / 3
			}
			rows = append(rows, []any{
				int64(i), name, score, base.Add(time.Duration(i) * time.Second), int32(20000 + i),
			})
		}
		if _, err := w.Write(context.Background(), source.Batch{Columns: cols, Rows: rows}); err != nil {
			t.Fatalf("Write: %v", err)
		}
	}
	n, err := w.Close()
	if err != nil {
		t.Fatalf("Close: %v", err)
	}
	if n != total {
		t.Fatalf("Close 返回行数 = %d, want %d", n, total)
	}
	if _, err := os.Stat(path + ".tmp"); !os.IsNotExist(err) {
		t.Fatalf(".tmp 未被清理: %v", err)
	}

	rows, _ := readAll(t, path)
	if len(rows) != total {
		t.Fatalf("读回 %d 行, want %d", len(rows), total)
	}
	for i, r := range rows {
		if r.id != int64(i) {
			t.Fatalf("第 %d 行 id = %d", i, r.id)
		}
		if i%7 == 0 {
			if r.name != nil {
				t.Fatalf("第 %d 行 name 应为 null, 实际 %q", i, *r.name)
			}
		} else if r.name == nil || *r.name != fmt.Sprintf("user-%04d", i) {
			t.Fatalf("第 %d 行 name 错误: %v", i, r.name)
		}
		if i%11 == 0 {
			if r.score != nil {
				t.Fatalf("第 %d 行 score 应为 null", i)
			}
		} else if r.score == nil || *r.score != float64(i)/3 {
			t.Fatalf("第 %d 行 score 错误: %v", i, r.score)
		}
		if want := base.Add(time.Duration(i) * time.Second).UnixMicro(); r.ts != want {
			t.Fatalf("第 %d 行 ts = %d, want %d", i, r.ts, want)
		}
		if r.day != int32(20000+i) {
			t.Fatalf("第 %d 行 day = %d", i, r.day)
		}
	}
}

// TestColumnOrderDiffersFromDeclaration 是最关键的一条：parquet.Group 是 map，
// 列顺序按字典序，必须按 schema.Columns() 建立映射，否则数据会静默串列。
func TestColumnOrderDiffersFromDeclaration(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "order.parquet")
	fs := []schema.Field{
		{Name: "z", DBType: "bigint", ParquetType: schema.TypeInt64, Ordinal: 0},
		{Name: "a", DBType: "varchar(8)", ParquetType: schema.TypeString, Ordinal: 1},
	}
	w, err := New(path, fs, Options{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	cols := []string{"z", "a"}
	rows := [][]any{
		{int64(1), "one"},
		{int64(2), "two"},
		{int64(3), "three"},
	}
	if _, err := w.Write(context.Background(), source.Batch{Columns: cols, Rows: rows}); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if _, err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	r := parquet.NewReader(f)
	defer r.Close()
	colsOrder := r.Schema().Columns()
	if len(colsOrder) != 2 || colsOrder[0][0] != "a" || colsOrder[1][0] != "z" {
		t.Fatalf("列顺序 = %v, 期望字典序 [a z]", colsOrder)
	}
	buf := make([]parquet.Row, 10)
	n, _ := r.ReadRows(buf)
	if n != 3 {
		t.Fatalf("读回 %d 行", n)
	}
	for i := 0; i < n; i++ {
		row := buf[i]
		if got := row[0].String(); got != []string{"one", "two", "three"}[i] {
			t.Fatalf("第 %d 行 a 列 = %q", i, got)
		}
		if got := row[1].Int64(); got != int64(i+1) {
			t.Fatalf("第 %d 行 z 列 = %d", i, got)
		}
	}
}

func TestWriteStopsOnCanceledContext(t *testing.T) {
	dir := t.TempDir()
	w, err := New(filepath.Join(dir, "cancel.parquet"), fields(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	rows := [][]any{{int64(1), "x", nil, time.Now(), int32(0)}}
	if _, err := w.Write(ctx, source.Batch{Columns: []string{"id", "name", "score", "ts", "day"}, Rows: rows}); err == nil {
		t.Fatal("context 取消后 Write 应返回错误")
	}
	if _, err := w.Close(); err != nil {
		t.Fatalf("Close 应能清理: %v", err)
	}
}

func TestFooterRowsFromFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "footer.parquet")
	w, err := New(path, fields(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(context.Background(), source.Batch{
		Columns: []string{"id", "name", "score", "ts", "day"},
		Rows:    [][]any{{int64(1), "x", 1.5, time.Unix(0, 0), int32(1)}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Close(); err != nil {
		t.Fatal(err)
	}
	n, err := ReadFooterRows(path)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("footer 行数 = %d, want 1", n)
	}
}
