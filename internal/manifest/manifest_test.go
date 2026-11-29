package manifest

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestAppendAndLatestOverride(t *testing.T) {
	dir := t.TempDir()
	s := Open(filepath.Join(dir, "manifest.jsonl"))
	now := time.Now()
	recs := []*Record{
		{RunID: "r1", Table: "orders", Month: "2025-01", Status: StatusExported, ArchivedRows: 10, StartedAt: now},
		{RunID: "r2", Table: "orders", Month: "2025-02", Status: StatusExported, ArchivedRows: 20, StartedAt: now},
		{RunID: "r3", Table: "orders", Month: "2025-01", Status: StatusVerified, ArchivedRows: 11, StartedAt: now},
	}
	for _, r := range recs {
		if err := s.Append(r); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	all, err := s.LoadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 3 {
		t.Fatalf("LoadAll 行数 = %d, want 3", len(all))
	}
	latest, err := s.Latest()
	if err != nil {
		t.Fatal(err)
	}
	if len(latest) != 2 {
		t.Fatalf("Latest 应有 2 个 table+month，实际 %d", len(latest))
	}
	got := latest[Key("orders", "2025-01")]
	if got == nil || got.RunID != "r3" || got.Status != StatusVerified {
		t.Fatalf("同月多次 run 应取最后一条，得到 %+v", got)
	}
	single, err := s.LatestFor("orders", "2025-02")
	if err != nil {
		t.Fatal(err)
	}
	if single == nil || single.ArchivedRows != 20 {
		t.Fatalf("LatestFor 结果异常: %+v", single)
	}
	if missing, err := s.LatestFor("orders", "2024-01"); err != nil || missing != nil {
		t.Fatalf("不存在的月份应返回 nil，得到 %+v, %v", missing, err)
	}
}

func TestLoadAllMissingFile(t *testing.T) {
	s := Open(filepath.Join(t.TempDir(), "nope.jsonl"))
	recs, err := s.LoadAll()
	if err != nil || len(recs) != 0 {
		t.Fatalf("文件不存在时应返回空列表，得到 %v, %v", recs, err)
	}
}

func TestDirManifestRoundTrip(t *testing.T) {
	dir := t.TempDir()
	rec := &Record{
		RunID: "run1", Table: "orders", Month: "2025-01", Status: StatusExported,
		ArchivedRows: 123, Files: []FileRecord{{Name: "part-0001.parquet", Rows: 123, Bytes: 4096, SHA256: "abc"}},
	}
	if err := WriteDirManifest(dir, rec); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "_manifest.json")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "_manifest.json.tmp")); !os.IsNotExist(err) {
		t.Fatal(".tmp 未被清理")
	}
	got, err := ReadDirManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got.RunID != rec.RunID || got.ArchivedRows != 123 || len(got.Files) != 1 {
		t.Fatalf("读回的目录 manifest 不一致: %+v", got)
	}
}
