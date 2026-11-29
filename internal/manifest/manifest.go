// Package manifest 维护归档记录：jsonl 为真源，每个归档目录另有一份 _manifest.json。
package manifest

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// 归档记录状态。
const (
	StatusPending      = "PENDING"
	StatusRunning      = "RUNNING"
	StatusExported     = "EXPORTED"
	StatusFailed       = "FAILED"
	StatusInterrupted  = "INTERRUPTED"
	StatusVerifying    = "VERIFYING"
	StatusVerified     = "VERIFIED"
	StatusVerifyFailed = "VERIFY_FAILED"
	StatusPurged       = "PURGED"
	StatusPurgePartial = "PURGE_PARTIAL"
)

// Record 是一条归档记录，字段名与 json tag 是契约。
type Record struct {
	RunID    string       `json:"run_id"`
	Source   string       `json:"source"`
	Database string       `json:"database"`
	Table    string       `json:"table"`
	Month    string       `json:"month"`
	Dir      string       `json:"dir"`
	Files    []FileRecord `json:"files"`
	// KeyBound 是导出时捕获的主键上界；verify 用它核对同一快照。
	KeyBound     []string   `json:"key_bound,omitempty"`
	ArchivedRows int64      `json:"archived_rows"`
	SourceRows   int64      `json:"source_rows"`
	Bytes        int64      `json:"bytes"`
	SchemaVer    int        `json:"schema_ver"`
	SchemaHash   string     `json:"schema_hash"`
	VerifyLevel  string     `json:"verify_level"`
	Status       string     `json:"status"`
	StartedAt    time.Time  `json:"started_at"`
	FinishedAt   time.Time  `json:"finished_at"`
	FireTime     time.Time  `json:"fire_time"`
	VerifyAt     *time.Time `json:"verify_at,omitempty"`
	Purge        *PurgeInfo `json:"purge,omitempty"`
	Error        string     `json:"error,omitempty"`
}

// FileRecord 描述一个 part 文件。
type FileRecord struct {
	Name   string `json:"name"`
	Rows   int64  `json:"rows"`
	Bytes  int64  `json:"bytes"`
	SHA256 string `json:"sha256"`
}

// PurgeInfo 记录清理结果。
type PurgeInfo struct {
	PurgedAt   time.Time `json:"purged_at"`
	PurgedRows int64     `json:"purged_rows"`
	Force      bool      `json:"force"`
	Reason     string    `json:"reason"`
	Status     string    `json:"purge_status"`
}

// Key 返回 table+month 的唯一键。
func Key(table, month string) string { return table + "/" + month }

// Store 是 manifest.jsonl 的读写入口。
type Store struct {
	path string
	mu   sync.Mutex
}

// Open 打开（或准备创建）指定路径的 manifest 存储。
func Open(path string) *Store { return &Store{path: path} }

// Path 返回 jsonl 路径。
func (s *Store) Path() string { return s.path }

// Append 追加一条记录并 fsync，崩溃最多丢最后一行。
func (s *Store) Append(rec *Record) error {
	data, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("序列化 manifest 记录失败: %w", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
		return fmt.Errorf("创建 manifest 目录失败: %w", err)
	}
	f, err := os.OpenFile(s.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("打开 manifest 失败: %w", err)
	}
	defer f.Close()
	if _, err := f.Write(append(data, 0x0a)); err != nil {
		return fmt.Errorf("写入 manifest 失败: %w", err)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("sync manifest 失败: %w", err)
	}
	return nil
}

// LoadAll 按写入顺序返回全部记录。
func (s *Store) LoadAll() ([]*Record, error) {
	f, err := os.Open(s.path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("打开 manifest 失败: %w", err)
	}
	defer f.Close()
	var out []*Record
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		var rec Record
		if err := json.Unmarshal(line, &rec); err != nil {
			return nil, fmt.Errorf("解析 manifest 行失败: %w", err)
		}
		cp := rec
		out = append(out, &cp)
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("读取 manifest 失败: %w", err)
	}
	return out, nil
}

// Latest 返回每个 (table, month) 的最后一条记录。
func (s *Store) Latest() (map[string]*Record, error) {
	recs, err := s.LoadAll()
	if err != nil {
		return nil, err
	}
	out := make(map[string]*Record, len(recs))
	for _, r := range recs {
		out[Key(r.Table, r.Month)] = r
	}
	return out, nil
}

// LatestFor 返回指定 table+month 的最后一条记录；不存在时返回 nil。
func (s *Store) LatestFor(table, month string) (*Record, error) {
	recs, err := s.LoadAll()
	if err != nil {
		return nil, err
	}
	var found *Record
	for _, r := range recs {
		if r.Table == table && r.Month == month {
			found = r
		}
	}
	return found, nil
}

// WriteDirManifest 在归档目录内写一份 _manifest.json（原子写）。
func WriteDirManifest(dir string, rec *Record) error {
	data, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return fmt.Errorf("序列化目录 manifest 失败: %w", err)
	}
	target := filepath.Join(dir, "_manifest.json")
	tmp := target + ".tmp"
	if err := os.WriteFile(tmp, append(data, 0x0a), 0o644); err != nil {
		return fmt.Errorf("写入目录 manifest 失败: %w", err)
	}
	if err := os.Rename(tmp, target); err != nil {
		os.Remove(tmp)
		return fmt.Errorf("提交目录 manifest 失败: %w", err)
	}
	return nil
}

// ReadDirManifest 读取归档目录内的 _manifest.json。
func ReadDirManifest(dir string) (*Record, error) {
	data, err := os.ReadFile(filepath.Join(dir, "_manifest.json"))
	if err != nil {
		return nil, err
	}
	var rec Record
	if err := json.Unmarshal(data, &rec); err != nil {
		return nil, fmt.Errorf("解析目录 manifest 失败: %w", err)
	}
	return &rec, nil
}
