package infra

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// Checkpoint 是断点续传游标。
// 恢复时只用 LastKeyRaw（JSON 往返会把数字变成 float64，int64 主键会丢精度）。
type Checkpoint struct {
	RunID      string   `json:"run_id"`
	Table      string   `json:"table"`
	Month      string   `json:"month"`
	FileIdx    int      `json:"file_idx"`
	LastKey    []any    `json:"last_key"`
	LastKeyRaw []string `json:"last_key_raw"`
	// PartStartKeyRaw 是当前分片开始处的游标；恢复时从这里重读当前分片，避免丢行。
	PartStartKeyRaw []string  `json:"part_start_key_raw,omitempty"`
	RowsInFile      int64     `json:"rows_in_file"`
	RowsTotal       int64     `json:"rows_total"`
	UpdatedAt       time.Time `json:"updated_at"`
}

// SaveCheckpoint 原子写断点文件（.tmp + rename）。
func SaveCheckpoint(path string, c *Checkpoint) error {
	data, err := json.Marshal(c)
	if err != nil {
		return fmt.Errorf("序列化断点失败: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("创建断点目录失败: %w", err)
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, append(data, 0x0a), 0o644); err != nil {
		return fmt.Errorf("写入断点失败: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return fmt.Errorf("提交断点失败: %w", err)
	}
	return nil
}

// LoadCheckpoint 读取断点；文件不存在时返回 os.ErrNotExist。
func LoadCheckpoint(path string) (*Checkpoint, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c Checkpoint
	if err := json.Unmarshal(data, &c); err != nil {
		return nil, fmt.Errorf("解析断点 %s 失败: %w", path, err)
	}
	return &c, nil
}
