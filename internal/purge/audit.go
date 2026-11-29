package purge

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// AuditRecord 是一条清理审计记录（state/purge.jsonl）。
type AuditRecord struct {
	PurgeID            string    `json:"purge_id"`
	Table              string    `json:"table"`
	Month              string    `json:"month"`
	Window             [2]string `json:"window"`
	Where              string    `json:"where"`
	ArchivedRows       int64     `json:"archived_rows"`
	SourceRowsAtCheck  int64     `json:"source_rows_at_check"`
	ExpectedDeleteRows int64     `json:"expected_delete_rows"`
	DeletedRows        int64     `json:"deleted_rows"`
	ParquetSHA256OK    bool      `json:"parquet_sha256_ok"`
	AccountMode        string    `json:"account_mode"`
	VerifyAgeHours     float64   `json:"verify_age_hours"`
	Force              bool      `json:"force"`
	Reason             string    `json:"reason"`
	Operator           string    `json:"operator"`
	Host               string    `json:"host"`
	StartedAt          time.Time `json:"started_at"`
	FinishedAt         time.Time `json:"finished_at"`
	Status             string    `json:"status"`
	Checkpoint         struct {
		LastID string `json:"last_id"`
	} `json:"checkpoint"`
}

// AppendAudit 追加审计记录并 fsync。
func AppendAudit(stateDir string, rec *AuditRecord) error {
	path := filepath.Join(stateDir, "purge.jsonl")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	data, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("序列化审计记录失败: %w", err)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.Write(append(data, 0x0a)); err != nil {
		return err
	}
	return f.Sync()
}
