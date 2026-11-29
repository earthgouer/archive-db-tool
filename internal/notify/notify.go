// Package notify 负责把异常结果推送到配置的 webhook。
package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"duckdb-archive/internal/config"
)

// Event 是告警负载，字段名对外稳定。
type Event struct {
	Command  string    `json:"command"`
	ExitCode int       `json:"exit_code"`
	Time     time.Time `json:"time"`
	Summary  string    `json:"summary,omitempty"`
	Host     string    `json:"host,omitempty"`
}

// ShouldSend 判断该退出码是否需要告警。
func ShouldSend(cfg *config.Config, code int) bool {
	if cfg.Notify.Webhook == "" {
		return false
	}
	for _, c := range cfg.Notify.OnCodes {
		if c == code {
			return true
		}
	}
	return false
}

// NewEvent 构造带主机名的事件。
func NewEvent(command string, code int, summary string, now time.Time) Event {
	host, _ := os.Hostname()
	return Event{Command: command, ExitCode: code, Time: now, Summary: summary, Host: host}
}

// Send 发送告警；未命中 on_codes 或未配置 webhook 时直接返回 nil。
func Send(ctx context.Context, cfg *config.Config, ev Event) error {
	if !ShouldSend(cfg, ev.ExitCode) {
		return nil
	}
	timeout, err := config.ParseDuration(cfg.Notify.Timeout)
	if err != nil || timeout <= 0 {
		timeout = 5 * time.Second
	}
	body, err := json.Marshal(ev)
	if err != nil {
		return fmt.Errorf("序列化告警失败: %w", err)
	}
	sendCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(sendCtx, http.MethodPost, cfg.Notify.Webhook, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("构造告警请求失败: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("发送告警失败: %w", err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("告警返回非 2xx: %d", resp.StatusCode)
	}
	return nil
}
