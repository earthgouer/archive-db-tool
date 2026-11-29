package notify

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"duckdb-archive/internal/config"
)

func TestShouldSend(t *testing.T) {
	cfg := &config.Config{}
	cfg.Notify.Webhook = "http://example.com/hook"
	cfg.Notify.OnCodes = []int{2, 7, 8}
	if !ShouldSend(cfg, 2) || !ShouldSend(cfg, 8) {
		t.Fatal("命中 on_codes 应发送")
	}
	if ShouldSend(cfg, 0) {
		t.Fatal("退出码 0 不应发送")
	}
	cfg.Notify.Webhook = ""
	if ShouldSend(cfg, 2) {
		t.Fatal("未配置 webhook 不应发送")
	}
}

func TestSendPostsEvent(t *testing.T) {
	var got Event
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("请求格式不对: %s %s", r.Method, r.Header.Get("Content-Type"))
		}
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Errorf("解码失败: %v", err)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	cfg := &config.Config{}
	cfg.Notify.Webhook = srv.URL
	cfg.Notify.OnCodes = []int{2}
	cfg.Notify.Timeout = "2s"
	ev := NewEvent("export", 2, "checksum mismatch", time.Now())
	if err := Send(context.Background(), cfg, ev); err != nil {
		t.Fatal(err)
	}
	if got.Command != "export" || got.ExitCode != 2 || got.Summary != "checksum mismatch" {
		t.Fatalf("收到的告警不对: %+v", got)
	}
}

func TestSendSkipsUnlistedCode(t *testing.T) {
	called := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
	}))
	defer srv.Close()
	cfg := &config.Config{}
	cfg.Notify.Webhook = srv.URL
	cfg.Notify.OnCodes = []int{2}
	if err := Send(context.Background(), cfg, NewEvent("export", 0, "", time.Now())); err != nil {
		t.Fatal(err)
	}
	if called {
		t.Fatal("未命中 on_codes 不应发请求")
	}
}

func TestSendRejectsNon2xx(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()
	cfg := &config.Config{}
	cfg.Notify.Webhook = srv.URL
	cfg.Notify.OnCodes = []int{7}
	cfg.Notify.Timeout = "2s"
	if err := Send(context.Background(), cfg, NewEvent("purge", 7, "", time.Now())); err == nil {
		t.Fatal("非 2xx 应返回错误")
	}
}
