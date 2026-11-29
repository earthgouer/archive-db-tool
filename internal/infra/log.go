// Package infra 提供锁、断点、重试、日志、守护进程等基础设施。
package infra

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// ParseLevel 把配置里的级别字符串转成 slog.Level。
func ParseLevel(s string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("日志级别 %q 非法（可选 debug|info|warn|error）", s)
	}
}

// New 创建把结构化 JSON 日志写入 w 的 logger。
func New(level string, w io.Writer) (*slog.Logger, error) {
	lv, err := ParseLevel(level)
	if err != nil {
		return nil, err
	}
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{Level: lv})), nil
}

// NewFile 创建同时写入 <logDir>/archive.log 与 stderr 的 logger。
// 返回的 close 函数必须在进程退出前调用。
func NewFile(level, logDir string) (*slog.Logger, func() error, error) {
	lv, err := ParseLevel(level)
	if err != nil {
		return nil, nil, err
	}
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		return nil, nil, fmt.Errorf("创建日志目录 %s 失败: %w", logDir, err)
	}
	rw, err := newDailyWriter(logDir)
	if err != nil {
		return nil, nil, err
	}
	opts := &slog.HandlerOptions{Level: lv}
	h := &fanout{handlers: []slog.Handler{
		slog.NewJSONHandler(rw, opts),
		slog.NewJSONHandler(os.Stderr, opts),
	}}
	return slog.New(h), rw.Close, nil
}

// dailyWriter 按天轮转日志文件：archive-YYYYMMDD.log。
type dailyWriter struct {
	mu   sync.Mutex
	dir  string
	date string
	f    *os.File
}

func newDailyWriter(dir string) (*dailyWriter, error) {
	w := &dailyWriter{dir: dir}
	if err := w.rotate(time.Now().Format("20060102")); err != nil {
		return nil, err
	}
	return w, nil
}

func (w *dailyWriter) rotate(day string) error {
	if w.f != nil {
		_ = w.f.Close()
	}
	path := filepath.Join(w.dir, "archive-"+day+".log")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("打开日志文件 %s 失败: %w", path, err)
	}
	w.f = f
	w.date = day
	return nil
}

func (w *dailyWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if day := time.Now().Format("20060102"); day != w.date {
		if err := w.rotate(day); err != nil {
			return 0, err
		}
	}
	return w.f.Write(p)
}

func (w *dailyWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.f == nil {
		return nil
	}
	err := w.f.Close()
	w.f = nil
	return err
}

// fanout 把同一条日志同时交给多个 handler。
type fanout struct {
	mu       sync.Mutex
	handlers []slog.Handler
}

func (f *fanout) Enabled(ctx context.Context, l slog.Level) bool {
	for _, h := range f.handlers {
		if h.Enabled(ctx, l) {
			return true
		}
	}
	return false
}

func (f *fanout) Handle(ctx context.Context, r slog.Record) error {
	var errs []error
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, h := range f.handlers {
		if !h.Enabled(ctx, r.Level) {
			continue
		}
		if err := h.Handle(ctx, r.Clone()); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (f *fanout) WithAttrs(attrs []slog.Attr) slog.Handler {
	hs := make([]slog.Handler, len(f.handlers))
	for i, h := range f.handlers {
		hs[i] = h.WithAttrs(attrs)
	}
	return &fanout{handlers: hs}
}

func (f *fanout) WithGroup(name string) slog.Handler {
	hs := make([]slog.Handler, len(f.handlers))
	for i, h := range f.handlers {
		hs[i] = h.WithGroup(name)
	}
	return &fanout{handlers: hs}
}
