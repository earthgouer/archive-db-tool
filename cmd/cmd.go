// Package cmd 装配各子命令。业务逻辑一律放在 internal/ 下。
package cmd

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"time"

	"duckdb-archive/internal/clock"
	"duckdb-archive/internal/config"
	"duckdb-archive/internal/executor"
	"duckdb-archive/internal/exitcode"
	"duckdb-archive/internal/infra"
	"duckdb-archive/internal/notify"
)

// 退出码是契约，不得改动语义。
const (
	ExitOK            = exitcode.OK
	ExitGeneric       = exitcode.Generic
	ExitVerifyFailed  = exitcode.VerifyFailed
	ExitConfig        = exitcode.Config
	ExitSource        = exitcode.Source
	ExitLocked        = exitcode.Locked
	ExitDisk          = exitcode.Disk
	ExitPrecondition  = exitcode.Precondition
	ExitPartial       = exitcode.Partial
	ExitInterrupted   = exitcode.Interrupted
	ExitUnimplemented = exitcode.Unimplemented
)

// Globals 是所有子命令共享的全局 flag。
type Globals struct {
	ConfigPath string
	LogLevel   string
	JSON       bool
	DryRun     bool
	Force      bool
}

// RegisterGlobals 在子命令的 FlagSet 上注册全局 flag。
func RegisterGlobals(fs *flag.FlagSet, g *Globals) {
	fs.StringVar(&g.ConfigPath, "config", "", "配置文件路径（默认 ./config.yaml 或二进制所在目录）")
	fs.StringVar(&g.LogLevel, "log-level", "", "日志级别 debug|info|warn|error（覆盖配置）")
	fs.BoolVar(&g.JSON, "json", false, "以 JSON 输出汇总")
	fs.BoolVar(&g.DryRun, "dry-run", false, "只打印将要执行的动作")
	fs.BoolVar(&g.Force, "force", false, "强制跳过前置校验（仅 purge 可用）")
}

// RejectForce 用于除 purge 之外的命令：显式给 --force 视为配置错误。
func (g Globals) RejectForce(name string) error {
	if g.Force {
		return fmt.Errorf("%s 不接受 --force 参数", name)
	}
	return nil
}

// newLogger 按配置与 --log-level 创建日志器。
func newLogger(g Globals, cfg *config.Config) (*slog.Logger, func() error, error) {
	level := cfg.LogLevel
	if g.LogLevel != "" {
		level = g.LogLevel
	}
	return infra.NewFile(level, cfg.LogDir)
}

// notifyResult 在退出码命中 notify.on_codes 时发送 webhook；失败只提示，不改退出码。
func notifyResult(cfg *config.Config, command string, code int, summary string) {
	if !notify.ShouldSend(cfg, code) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	ev := notify.NewEvent(command, code, summary, clock.Real{}.Now())
	if err := notify.Send(ctx, cfg, ev); err != nil {
		fmt.Fprintf(os.Stderr, "告警发送失败: %v\n", err)
	}
}

// resultSummary 取第一条错误或简单计数，作为告警摘要。
func resultSummary(res executor.Result) string {
	for _, t := range res.Tables {
		if t.Error != "" {
			return fmt.Sprintf("%s/%s: %s", t.Table, t.Month, t.Error)
		}
	}
	return fmt.Sprintf("tables=%d", len(res.Tables))
}

// encodeJSON 以缩进 JSON 输出并返回退出码。
func encodeJSON(w io.Writer, v any) (int, error) {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return ExitGeneric, err
	}
	return ExitOK, nil
}

// LoadConfig 加载配置并应用 --log-level 覆盖。
func (g Globals) LoadConfig() (*config.Config, error) {
	cfg, err := config.Load(g.ConfigPath)
	if err != nil {
		return nil, err
	}
	if g.LogLevel != "" {
		cfg.LogLevel = g.LogLevel
	}
	return cfg, nil
}
