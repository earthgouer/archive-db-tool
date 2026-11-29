package cmd

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"duckdb-archive/internal/clock"
	"duckdb-archive/internal/executor"
)

// RunExport 执行归档导出。
func RunExport(args []string, stdout io.Writer) (int, error) {
	fs := flag.NewFlagSet("export", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	var g Globals
	RegisterGlobals(fs, &g)
	var m MonthFlags
	registerMonthFlags(fs, &m)
	var tables stringList
	fs.Var(&tables, "table", "只处理指定表（可重复）")
	resume := fs.Bool("resume", false, "从断点继续（需先有一次未完成的导出）")
	minRows := fs.Int64("min-rows", 0, "单月源端行数低于该值时跳过归档（覆盖表配置）")
	if err := fs.Parse(args); err != nil {
		return ExitConfig, nil
	}
	if fs.NArg() > 0 {
		return ExitConfig, fmt.Errorf("export 不接受多余参数 %q", fs.Arg(0))
	}
	if err := g.RejectForce("export"); err != nil {
		return ExitConfig, err
	}
	cfg, err := g.LoadConfig()
	if err != nil {
		return ExitConfig, err
	}
	logger, closeLog, err := newLogger(g, cfg)
	if err != nil {
		return ExitSource, err
	}
	defer func() {
		if cerr := closeLog(); cerr != nil {
			fmt.Fprintf(os.Stderr, "关闭日志失败: %v\n", cerr)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	ex := executor.New(cfg, logger, clock.Real{})
	defer func() {
		if cerr := ex.Close(); cerr != nil {
			logger.Warn("关闭数据源失败", "error", cerr)
		}
	}()
	res := ex.Run(ctx, executor.Task{
		Action:       "export",
		Month:        m.Month,
		From:         m.From,
		To:           m.To,
		Tables:       tables,
		DryRun:       g.DryRun,
		JSON:         g.JSON,
		Resume:       *resume,
		BeforeMonths: m.BeforeMonths,
		MinRows:      *minRows,
	})
	printResult(stdout, res, g.JSON)
	notifyResult(cfg, "export", res.ExitCode, resultSummary(res))
	return res.ExitCode, nil
}

func printResult(w io.Writer, res executor.Result, asJSON bool) {
	if asJSON {
		enc := json.NewEncoder(w)
		enc.SetEscapeHTML(false)
		enc.SetIndent("", "  ")
		if err := enc.Encode(res); err != nil {
			fmt.Fprintf(os.Stderr, "输出 JSON 失败: %v\n", err)
		}
		return
	}
	elapsed := res.FinishedAt.Sub(res.StartedAt).Round(time.Millisecond)
	fmt.Fprintf(w, "结果：%s（耗时 %s）\n", resultWord(res.ExitCode), elapsed)
	fmt.Fprintf(w, "%-18s %-8s %12s %12s %6s  %s\n", "TABLE", "MONTH", "SOURCE_ROWS", "ARCHIVED", "FILES", "STATUS")
	for _, t := range res.Tables {
		status := t.Status
		if t.Error != "" {
			status = "FAILED"
		}
		fmt.Fprintf(w, "%-18s %-8s %12d %12d %6d  %s\n",
			t.Table, t.Month, t.SourceRows, t.ArchivedRows, len(t.Files), status)
		if t.Error != "" {
			fmt.Fprintf(w, "    错误: %s\n", t.Error)
		}
	}
}

func resultWord(code int) string {
	switch code {
	case ExitOK:
		return "成功"
	case ExitVerifyFailed:
		return "校验失败"
	case ExitConfig:
		return "配置错误"
	case ExitSource:
		return "源端错误"
	case ExitLocked:
		return "锁冲突"
	case ExitDisk:
		return "磁盘不足"
	case ExitPrecondition:
		return "前置条件不满足"
	case ExitPartial:
		return "部分失败"
	case ExitInterrupted:
		return "被中断"
	case ExitUnimplemented:
		return "未实现"
	default:
		return fmt.Sprintf("失败（退出码 %d）", code)
	}
}
