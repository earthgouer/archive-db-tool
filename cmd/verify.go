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

// RunVerify 重跑校验并更新 manifest 状态。
func RunVerify(args []string, stdout io.Writer) (int, error) {
	fs := flag.NewFlagSet("verify", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	var g Globals
	RegisterGlobals(fs, &g)
	var m MonthFlags
	registerMonthFlags(fs, &m)
	all := fs.Bool("all", false, "校验 manifest 里全部已归档的 table+month")
	level := fs.String("level", "", "覆盖校验档位 count|count_range|checksum")
	var tables stringList
	fs.Var(&tables, "table", "只处理指定表（可重复）")
	if err := fs.Parse(args); err != nil {
		return ExitConfig, nil
	}
	if fs.NArg() > 0 {
		return ExitConfig, fmt.Errorf("verify 不接受多余参数 %q", fs.Arg(0))
	}
	if err := g.RejectForce("verify"); err != nil {
		return ExitConfig, err
	}
	if m.BeforeMonths > 0 {
		return ExitConfig, fmt.Errorf("verify 不支持 --before-months，请用 --month 或 --all")
	}
	if *all && (m.Month != "" || m.From != "" || m.To != "" || m.MissingOnly) {
		return ExitConfig, fmt.Errorf("--all 不能与 --month/--from/--to/--missing-only 同时使用")
	}
	if !*all && m.Month == "" && m.From == "" && m.To == "" && !m.MissingOnly {
		return ExitConfig, fmt.Errorf("verify 需要 --month / --from --to / --all 之一")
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
		Action:      "verify",
		Month:       m.Month,
		From:        m.From,
		To:          m.To,
		Tables:      tables,
		MissingOnly: m.MissingOnly,
		All:         *all,
		Level:       *level,
		JSON:        g.JSON,
	})
	printVerifyResult(stdout, res, g.JSON)
	notifyResult(cfg, "verify", res.ExitCode, resultSummary(res))
	return res.ExitCode, nil
}

func printVerifyResult(w io.Writer, res executor.Result, asJSON bool) {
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
	fmt.Fprintf(w, "%-18s %-8s %12s  %-14s %s\n", "TABLE", "MONTH", "ROWS", "STATUS", "DIFFS")
	for _, t := range res.Tables {
		status := t.Status
		if t.Error != "" {
			status = "FAILED"
		}
		fmt.Fprintf(w, "%-18s %-8s %12d  %-14s %d\n", t.Table, t.Month, t.ArchivedRows, status, len(t.Diffs))
		for _, d := range t.Diffs {
			col := d.Column
			if col == "" {
				col = "-"
			}
			fmt.Fprintf(w, "    [%s] %s expected=%s actual=%s\n", d.Kind, col, d.Expected, d.Actual)
		}
		if t.Error != "" {
			fmt.Fprintf(w, "    错误: %s\n", t.Error)
		}
	}
}
