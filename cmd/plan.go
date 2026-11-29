package cmd

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"

	"duckdb-archive/internal/clock"
	"duckdb-archive/internal/executor"
)

// RunPlan 只查信息不写文件。
func RunPlan(args []string, stdout io.Writer) (int, error) {
	fs := flag.NewFlagSet("plan", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	var g Globals
	RegisterGlobals(fs, &g)
	var m MonthFlags
	registerMonthFlags(fs, &m)
	var tables stringList
	fs.Var(&tables, "table", "只处理指定表（可重复）")
	minRows := fs.Int64("min-rows", 0, "单月源端行数低于该值时跳过归档（覆盖表配置）")
	if err := fs.Parse(args); err != nil {
		return ExitConfig, nil
	}
	if fs.NArg() > 0 {
		return ExitConfig, fmt.Errorf("plan 不接受多余参数 %q", fs.Arg(0))
	}
	if err := g.RejectForce("plan"); err != nil {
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

	ex := executor.New(cfg, logger, clock.Real{})
	defer func() {
		if cerr := ex.Close(); cerr != nil {
			logger.Warn("关闭数据源失败", "error", cerr)
		}
	}()
	res := ex.Run(context.Background(), executor.Task{
		Action:       "plan",
		Month:        m.Month,
		From:         m.From,
		To:           m.To,
		Tables:       tables,
		JSON:         g.JSON,
		BeforeMonths: m.BeforeMonths,
		MinRows:      *minRows,
	})
	if g.JSON {
		enc := json.NewEncoder(stdout)
		enc.SetEscapeHTML(false)
		enc.SetIndent("", "  ")
		if err := enc.Encode(res); err != nil {
			return ExitGeneric, err
		}
	} else {
		printPlan(stdout, res)
	}
	return res.ExitCode, nil
}

func printPlan(w io.Writer, res executor.Result) {
	fmt.Fprintf(w, "%-18s %-8s %12s %12s %8s  %-10s %s\n",
		"TABLE", "MONTH", "SOURCE_ROWS", "EST_BYTES", "INDEX", "ARCHIVED", "STATUS")
	for _, t := range res.Tables {
		index := "ok"
		if !t.IndexOK {
			index = "FULL_SCAN"
		}
		archived := "-"
		if t.ArchivedRows > 0 {
			archived = fmt.Sprintf("%d", t.ArchivedRows)
		}
		status := t.Status
		if t.Error != "" {
			status = "ERROR: " + t.Error
		}
		fmt.Fprintf(w, "%-18s %-8s %12d %12s %8s  %-10s %s\n",
			t.Table, t.Month, t.SourceRows, humanBytes(t.EstimatedBytes), index, archived, status)
	}
}

func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for x := n / unit; x >= unit; x /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}
