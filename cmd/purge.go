package cmd

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"duckdb-archive/internal/clock"
	"duckdb-archive/internal/config"
	"duckdb-archive/internal/executor"
	"duckdb-archive/internal/partition"
)

// RunPurge 执行不可回滚的源端清理。
func RunPurge(args []string, stdout io.Writer) (int, error) {
	fs := flag.NewFlagSet("purge", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	var g Globals
	RegisterGlobals(fs, &g)
	var m MonthFlags
	registerMonthFlags(fs, &m)
	yes := fs.Bool("yes", false, "跳过交互确认（非 TTY 环境必须显式给出）")
	reason := fs.String("reason", "", "使用 --force 时必须说明理由")
	planOnly := fs.Bool("plan", false, "只通过闸门并打印计划，不删除任何数据")
	allowLarge := fs.Bool("allow-large", false, "允许单次删除超过 purge.max_rows_per_run")
	var tables stringList
	fs.Var(&tables, "table", "只处理指定表（可重复）")
	if err := fs.Parse(args); err != nil {
		return ExitConfig, nil
	}
	if fs.NArg() > 0 {
		return ExitConfig, fmt.Errorf("purge 不接受多余参数 %q", fs.Arg(0))
	}
	cfg, err := g.LoadConfig()
	if err != nil {
		return ExitConfig, err
	}
	if m.MissingOnly {
		return ExitConfig, fmt.Errorf("purge 不支持 --missing-only，请显式指定 --month 或 --from/--to")
	}
	if m.BeforeMonths > 0 {
		return ExitConfig, fmt.Errorf("purge 不支持 --before-months，请显式指定 --month 或 --from/--to")
	}
	if m.Month == "" && (m.From == "" || m.To == "") {
		return ExitPrecondition, fmt.Errorf("purge 需要 --month 或 --from --to")
	}
	// --force 三重条件必须在任何数据库操作之前判断。
	if g.Force {
		if strings.TrimSpace(*reason) == "" {
			return ExitPrecondition, fmt.Errorf("--force 必须同时提供 --reason")
		}
		if !config.BoolOr(cfg.Purge.AllowForce, true) {
			return ExitPrecondition, fmt.Errorf("purge.allow_force=false，配置禁止使用 --force")
		}
	}
	if !*planOnly && !*yes {
		if !isTTY(os.Stdin) {
			return ExitPrecondition, fmt.Errorf("非 TTY 环境必须显式加 --yes（purge 不可回滚）")
		}
		if err := confirmPurge(cfg, m, tables, stdout); err != nil {
			return ExitPrecondition, err
		}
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
			logger.Warn("关闭连接失败", "error", cerr)
		}
	}()
	res := ex.Run(ctx, executor.Task{
		Action: "purge", Month: m.Month, From: m.From, To: m.To,
		Tables: tables, Plan: *planOnly, Force: g.Force, Yes: *yes,
		Reason: *reason, AllowLarge: *allowLarge, JSON: g.JSON,
	})
	printPurgeResult(stdout, res, g.JSON)
	notifyResult(cfg, "purge", res.ExitCode, resultSummary(res))
	return res.ExitCode, nil
}

func confirmPurge(cfg *config.Config, m MonthFlags, tables []string, out io.Writer) error {
	selected := make([]*config.TableConfig, 0, len(cfg.Tables))
	if len(tables) == 0 {
		for i := range cfg.Tables {
			selected = append(selected, &cfg.Tables[i])
		}
	} else {
		byName := map[string]*config.TableConfig{}
		for i := range cfg.Tables {
			byName[cfg.Tables[i].Name] = &cfg.Tables[i]
		}
		for _, n := range tables {
			t, ok := byName[n]
			if !ok {
				return fmt.Errorf("表 %q 不在配置中", n)
			}
			selected = append(selected, t)
		}
	}
	windows, err := partition.Solve(partition.MonthSpec{Month: m.Month, From: m.From, To: m.To},
		clock.Real{}.Now(), cfg.Location)
	if err != nil {
		return err
	}
	reader := bufio.NewReader(os.Stdin)
	for _, t := range selected {
		for _, w := range windows {
			want := fmt.Sprintf("purge %s %s", t.Name, w.Label())
			fmt.Fprintf(out, "即将删除 %s %s 的源端数据。输入 %q 确认: ", t.Name, w.Label(), want)
			line, err := reader.ReadString('\n')
			if err != nil && line == "" {
				return fmt.Errorf("读取确认输入失败: %w", err)
			}
			if strings.TrimSpace(line) != want {
				return fmt.Errorf("确认串不匹配，已中止（未删除任何数据）")
			}
		}
	}
	return nil
}

func isTTY(f *os.File) bool {
	st, err := f.Stat()
	if err != nil {
		return false
	}
	return st.Mode()&os.ModeCharDevice != 0
}

func printPurgeResult(w io.Writer, res executor.Result, asJSON bool) {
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
	fmt.Fprintf(w, "%-18s %-8s %12s %12s  %s\n", "TABLE", "MONTH", "BEFORE", "DELETED", "STATUS")
	for _, t := range res.Tables {
		fmt.Fprintf(w, "%-18s %-8s %12d %12d  %s\n", t.Table, t.Month, t.SourceRows, t.DeletedRows, t.Status)
		if t.Error != "" {
			fmt.Fprintf(w, "    错误: %s\n", t.Error)
		}
	}
}
