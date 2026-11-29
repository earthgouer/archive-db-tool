package cmd

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"syscall"
	"time"

	"duckdb-archive/internal/clock"
	"duckdb-archive/internal/executor"
	"duckdb-archive/internal/infra"
	"duckdb-archive/internal/scheduler"
)

// RunServe 启动常驻调度器。
func RunServe(args []string, stdout io.Writer) (int, error) {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	var g Globals
	RegisterGlobals(fs, &g)
	daemon := fs.Bool("daemon", false, "后台运行")
	once := fs.Bool("once", false, "立即执行一轮任务后退出")
	if err := fs.Parse(args); err != nil {
		return ExitConfig, nil
	}
	if fs.NArg() > 0 {
		return ExitConfig, fmt.Errorf("serve 不接受多余参数 %q", fs.Arg(0))
	}
	if err := g.RejectForce("serve"); err != nil {
		return ExitConfig, err
	}
	cfg, err := g.LoadConfig()
	if err != nil {
		return ExitConfig, err
	}
	if !cfg.Scheduler.Enabled {
		return ExitConfig, fmt.Errorf("scheduler.enabled=false，请先在配置中启用并配置 jobs")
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

	if *daemon {
		childArgs := []string{"serve"}
		if g.ConfigPath != "" {
			childArgs = append(childArgs, "--config", g.ConfigPath)
		}
		if g.LogLevel != "" {
			childArgs = append(childArgs, "--log-level", g.LogLevel)
		}
		if g.DryRun {
			childArgs = append(childArgs, "--dry-run")
		}
		pid, err := infra.Daemonize(childArgs, filepath.Join(cfg.LogDir, "serve.log"))
		if err != nil {
			return ExitGeneric, err
		}
		fmt.Fprintf(stdout, "serve 已在后台启动 pid=%d\n", pid)
		return ExitOK, nil
	}

	ex := executor.New(cfg, logger, clock.Real{})
	defer func() {
		if cerr := ex.Close(); cerr != nil {
			logger.Warn("关闭数据源失败", "error", cerr)
		}
	}()
	sched := scheduler.New(cfg, logger, clock.Real{}, ex)
	sched.SetDryRun(g.DryRun)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *once {
		sched.RunOnce(ctx)
		return ExitOK, nil
	}

	pidPath := filepath.Join(cfg.StateDir, "archive.pid")
	if err := infra.WritePid(pidPath, os.Getpid()); err != nil {
		return ExitGeneric, fmt.Errorf("写入 pid 文件失败: %w", err)
	}
	defer os.Remove(pidPath)

	if err := sched.Run(ctx); err != nil {
		return ExitGeneric, err
	}
	return ExitOK, nil
}

// RunStatus 输出调度器与最近任务状态。
func RunStatus(args []string, stdout io.Writer) (int, error) {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	var g Globals
	RegisterGlobals(fs, &g)
	if err := fs.Parse(args); err != nil {
		return ExitConfig, nil
	}
	if fs.NArg() > 0 {
		return ExitConfig, fmt.Errorf("status 不接受多余参数 %q", fs.Arg(0))
	}
	cfg, err := g.LoadConfig()
	if err != nil {
		return ExitConfig, err
	}
	pidPath := filepath.Join(cfg.StateDir, "archive.pid")
	pid, pidErr := infra.ReadPid(pidPath)
	running := pidErr == nil && infra.ProcessAlive(pid)
	if !running {
		pid = 0
	}
	state, err := scheduler.NewStateStore(cfg.StateDir).Load()
	if err != nil {
		return ExitGeneric, err
	}
	jobs, err := scheduler.NewJobStore(cfg.StateDir).Tail(10)
	if err != nil {
		return ExitGeneric, err
	}
	if g.JSON {
		payload := struct {
			Running  bool                      `json:"running"`
			PID      int                       `json:"pid,omitempty"`
			State    *scheduler.SchedulerState `json:"state"`
			LastJobs []*scheduler.JobRecord    `json:"last_jobs"`
		}{Running: running, PID: pid, State: state, LastJobs: jobs}
		return encodeJSON(stdout, payload)
	}
	if running {
		fmt.Fprintf(stdout, "调度器：运行中（pid=%d）\n", pid)
	} else {
		fmt.Fprintln(stdout, "调度器：未运行")
	}
	if len(state.Jobs) > 0 {
		names := make([]string, 0, len(state.Jobs))
		for name := range state.Jobs {
			names = append(names, name)
		}
		sort.Strings(names)
		fmt.Fprintf(stdout, "%-20s %-22s %-22s %s\n", "JOB", "LAST_FIRE", "NEXT_FIRE", "STATUS")
		for _, name := range names {
			js := state.Jobs[name]
			fmt.Fprintf(stdout, "%-20s %-22s %-22s %s\n", name,
				js.LastFire.Format("2006-01-02 15:04:05"),
				js.NextFire.Format("2006-01-02 15:04:05"), js.LastStatus)
		}
	}
	if len(jobs) > 0 {
		fmt.Fprintln(stdout, "最近任务：")
		for _, j := range jobs {
			fmt.Fprintf(stdout, "  %s %-16s %-8s exit=%d\n",
				j.StartedAt.Format("2006-01-02 15:04:05"), j.JobName, j.Status, j.ExitCode)
		}
	}
	return ExitOK, nil
}

// RunStop 向常驻进程发送 SIGTERM 并等待退出。
func RunStop(args []string, stdout io.Writer) (int, error) {
	fs := flag.NewFlagSet("stop", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	var g Globals
	RegisterGlobals(fs, &g)
	if err := fs.Parse(args); err != nil {
		return ExitConfig, nil
	}
	if fs.NArg() > 0 {
		return ExitConfig, fmt.Errorf("stop 不接受多余参数 %q", fs.Arg(0))
	}
	cfg, err := g.LoadConfig()
	if err != nil {
		return ExitConfig, err
	}
	pidPath := filepath.Join(cfg.StateDir, "archive.pid")
	pid, err := infra.ReadPid(pidPath)
	if err != nil {
		if os.IsNotExist(err) {
			fmt.Fprintln(stdout, "调度器未在运行")
			return ExitOK, nil
		}
		return ExitGeneric, err
	}
	if !infra.ProcessAlive(pid) {
		os.Remove(pidPath)
		fmt.Fprintln(stdout, "调度器未在运行（已清理陈旧 pid 文件）")
		return ExitOK, nil
	}
	if err := syscall.Kill(pid, syscall.SIGTERM); err != nil {
		return ExitGeneric, fmt.Errorf("发送 SIGTERM 失败: %w", err)
	}
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if !infra.ProcessAlive(pid) {
			os.Remove(pidPath)
			fmt.Fprintf(stdout, "已停止 pid=%d\n", pid)
			return ExitOK, nil
		}
		time.Sleep(200 * time.Millisecond)
	}
	return ExitGeneric, fmt.Errorf("pid=%d 在 30 秒内未退出", pid)
}
