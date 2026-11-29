package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/robfig/cron/v3"

	"duckdb-archive/internal/clock"
	"duckdb-archive/internal/config"
	"duckdb-archive/internal/executor"
	"duckdb-archive/internal/notify"
)

// Scheduler 是基于 robfig/cron 的内置调度器。
type Scheduler struct {
	cfg       *config.Config
	log       *slog.Logger
	clk       clock.Clock
	exec      *executor.Executor
	jobs      *JobStore
	state     *StateStore
	cron      *cron.Cron
	sem       chan struct{}
	schedules map[string]cron.Schedule
	timeout   time.Duration
	catchUp   time.Duration
	dryRun    bool
	wg        sync.WaitGroup
}

// New 创建调度器。
func New(cfg *config.Config, logger *slog.Logger, clk clock.Clock, exec *executor.Executor) *Scheduler {
	timeout, _ := config.ParseDuration(cfg.Scheduler.JobTimeout)
	catchUp, _ := config.ParseDuration(cfg.Scheduler.CatchUpWindow)
	concurrency := cfg.Scheduler.MaxConcurrentJobs
	if concurrency < 1 {
		concurrency = 1
	}
	return &Scheduler{
		cfg: cfg, log: logger, clk: clk, exec: exec,
		jobs:      NewJobStore(cfg.StateDir),
		state:     NewStateStore(cfg.StateDir),
		sem:       make(chan struct{}, concurrency),
		schedules: map[string]cron.Schedule{},
		timeout:   timeout, catchUp: catchUp,
	}
}

// Run 启动调度器并阻塞到 ctx 结束。
func (s *Scheduler) Run(ctx context.Context) error {
	if !s.cfg.Scheduler.Enabled {
		return errors.New("scheduler.enabled=false，无法启动 serve")
	}
	loc, err := time.LoadLocation(s.cfg.Scheduler.Timezone)
	if err != nil {
		return fmt.Errorf("scheduler.timezone 无法加载: %w", err)
	}
	s.cron = cron.New(cron.WithLocation(loc))
	now := s.clk.Now().In(loc)
	for _, jc := range s.cfg.Scheduler.Jobs {
		sched, err := cron.ParseStandard(jc.Schedule)
		if err != nil {
			return fmt.Errorf("任务 %s 的 cron 表达式 %q 非法: %w", jc.Name, jc.Schedule, err)
		}
		s.schedules[jc.Name] = sched
		s.handleMisfire(ctx, jc, sched, now)
		job := jc
		if _, err := s.cron.AddFunc(job.Schedule, func() {
			s.runJob(job, s.clk.Now(), false)
		}); err != nil {
			return fmt.Errorf("注册任务 %s 失败: %w", job.Name, err)
		}
	}
	s.cron.Start()
	s.log.Info("调度器已启动", "jobs", len(s.cfg.Scheduler.Jobs), "timezone", s.cfg.Scheduler.Timezone)

	<-ctx.Done()
	stopCtx := s.cron.Stop()
	select {
	case <-stopCtx.Done():
	case <-time.After(30 * time.Second):
		s.log.Warn("等待任务退出超时，仍有任务在运行")
	}
	s.wg.Wait()
	return nil
}

// SetDryRun 让所有任务以 dry-run 方式执行。
func (s *Scheduler) SetDryRun(v bool) { s.dryRun = v }

// RunOnce 立即执行一轮全部任务（serve --once）。
func (s *Scheduler) RunOnce(ctx context.Context) {
	for _, jc := range s.cfg.Scheduler.Jobs {
		if _, ok := s.schedules[jc.Name]; !ok {
			if sched, err := cron.ParseStandard(jc.Schedule); err == nil {
				s.schedules[jc.Name] = sched
			}
		}
		if err := ctx.Err(); err != nil {
			return
		}
		s.runJob(jc, s.clk.Now(), false)
	}
}

func (s *Scheduler) handleMisfire(ctx context.Context, jc config.JobConfig, sched cron.Schedule, now time.Time) {
	st, err := s.state.Load()
	if err != nil {
		s.log.Warn("读取调度状态失败", "error", err)
		return
	}
	last := st.Jobs[jc.Name].LastFire
	if last.IsZero() {
		last = now.Add(-s.catchUp)
	}
	fire, missed := NextMissed(sched, last, now, s.catchUp)
	if !missed {
		return
	}
	_ = ctx
	if s.cfg.Scheduler.MisfirePolicy == "skip" {
		s.log.Warn("跳过错过的任务（misfire_policy=skip）", "job", jc.Name, "fire_time", fire)
		if err := s.jobs.Append(&JobRecord{JobName: jc.Name, FireTime: fire, Status: JobMisfired, StartedAt: now, Error: "misfire_policy=skip"}); err != nil {
			s.log.Warn("写入任务日志失败", "error", err)
		}
		return
	}
	s.log.Warn("补跑错过的任务（misfire_policy=run_once）", "job", jc.Name, "fire_time", fire)
	if err := s.jobs.Append(&JobRecord{JobName: jc.Name, FireTime: fire, Status: JobMisfired, StartedAt: now}); err != nil {
		s.log.Warn("写入任务日志失败", "error", err)
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.runJob(jc, fire, true)
	}()
}

// withinRunWindow 判断当前是否在 run_window 允许的时间段内。
func (s *Scheduler) withinRunWindow() bool {
	if len(s.cfg.RunWindowRanges) == 0 {
		return true
	}
	now := s.clk.Now().In(s.cfg.Location)
	for _, r := range s.cfg.RunWindowRanges {
		if r.Contains(now) {
			return true
		}
	}
	return false
}

func (s *Scheduler) runJob(jc config.JobConfig, fire time.Time, misfire bool) {
	if !s.withinRunWindow() {
		rec := &JobRecord{JobName: jc.Name, FireTime: fire, Status: JobSkipped, StartedAt: s.clk.Now(), Error: "不在 run_window 允许的时间段内"}
		if err := s.jobs.Append(rec); err != nil {
			s.log.Warn("写入任务日志失败", "error", err)
		}
		s.log.Warn("跳过任务：不在运行窗口内", "job", jc.Name, "fire_time", fire)
		return
	}
	select {
	case s.sem <- struct{}{}:
	default:
		if s.cfg.Scheduler.OnOverlap == "skip" {
			rec := &JobRecord{JobName: jc.Name, FireTime: fire, Status: JobSkipped, StartedAt: s.clk.Now(), Error: "on_overlap=skip：上一次未结束"}
			if err := s.jobs.Append(rec); err != nil {
				s.log.Warn("写入任务日志失败", "error", err)
			}
			s.log.Warn("跳过本次触发（上一次仍在运行）", "job", jc.Name, "fire_time", fire)
			return
		}
		s.sem <- struct{}{}
	}
	defer func() { <-s.sem }()

	started := s.clk.Now()
	rec := &JobRecord{
		JobName: jc.Name, FireTime: fire, Status: JobRunning, StartedAt: started,
		RunID: fmt.Sprintf("%s_%s", jc.Name, started.Format("20060102T150405")),
	}
	if err := s.jobs.Append(rec); err != nil {
		s.log.Warn("写入任务日志失败", "error", err)
	}

	defer func() {
		if r := recover(); r != nil {
			rec.Status = JobCrashed
			rec.Error = fmt.Sprintf("panic: %v", r)
			if err := s.jobs.Append(rec); err != nil {
				s.log.Warn("写入任务日志失败", "error", err)
			}
			s.log.Error("任务崩溃", "job", jc.Name, "panic", r)
		}
	}()

	task, err := taskFromJob(jc, fire)
	status := JobOK
	exitCode := 0
	if err != nil {
		status = JobFailed
		exitCode = 1
		rec.Error = err.Error()
	} else {
		task.DryRun = task.DryRun || s.dryRun
		jobCtx, cancel := context.WithTimeout(context.Background(), s.timeout)
		res := s.exec.Run(jobCtx, task)
		cancel()
		exitCode = res.ExitCode
		if exitCode != 0 {
			status = JobFailed
			rec.Error = fmt.Sprintf("exit_code=%d", exitCode)
		}
	}
	rec.Status = status
	rec.ExitCode = exitCode
	if err := s.jobs.Append(rec); err != nil {
		s.log.Warn("写入任务日志失败", "error", err)
	}
	if err := s.state.Update(jc.Name, func(js *JobState) {
		js.LastFire = fire
		js.LastStatus = status
		if sched, ok := s.schedules[jc.Name]; ok {
			js.NextFire = sched.Next(s.clk.Now())
		}
	}); err != nil {
		s.log.Warn("更新调度状态失败", "error", err)
	}
	if status != JobOK {
		nctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		summary := rec.Error
		if summary == "" {
			summary = "exit_code=" + strconv.Itoa(exitCode)
		}
		if err := notify.Send(nctx, s.cfg, notify.NewEvent("serve:"+jc.Name, exitCode, summary, s.clk.Now())); err != nil {
			s.log.Warn("发送任务告警失败", "job", jc.Name, "error", err)
		}
		cancel()
	}
	fields := []any{"job", jc.Name, "fire_time", fire, "status", status, "exit_code", exitCode, "elapsed", s.clk.Now().Sub(started), "misfire", misfire}
	if status == JobOK {
		s.log.Info("任务完成", fields...)
	} else {
		s.log.Warn("任务失败", fields...)
	}
}

// taskFromJob 把配置里的 args 映射成 executor.Task。
func taskFromJob(jc config.JobConfig, fire time.Time) (executor.Task, error) {
	task := executor.Task{Action: jc.Action, FireTime: fire}
	for k, v := range jc.Args {
		switch k {
		case "month":
			task.Month = asString(v)
		case "from":
			task.From = asString(v)
		case "to":
			task.To = asString(v)
		case "level":
			task.Level = asString(v)
		case "reason":
			task.Reason = asString(v)
		case "table":
			task.Tables = asStrings(v)
		case "tables":
			task.Tables = asStrings(v)
		case "missing_only":
			task.MissingOnly = asBool(v)
		case "before_months":
			task.BeforeMonths = int(asInt64(v))
		case "min_rows":
			task.MinRows = asInt64(v)
		case "dry_run":
			task.DryRun = asBool(v)
		case "force":
			task.Force = asBool(v)
		case "yes":
			task.Yes = asBool(v)
		default:
			return task, fmt.Errorf("任务 %s 的 args.%s 不被支持", jc.Name, k)
		}
	}
	if task.Action == "export" || task.Action == "verify" {
		if task.Month == "" && task.From == "" && !task.MissingOnly && !task.All && task.BeforeMonths == 0 {
			return task, fmt.Errorf("任务 %s 的 %s 需要 month/from+to/missing_only/before_months 之一", jc.Name, task.Action)
		}
	}
	return task, nil
}

func asString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case fmt.Stringer:
		return x.String()
	default:
		return fmt.Sprint(v)
	}
}

func asStrings(v any) []string {
	switch x := v.(type) {
	case []string:
		return x
	case []any:
		out := make([]string, 0, len(x))
		for _, item := range x {
			out = append(out, asString(item))
		}
		return out
	case string:
		if strings.TrimSpace(x) == "" {
			return nil
		}
		parts := strings.Split(x, ",")
		for i := range parts {
			parts[i] = strings.TrimSpace(parts[i])
		}
		return parts
	default:
		return nil
	}
}

func asInt64(v any) int64 {
	switch x := v.(type) {
	case int:
		return int64(x)
	case int32:
		return int64(x)
	case int64:
		return x
	case float64:
		return int64(x)
	case string:
		n, err := strconv.ParseInt(x, 10, 64)
		if err == nil {
			return n
		}
	}
	return 0
}

func asBool(v any) bool {
	switch x := v.(type) {
	case bool:
		return x
	case string:
		b, err := strconv.ParseBool(x)
		return err == nil && b
	case int:
		return x != 0
	case int64:
		return x != 0
	default:
		return false
	}
}
