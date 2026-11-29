package scheduler

import (
	"testing"
	"time"

	"github.com/robfig/cron/v3"

	"duckdb-archive/internal/clock"
	"duckdb-archive/internal/config"
	"duckdb-archive/internal/partition"
)

func configJob(name, schedule string, args map[string]any) config.JobConfig {
	return config.JobConfig{Name: name, Schedule: schedule, Action: "export", Args: args}
}

func TestNextMissedUsesScheduledFireTime(t *testing.T) {
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	sched, err := cron.ParseStandard("30 1 1 * *")
	if err != nil {
		t.Fatal(err)
	}
	last := time.Date(2024, 12, 1, 0, 0, 0, 0, loc)
	now := time.Date(2025, 1, 1, 1, 30, 0, 0, loc)
	fire, missed := NextMissed(sched, last, now, 7*24*time.Hour)
	if !missed {
		t.Fatal("应判定为错过")
	}
	if !fire.Equal(now) {
		t.Fatalf("补跑 FireTime = %v, want %v", fire, now)
	}
	// 核心断言：prev 必须相对 fire_time 解析。
	ws, err := partition.Solve(partition.MonthSpec{Month: "prev", FireTime: fire}, now, loc)
	if err != nil {
		t.Fatal(err)
	}
	if len(ws) != 1 || ws[0].Label() != "2024-12" {
		t.Fatalf("prev 解析 = %v, want 2024-12", ws)
	}
}

func TestNextMissedClampsToCatchUpWindow(t *testing.T) {
	loc := time.UTC
	sched, err := cron.ParseStandard("0 2 * * *")
	if err != nil {
		t.Fatal(err)
	}
	last := time.Date(2024, 12, 1, 0, 0, 0, 0, loc)
	now := time.Date(2025, 1, 10, 12, 0, 0, 0, loc)
	fire, missed := NextMissed(sched, last, now, 48*time.Hour)
	if !missed {
		t.Fatal("窗口内最近一次错过的任务应补跑")
	}
	want := time.Date(2025, 1, 9, 2, 0, 0, 0, loc)
	if !fire.Equal(want) {
		t.Fatalf("fire = %v, want %v（应收敛到 catch_up_window 内）", fire, want)
	}
}

func TestNextMissedNotYetDue(t *testing.T) {
	loc := time.UTC
	sched, err := cron.ParseStandard("0 2 * * *")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2025, 1, 1, 12, 0, 0, 0, loc)
	last := time.Date(2025, 1, 1, 3, 0, 0, 0, loc)
	next, missed := NextMissed(sched, last, now, 48*time.Hour)
	if missed {
		t.Fatal("下一次触发在明天，不应错过")
	}
	if !next.Equal(time.Date(2025, 1, 2, 2, 0, 0, 0, loc)) {
		t.Fatalf("next = %v", next)
	}
}

func TestTaskFromJob(t *testing.T) {
	fire := time.Date(2025, 1, 1, 1, 30, 0, 0, time.UTC)
	task, err := taskFromJob(configJob("nightly", "10 1 * * *", map[string]any{
		"month": "prev", "table": []any{"orders", "app_logs"}, "level": "count_range", "missing_only": true,
	}), fire)
	if err != nil {
		t.Fatal(err)
	}
	if task.Action != "export" || task.Month != "prev" || task.Level != "count_range" || !task.MissingOnly {
		t.Fatalf("task = %+v", task)
	}
	if len(task.Tables) != 2 || task.Tables[1] != "app_logs" {
		t.Fatalf("tables = %v", task.Tables)
	}
	if !task.FireTime.Equal(fire) {
		t.Fatalf("FireTime = %v", task.FireTime)
	}
}

func TestTaskFromJobRejectsUnknownArg(t *testing.T) {
	if _, err := taskFromJob(configJob("bad", "10 1 * * *", map[string]any{"unknown": 1}), time.Now()); err == nil {
		t.Fatal("未知 args 应报错")
	}
}

func TestWithinRunWindow(t *testing.T) {
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	ranges, err := config.ParseTimeRanges("01:00-06:00")
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{Location: loc, RunWindowRanges: ranges}
	s := &Scheduler{cfg: cfg, clk: clock.NewFake(time.Date(2026, 11, 29, 2, 0, 0, 0, loc))}
	if !s.withinRunWindow() {
		t.Fatal("02:00 应在窗口内")
	}
	s.clk = clock.NewFake(time.Date(2026, 11, 29, 12, 0, 0, 0, loc))
	if s.withinRunWindow() {
		t.Fatal("12:00 应在窗口外")
	}
	cfg.RunWindowRanges = nil
	if !s.withinRunWindow() {
		t.Fatal("未配置窗口应始终允许")
	}
}
