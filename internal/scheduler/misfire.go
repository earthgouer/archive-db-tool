package scheduler

import (
	"time"

	"github.com/robfig/cron/v3"
)

// NextMissed 返回从 last 起的下一次计划触发时刻，以及它是否已经到点未执行。
// last 会被收敛到 catch_up_window 内，窗口外的历史触发不再补跑。
func NextMissed(sched cron.Schedule, last, now time.Time, catchUp time.Duration) (time.Time, bool) {
	lower := now.Add(-catchUp)
	if last.Before(lower) {
		last = lower
	}
	next := sched.Next(last)
	if next.IsZero() {
		return time.Time{}, false
	}
	return next, !next.After(now)
}
