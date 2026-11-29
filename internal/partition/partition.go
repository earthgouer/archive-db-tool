// Package partition 是时间窗口计算的唯一真源，归档与 purge 都必须调用它。
package partition

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Window 是半开区间 [Start, End)，Start 固定为某月 1 日 00:00:00。
type Window struct {
	Year  int
	Month time.Month
	Start time.Time
	End   time.Time
}

// Label 返回 "2025-01"。
func (w Window) Label() string {
	return fmt.Sprintf("%04d-%02d", w.Year, int(w.Month))
}

// DirName 返回 "year=2025/month=01"。
func (w Window) DirName() string {
	return fmt.Sprintf("year=%04d/month=%02d", w.Year, int(w.Month))
}

// StartSQL 返回墙钟字符串，直接进 SQL，保持索引可用。
func (w Window) StartSQL() string {
	return w.Start.Format("2006-01-02 15:04:05")
}

// EndSQL 返回窗口右边界墙钟字符串（不含）。
func (w Window) EndSQL() string {
	return w.End.Format("2006-01-02 15:04:05")
}

// StartMicros 返回 UTC epoch 微秒，用于校验 parquet 时间边界。
func (w Window) StartMicros() int64 { return w.Start.UnixMicro() }

// EndMicros 返回窗口右边界 UTC epoch 微秒。
func (w Window) EndMicros() int64 { return w.End.UnixMicro() }

// MonthSpec 是命令行的月份意图。
type MonthSpec struct {
	Month       string // "2025-01" | "prev" | "current"
	From        string
	To          string
	FireTime    time.Time // 调度触发时刻；零值表示手动运行，基准取 now
	MissingOnly bool
}

// Solve 解析月份意图，产出有序窗口列表。
// 时间基准：FireTime 非零时优先，否则用 now；两者都按 loc 解释。
func Solve(spec MonthSpec, now time.Time, loc *time.Location) ([]Window, error) {
	if loc == nil {
		return nil, errors.New("分区时区不能为空")
	}
	intents := 0
	if spec.Month != "" {
		intents++
	}
	if spec.From != "" || spec.To != "" {
		intents++
	}
	if spec.MissingOnly {
		intents++
	}
	if intents == 0 {
		return nil, errors.New("必须指定 --month / --from --to / --missing-only 之一")
	}
	if intents > 1 {
		return nil, errors.New("--month / --from --to / --missing-only 三者互斥，只能给一个")
	}
	if spec.MissingOnly {
		return nil, errors.New("--missing-only 需要调用方按 partition.month_range 展开后逐月求解")
	}

	base := now
	if !spec.FireTime.IsZero() {
		base = spec.FireTime
	}

	switch spec.Month {
	case "prev":
		y, m := base.In(loc).Year(), base.In(loc).Month()
		m--
		if m == 0 {
			y, m = y-1, time.December
		}
		return []Window{newWindow(y, m, loc)}, nil
	case "current":
		b := base.In(loc)
		return []Window{newWindow(b.Year(), b.Month(), loc)}, nil
	case "":
		// 走区间分支
	default:
		w, err := FromLabel(spec.Month, loc)
		if err != nil {
			return nil, err
		}
		return []Window{w}, nil
	}

	if spec.From == "" || spec.To == "" {
		return nil, errors.New("--from 与 --to 必须同时指定")
	}
	from, err := FromLabel(spec.From, loc)
	if err != nil {
		return nil, fmt.Errorf("--from: %w", err)
	}
	to, err := FromLabel(spec.To, loc)
	if err != nil {
		return nil, fmt.Errorf("--to: %w", err)
	}
	if to.Start.Before(from.Start) {
		return nil, fmt.Errorf("--from %s 晚于 --to %s", spec.From, spec.To)
	}
	var out []Window
	for y, m := from.Year, from.Month; !(y > to.Year || (y == to.Year && m > to.Month)); {
		out = append(out, newWindow(y, m, loc))
		m++
		if m > 12 {
			y, m = y+1, time.January
		}
	}
	return out, nil
}

// MonthsBefore 返回 base 往前 n 个月所在月份的窗口（即"n 个月前的那个月"）。
func MonthsBefore(base time.Time, loc *time.Location, n int) (Window, error) {
	if loc == nil {
		return Window{}, errors.New("分区时区不能为空")
	}
	if n < 0 {
		return Window{}, fmt.Errorf("月份偏移不能为负: %d", n)
	}
	b := base.In(loc)
	y, m := b.Year(), int(b.Month())
	m -= n
	for m <= 0 {
		m += 12
		y--
	}
	return newWindow(y, time.Month(m), loc), nil
}

// MonthOf 返回 t 所在月份的窗口。
func MonthOf(t time.Time, loc *time.Location) Window {
	b := t.In(loc)
	return newWindow(b.Year(), b.Month(), loc)
}

// FromLabel 由 "2025-01" 构造窗口。
func FromLabel(label string, loc *time.Location) (Window, error) {
	if loc == nil {
		return Window{}, errors.New("分区时区不能为空")
	}
	parts := strings.Split(strings.TrimSpace(label), "-")
	if len(parts) != 2 || len(parts[0]) != 4 || len(parts[1]) != 2 {
		return Window{}, fmt.Errorf("月份 %q 格式应为 YYYY-MM", label)
	}
	y, err := strconv.Atoi(parts[0])
	if err != nil || y < 1970 || y > 9999 {
		return Window{}, fmt.Errorf("月份 %q 的年份非法", label)
	}
	m, err := strconv.Atoi(parts[1])
	if err != nil || m < 1 || m > 12 {
		return Window{}, fmt.Errorf("月份 %q 的月份非法", label)
	}
	return newWindow(y, time.Month(m), loc), nil
}

func newWindow(y int, m time.Month, loc *time.Location) Window {
	start := time.Date(y, m, 1, 0, 0, 0, 0, loc)
	return Window{Year: y, Month: m, Start: start, End: start.AddDate(0, 1, 0)}
}
