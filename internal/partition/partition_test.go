package partition

import (
	"testing"
	"time"
)

func mustLoc(t *testing.T) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatalf("加载时区失败: %v", err)
	}
	return loc
}

func TestPrevRelativeToNow(t *testing.T) {
	loc := mustLoc(t)
	now := time.Date(2025, 3, 15, 10, 0, 0, 0, loc)
	ws, err := Solve(MonthSpec{Month: "prev"}, now, loc)
	if err != nil {
		t.Fatal(err)
	}
	if len(ws) != 1 || ws[0].Label() != "2025-02" {
		t.Fatalf("得到 %v, want 2025-02", labels(ws))
	}
}

func TestPrevPrefersFireTime(t *testing.T) {
	loc := mustLoc(t)
	now := time.Date(2025, 1, 5, 1, 0, 0, 0, loc)
	fire := time.Date(2024, 12, 31, 23, 59, 59, 0, loc)
	ws, err := Solve(MonthSpec{Month: "prev", FireTime: fire}, now, loc)
	if err != nil {
		t.Fatal(err)
	}
	if len(ws) != 1 || ws[0].Label() != "2024-11" {
		t.Fatalf("得到 %v, want 2024-11（必须相对 fire_time）", labels(ws))
	}
}

func TestPrevAcrossYear(t *testing.T) {
	loc := mustLoc(t)
	now := time.Date(2025, 1, 1, 0, 0, 0, 0, loc)
	ws, err := Solve(MonthSpec{Month: "prev"}, now, loc)
	if err != nil {
		t.Fatal(err)
	}
	if len(ws) != 1 || ws[0].Label() != "2024-12" {
		t.Fatalf("得到 %v, want 2024-12", labels(ws))
	}
}

func TestFromToExpandsAscending(t *testing.T) {
	loc := mustLoc(t)
	ws, err := Solve(MonthSpec{From: "2025-01", To: "2025-03"}, time.Time{}, loc)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"2025-01", "2025-02", "2025-03"}
	if len(ws) != len(want) {
		t.Fatalf("得到 %v, want %v", labels(ws), want)
	}
	for i := range want {
		if ws[i].Label() != want[i] {
			t.Fatalf("第 %d 个窗口 = %s, want %s", i, ws[i].Label(), want[i])
		}
	}
	if !ws[0].Start.Before(ws[1].Start) || !ws[1].Start.Before(ws[2].Start) {
		t.Fatal("窗口未按升序排列")
	}
}

func TestTimezoneBoundary(t *testing.T) {
	loc := mustLoc(t)
	now := time.Date(2025, 2, 1, 0, 30, 0, 0, time.UTC)
	ws, err := Solve(MonthSpec{Month: "prev"}, now, loc)
	if err != nil {
		t.Fatal(err)
	}
	if len(ws) != 1 || ws[0].Label() != "2025-01" {
		t.Fatalf("得到 %v, want 2025-01（本地时间仍是 2 月）", labels(ws))
	}
}

func TestMicrosMatchSQL(t *testing.T) {
	loc := mustLoc(t)
	w, err := FromLabel("2025-01", loc)
	if err != nil {
		t.Fatal(err)
	}
	if got := time.UnixMicro(w.StartMicros()).In(loc); !got.Equal(w.Start) {
		t.Fatalf("StartMicros 转回 = %v, want %v", got, w.Start)
	}
	if w.StartSQL() != "2025-01-01 00:00:00" {
		t.Fatalf("StartSQL = %q", w.StartSQL())
	}
	if w.EndSQL() != "2025-02-01 00:00:00" {
		t.Fatalf("EndSQL = %q", w.EndSQL())
	}
	if w.DirName() != "year=2025/month=01" {
		t.Fatalf("DirName = %q", w.DirName())
	}
}

func TestMutualExclusion(t *testing.T) {
	loc := mustLoc(t)
	now := time.Date(2025, 3, 15, 0, 0, 0, 0, loc)
	cases := []MonthSpec{
		{Month: "prev", From: "2025-01", To: "2025-02"},
		{Month: "prev", MissingOnly: true},
		{From: "2025-01", To: "2025-02", MissingOnly: true},
		{},
	}
	for _, spec := range cases {
		if _, err := Solve(spec, now, loc); err == nil {
			t.Fatalf("spec %+v 应被拒绝", spec)
		}
	}
}

func TestFromToValidation(t *testing.T) {
	loc := mustLoc(t)
	if _, err := Solve(MonthSpec{From: "2025-01"}, time.Time{}, loc); err == nil {
		t.Fatal("只给 --from 应被拒绝")
	}
	if _, err := Solve(MonthSpec{From: "2025-04", To: "2025-03"}, time.Time{}, loc); err == nil {
		t.Fatal("起始月晚于结束月应被拒绝")
	}
	if _, err := Solve(MonthSpec{Month: "2025-13"}, time.Time{}, loc); err == nil {
		t.Fatal("非法月份应被拒绝")
	}
}

func labels(ws []Window) []string {
	out := make([]string, len(ws))
	for i, w := range ws {
		out[i] = w.Label()
	}
	return out
}

func TestMonthsBefore(t *testing.T) {
	loc := mustLoc(t)
	now := time.Date(2026, 11, 29, 10, 0, 0, 0, loc)
	w, err := MonthsBefore(now, loc, 3)
	if err != nil {
		t.Fatal(err)
	}
	if w.Label() != "2026-08" {
		t.Fatalf("3 个月前 = %s, want 2026-08", w.Label())
	}
	w, err = MonthsBefore(time.Date(2026, 1, 15, 0, 0, 0, 0, loc), loc, 3)
	if err != nil {
		t.Fatal(err)
	}
	if w.Label() != "2025-10" {
		t.Fatalf("跨年 = %s, want 2025-10", w.Label())
	}
	w, _ = MonthsBefore(now, loc, 0)
	if w.Label() != "2026-11" {
		t.Fatalf("n=0 = %s", w.Label())
	}
	if _, err := MonthsBefore(now, loc, -1); err == nil {
		t.Fatal("负偏移应报错")
	}
}
