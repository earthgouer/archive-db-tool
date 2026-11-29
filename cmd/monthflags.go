package cmd

import "flag"

// MonthFlags 是 plan/export/verify/purge 共用的月份意图 flag。
type MonthFlags struct {
	Month        string
	From         string
	To           string
	MissingOnly  bool
	BeforeMonths int
}

func registerMonthFlags(fs *flag.FlagSet, m *MonthFlags) {
	fs.StringVar(&m.Month, "month", "", "月份：YYYY-MM | prev | current")
	fs.StringVar(&m.From, "from", "", "起始月 YYYY-MM（必须与 --to 同时使用）")
	fs.StringVar(&m.To, "to", "", "结束月 YYYY-MM（含当月）")
	fs.BoolVar(&m.MissingOnly, "missing-only", false, "只补未校验/未清理的月份（需 partition.month_range）")
	fs.IntVar(&m.BeforeMonths, "before-months", 0, "归档早于 N 个月的全部完整月份（自动跳过已验证/已清理的月份）")
}

// stringList 是可重复的字符串 flag。
type stringList []string

func (s *stringList) String() string { return "" }

func (s *stringList) Set(v string) error {
	*s = append(*s, v)
	return nil
}
