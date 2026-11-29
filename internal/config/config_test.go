package config

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// quote 把字符串转成 YAML 双引号字面量。
func quote(s string) string { return strconv.Quote(s) }

const minimalYAML = `version: 1
sources:
  s1:
    type: mysql
    host: 127.0.0.1
    user: u
    database: d
tables:
  - name: t1
    source: s1
    table: t1
    partition:
      by: month
      time_column: created_at
    cursor:
      mode: keyset
      key_columns: [id]
`

func load(t *testing.T, y string) *Config {
	t.Helper()
	cfg, err := LoadBytes([]byte(y), "/tmp/archive-test")
	if err != nil {
		t.Fatalf("LoadBytes 失败: %v", err)
	}
	return cfg
}

func loadErr(t *testing.T, y string) error {
	t.Helper()
	_, err := LoadBytes([]byte(y), "/tmp/archive-test")
	if err == nil {
		t.Fatal("期望返回错误，实际通过")
	}
	return err
}

func TestDefaults(t *testing.T) {
	cfg := load(t, minimalYAML)
	if cfg.Version != 1 {
		t.Fatalf("version = %d, want 1", cfg.Version)
	}
	if cfg.BatchRows != 5000 {
		t.Fatalf("batch_rows = %d, want 5000", cfg.BatchRows)
	}
	if cfg.RowGroupMaxBytes != 128<<20 {
		t.Fatalf("row_group_max_bytes = %d, want 128MiB", cfg.RowGroupMaxBytes)
	}
	if cfg.LogLevel != "info" {
		t.Fatalf("log_level = %q, want info", cfg.LogLevel)
	}
	if cfg.Timezone != "Asia/Shanghai" {
		t.Fatalf("timezone = %q", cfg.Timezone)
	}
	if cfg.Location == nil {
		t.Fatal("Location 未设置")
	}
	if cfg.Throttle.RowsPerSec != 3000 {
		t.Fatalf("无从库时 rows_per_sec = %d, want 3000", cfg.Throttle.RowsPerSec)
	}
	if !BoolOr(cfg.Throttle.Adaptive, false) {
		t.Fatal("adaptive 默认应为 true")
	}
	if cfg.Tables[0].Verify.Level != "count_range" {
		t.Fatalf("verify.level = %q", cfg.Tables[0].Verify.Level)
	}
	if !BoolOr(cfg.Purge.AllowForce, false) {
		t.Fatal("purge.allow_force 默认应为 true")
	}
	if !BoolOr(cfg.Purge.RequireParquetSHA256, false) {
		t.Fatal("purge.require_parquet_sha256 默认应为 true")
	}
	if cfg.Sources["s1"].Port != 3306 {
		t.Fatalf("mysql 默认端口 = %d, want 3306", cfg.Sources["s1"].Port)
	}
}

func TestRowsPerSecWithReplica(t *testing.T) {
	y := strings.Replace(minimalYAML, "    database: d",
		"    database: d\n    replicas:\n      - host: 10.0.0.2", 1)
	cfg := load(t, y)
	if cfg.Throttle.RowsPerSec != 8000 {
		t.Fatalf("有从库时 rows_per_sec = %d, want 8000", cfg.Throttle.RowsPerSec)
	}
	if cfg.Sources["s1"].Replicas[0].Port != 3306 {
		t.Fatal("从库默认端口应为 3306")
	}
}

func TestExplicitFalseIsRespected(t *testing.T) {
	y := minimalYAML + "\npurge:\n  allow_force: false\nthrottle:\n  adaptive: false\n"
	cfg := load(t, y)
	if BoolOr(cfg.Purge.AllowForce, true) {
		t.Fatal("显式 allow_force=false 被默认值覆盖")
	}
	if BoolOr(cfg.Throttle.Adaptive, true) {
		t.Fatal("显式 adaptive=false 被默认值覆盖")
	}
}

func TestDirResolvedAgainstConfigDir(t *testing.T) {
	cfg := load(t, minimalYAML)
	if cfg.OutDir != "/tmp/archive-test/out" {
		t.Fatalf("out_dir = %q", cfg.OutDir)
	}
	if cfg.StateDir != "/tmp/archive-test/state" {
		t.Fatalf("state_dir = %q", cfg.StateDir)
	}
}

func TestUnknownFieldRejected(t *testing.T) {
	err := loadErr(t, minimalYAML+"\nbatch_row: 100\n")
	if !strings.Contains(err.Error(), "batch_row") {
		t.Fatalf("错误信息未指出拼错的字段: %v", err)
	}
}

func TestEnvMissingRejected(t *testing.T) {
	const name = "ARCHIVE_TEST_UNSET_VAR"
	os.Unsetenv(name)
	y := strings.Replace(minimalYAML, "    user: u", "    user: ${ENV:"+name+"}", 1)
	err := loadErr(t, y)
	if !strings.Contains(err.Error(), name) {
		t.Fatalf("错误信息未指出缺失的环境变量: %v", err)
	}
}

func TestEnvExpansion(t *testing.T) {
	t.Setenv("ARCHIVE_TEST_USER", "alice")
	y := strings.Replace(minimalYAML, "    user: u", "    user: ${ENV:ARCHIVE_TEST_USER}", 1)
	y = strings.Replace(y, "    database: d", "    database: ${ENV:ARCHIVE_TEST_DB:-appdb}", 1)
	cfg := load(t, y)
	if cfg.Sources["s1"].User != "alice" {
		t.Fatalf("user = %q, want alice", cfg.Sources["s1"].User)
	}
	if cfg.Sources["s1"].Database != "appdb" {
		t.Fatalf("database = %q, want appdb（默认值未生效）", cfg.Sources["s1"].Database)
	}
}

func TestWhereRejected(t *testing.T) {
	bad := []string{
		"id > 0; drop table x",
		"id > 0 -- comment",
		"1=1 union select 1",
		"status != 'paid' and 1=1 delete",
		"x = 'insert'",
	}
	for _, w := range bad {
		t.Run(w, func(t *testing.T) {
			y := minimalYAML + "    where: " + quote(w) + "\n"
			if err := loadErr(t, y); err == nil {
				t.Fatalf("where %q 应被拒绝", w)
			}
		})
	}
	good := []string{"", "id > 10", "status = 'paid' and amount > 0"}
	for _, w := range good {
		t.Run("ok:"+w, func(t *testing.T) {
			y := minimalYAML + "    where: " + quote(w) + "\n"
			load(t, y)
		})
	}
}

func TestDuplicateTableName(t *testing.T) {
	y := minimalYAML + `  - name: t1
    source: s1
    table: t1_copy
    partition:
      by: month
      time_column: created_at
    cursor:
      mode: keyset
      key_columns: [id]
`
	err := loadErr(t, y)
	if !strings.Contains(err.Error(), "重复") {
		t.Fatalf("错误信息未指出重复表名: %v", err)
	}
}

func TestInvalidTableName(t *testing.T) {
	y := strings.Replace(minimalYAML, "name: t1", "name: orders-2025", 1)
	if err := loadErr(t, y); err == nil {
		t.Fatal("非法表名应被拒绝")
	}
}

func TestInvalidVerifyLevel(t *testing.T) {
	y := minimalYAML + "    verify:\n      level: full\n"
	if err := loadErr(t, y); err == nil {
		t.Fatal("非法 verify.level 应被拒绝")
	}
}

func TestInvalidMonthRange(t *testing.T) {
	base := strings.Replace(minimalYAML, "      time_column: created_at",
		"      time_column: created_at\n      month_range: [\"2025-1\", \"2025-03\"]", 1)
	if err := loadErr(t, base); err == nil {
		t.Fatal("非法 month_range 应被拒绝")
	}
	reversed := strings.Replace(minimalYAML, "      time_column: created_at",
		"      time_column: created_at\n      month_range: [\"2025-04\", \"2025-03\"]", 1)
	if err := loadErr(t, reversed); err == nil {
		t.Fatal("起始月晚于结束月应被拒绝")
	}
}

func TestInvalidTimezone(t *testing.T) {
	y := strings.Replace(minimalYAML, "version: 1", "version: 1\ntimezone: Mars/Olympus", 1)
	if err := loadErr(t, y); err == nil {
		t.Fatal("非法时区应被拒绝")
	}
}

func TestRunWindow(t *testing.T) {
	if _, err := ParseTimeRange("01:00-06:00"); err != nil {
		t.Fatalf("合法窗口解析失败: %v", err)
	}
	if _, err := ParseTimeRange("06:00-01:00"); err == nil {
		t.Fatal("起点晚于终点应被拒绝")
	}
	if _, err := ParseTimeRange("1:00"); err == nil {
		t.Fatal("缺少终点应被拒绝")
	}
	y := strings.Replace(minimalYAML, "version: 1", "version: 1\nrun_window: \"25:00-26:00\"", 1)
	if err := loadErr(t, y); err == nil {
		t.Fatal("非法 run_window 应被拒绝")
	}
	cfg := load(t, strings.Replace(minimalYAML, "version: 1", "version: 1\nrun_window: \"01:00-06:00\"", 1))
	if len(cfg.RunWindowRanges) != 1 || cfg.RunWindowRanges[0].StartMin != 60 {
		t.Fatalf("run_window 解析结果异常: %+v", cfg.RunWindowRanges)
	}
}

func TestParseDuration(t *testing.T) {
	cases := map[string]time.Duration{
		"168h": 168 * time.Hour,
		"7d":   7 * 24 * time.Hour,
		"2w":   14 * 24 * time.Hour,
		"90m":  90 * time.Minute,
	}
	for in, want := range cases {
		got, err := ParseDuration(in)
		if err != nil || got != want {
			t.Fatalf("ParseDuration(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	if _, err := ParseDuration("7x"); err == nil {
		t.Fatal("非法时长应被拒绝")
	}
}

func TestSchedulerEnabledWithoutJobs(t *testing.T) {
	y := strings.Replace(minimalYAML, "version: 1", "version: 1\nscheduler:\n  enabled: true", 1)
	if err := loadErr(t, y); err == nil {
		t.Fatal("scheduler.enabled=true 且无 jobs 应被拒绝")
	}
}

func TestPurgeEnabledWithoutAccount(t *testing.T) {
	y := strings.Replace(minimalYAML, "version: 1", "version: 1\npurge:\n  enabled: true", 1)
	if err := loadErr(t, y); err == nil {
		t.Fatal("purge.enabled=true 且无清理账号应被拒绝")
	}
}

const singleAccountYAML = `version: 1
purge:
  enabled: true
  require_readonly_archive: false
sources:
  s1:
    type: mysql
    host: 127.0.0.1
    user: u
    database: d
    purge:
      enabled: true
tables:
  - name: t1
    source: s1
    table: t1
    partition:
      by: month
      time_column: created_at
    cursor:
      mode: keyset
      key_columns: [id]
`

func TestSingleAccountPurgeAllowed(t *testing.T) {
	cfg := load(t, singleAccountYAML)
	if BoolOr(cfg.Purge.RequireReadOnlyArchive, true) {
		t.Fatal("require_readonly_archive=false 应生效")
	}
	acct := cfg.Sources["s1"].Purge.Resolve(cfg.Sources["s1"])
	if acct.User != "u" || acct.Host != "127.0.0.1" {
		t.Fatalf("清理账号应继承归档账号，得到 %+v", acct)
	}
}

func TestSharedAccountRejectedWhenReadOnlyRequired(t *testing.T) {
	y := strings.Replace(singleAccountYAML, "  require_readonly_archive: false\n", "", 1)
	err := loadErr(t, y)
	if !strings.Contains(err.Error(), "require_readonly_archive") {
		t.Fatalf("错误信息应提示开关，得到 %v", err)
	}
}

func TestMongoSharedPurgeAccountNeedsFlag(t *testing.T) {
	const y = `version: 1
purge:
  enabled: true
sources:
  m1:
    type: mongodb
    uri: mongodb://u:p@127.0.0.1:27017
    database: d
    purge:
      enabled: true
tables:
  - name: c1
    source: m1
    collection: c1
    partition:
      by: month
      time_column: created_at
    cursor:
      mode: keyset
      key_columns: [_id]
`
	if err := loadErr(t, y); err == nil {
		t.Fatal("复用 uri 账号却要求只读时应被拒绝")
	}
	ok := strings.Replace(y, "  enabled: true\nsources:", "  enabled: true\n  require_readonly_archive: false\nsources:", 1)
	load(t, ok)
}

func TestEmptyConfigRejected(t *testing.T) {
	if err := loadErr(t, "# 只有注释\n"); err == nil {
		t.Fatal("空配置应被拒绝")
	}
}

func TestExampleConfigLoads(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "config", "config.example.yaml"))
	if err != nil {
		t.Fatalf("读取示例配置失败: %v", err)
	}
	cfg, err := LoadBytes(raw, "/tmp/archive-example")
	if err != nil {
		t.Fatalf("示例配置未通过校验: %v", err)
	}
	if len(cfg.Tables) != 2 {
		t.Fatalf("示例配置应有 2 张表，实际 %d", len(cfg.Tables))
	}
	if cfg.Scheduler.Jobs[0].Action != "export" {
		t.Fatalf("示例调度任务异常: %+v", cfg.Scheduler.Jobs[0])
	}
}
