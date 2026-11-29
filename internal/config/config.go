// Package config 负责加载、环境变量展开、填默认值与校验配置。
// 所有校验在 Load() 内完成，不通过时返回 error，调用方不得进入执行阶段。
package config

import (
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Version 是当前配置格式版本，固定为 1，用于未来迁移。
const Version = 1

var (
	tableNameRe = regexp.MustCompile("^[a-zA-Z0-9_]+$")
	monthRe     = regexp.MustCompile("^\\d{4}-(0[1-9]|1[0-2])$")
	dmlRe       = regexp.MustCompile("(?i)\\b(insert|update|delete|drop|truncate|union)\\b")
	envRe       = regexp.MustCompile("\\$\\{ENV:([A-Za-z_][A-Za-z0-9_]*)(:-([^}]*))?\\}")
)

// Config 是配置文件的内存表示。字段名与 yaml/json tag 是契约，只能追加。
type Config struct {
	Version          int                     `yaml:"version" json:"version"`
	OutDir           string                  `yaml:"out_dir" json:"out_dir"`
	StateDir         string                  `yaml:"state_dir" json:"state_dir"`
	LogDir           string                  `yaml:"log_dir" json:"log_dir"`
	Timezone         string                  `yaml:"timezone" json:"timezone"`
	LogLevel         string                  `yaml:"log_level" json:"log_level"`
	BatchRows        int                     `yaml:"batch_rows" json:"batch_rows"`
	RowGroupMaxBytes int64                   `yaml:"row_group_max_bytes" json:"row_group_max_bytes"`
	RunWindow        string                  `yaml:"run_window" json:"run_window"`
	Notify           NotifyConfig            `yaml:"notify" json:"notify"`
	Throttle         ThrottleConfig          `yaml:"throttle" json:"throttle"`
	Scheduler        SchedulerConfig         `yaml:"scheduler" json:"scheduler"`
	Purge            PurgeConfig             `yaml:"purge" json:"purge"`
	Sources          map[string]SourceConfig `yaml:"sources" json:"sources"`
	Tables           []TableConfig           `yaml:"tables" json:"tables"`

	// 以下为派生字段，不从 YAML 读取，也不参与 --json 输出。
	BaseDir         string         `yaml:"-" json:"-"`
	Location        *time.Location `yaml:"-" json:"-"`
	RunWindowRanges []TimeRange    `yaml:"-" json:"-"`
	KeepHourRanges  []TimeRange    `yaml:"-" json:"-"`
}

// NotifyConfig 是告警配置。
type NotifyConfig struct {
	Webhook string `yaml:"webhook" json:"webhook"`
	OnCodes []int  `yaml:"on_codes" json:"on_codes"`
	Timeout string `yaml:"timeout" json:"timeout"`
}

// ThrottleConfig 是双维度限速配置。
type ThrottleConfig struct {
	RowsPerSec int   `yaml:"rows_per_sec" json:"rows_per_sec"`
	MBPerSec   int   `yaml:"mb_per_sec" json:"mb_per_sec"`
	Adaptive   *bool `yaml:"adaptive" json:"adaptive"`
}

// SourceConfig 是一个数据源。
type SourceConfig struct {
	Type             string            `yaml:"type" json:"type"`
	Host             string            `yaml:"host" json:"host"`
	Port             int               `yaml:"port" json:"port"`
	User             string            `yaml:"user" json:"user"`
	Password         string            `yaml:"password" json:"password"`
	Database         string            `yaml:"database" json:"database"`
	URI              string            `yaml:"uri" json:"uri"`
	Params           map[string]string `yaml:"params" json:"params"`
	Replicas         []ReplicaConfig   `yaml:"replicas" json:"replicas"`
	PreferReplica    bool              `yaml:"prefer_replica" json:"prefer_replica"`
	MaxReplicaLagSec int               `yaml:"max_replica_lag_sec" json:"max_replica_lag_sec"`
	ReadPreference   string            `yaml:"read_preference" json:"read_preference"`
	ReadConcern      string            `yaml:"read_concern" json:"read_concern"`
	MaxTimeMS        int               `yaml:"max_time_ms" json:"max_time_ms"`
	AllowFullScan    bool              `yaml:"allow_full_scan" json:"allow_full_scan"`
	Purge            *PurgeAccount     `yaml:"purge" json:"purge,omitempty"`
}

// ReplicaConfig 是从库地址。
type ReplicaConfig struct {
	Host string `yaml:"host" json:"host"`
	Port int    `yaml:"port" json:"port"`
}

// PurgeAccount 是清理专用账号，nil 表示不允许清理该源。
// host/port/user 留空即复用归档账号；单账号部署只写 enabled: true 即可。
type PurgeAccount struct {
	Host     string `yaml:"host" json:"host"`
	Port     int    `yaml:"port" json:"port"`
	User     string `yaml:"user" json:"user"`
	Password string `yaml:"password" json:"password"`
	Enabled  bool   `yaml:"enabled" json:"enabled"`
}

// Resolve 补全留空字段：未填 host/port 复用数据源地址，未填 user 时整组复用归档账号口令。
func (p PurgeAccount) Resolve(s SourceConfig) PurgeAccount {
	out := p
	if out.Host == "" {
		out.Host = s.Host
	}
	if out.Port == 0 {
		out.Port = s.Port
	}
	if out.User == "" {
		out.User = s.User
		out.Password = s.Password
	}
	return out
}

// SharesArchiveAccount 判断清理账号是否就是归档账号本身。
func (p PurgeAccount) SharesArchiveAccount(s SourceConfig) bool {
	r := p.Resolve(s)
	return r.User == s.User && r.Host == s.Host && r.Port == s.Port
}

// TableConfig 是一个待归档对象。
type TableConfig struct {
	Name             string          `yaml:"name" json:"name"`
	Source           string          `yaml:"source" json:"source"`
	Table            string          `yaml:"table" json:"table"`
	Collection       string          `yaml:"collection" json:"collection"`
	Partition        PartitionConfig `yaml:"partition" json:"partition"`
	Cursor           CursorConfig    `yaml:"cursor" json:"cursor"`
	Schema           SchemaConfig    `yaml:"schema" json:"schema"`
	Verify           VerifyConfig    `yaml:"verify" json:"verify"`
	Columns          ColumnsConfig   `yaml:"columns" json:"columns"`
	Where            string          `yaml:"where" json:"where"`
	MaxParallelParts int             `yaml:"max_parallel_parts" json:"max_parallel_parts"`
	// MinRows > 0 时，源端窗口行数低于该值则跳过归档（可被任务参数覆盖）。
	MinRows int64 `yaml:"min_rows" json:"min_rows"`
}

// PartitionConfig 是分区配置，v1 只支持按月。
type PartitionConfig struct {
	By         string   `yaml:"by" json:"by"`
	TimeColumn string   `yaml:"time_column" json:"time_column"`
	MonthRange []string `yaml:"month_range" json:"month_range"`
	Timezone   string   `yaml:"timezone" json:"timezone"`
}

// CursorConfig 是分页游标配置，v1 只支持 keyset。
type CursorConfig struct {
	Mode       string   `yaml:"mode" json:"mode"`
	KeyColumns []string `yaml:"key_columns" json:"key_columns"`
	ShardCount int      `yaml:"shard_count" json:"shard_count"`
}

// SchemaConfig 是 schema 处理配置（Mongo 主要使用）。
type SchemaConfig struct {
	Mode              string   `yaml:"mode" json:"mode"`
	InferSampleRows   int      `yaml:"infer_sample_rows" json:"infer_sample_rows"`
	OnTypeConflict    string   `yaml:"on_type_conflict" json:"on_type_conflict"`
	KeepUnknownFields *bool    `yaml:"keep_unknown_fields" json:"keep_unknown_fields"`
	Columns           []string `yaml:"columns" json:"columns"`
}

// VerifyConfig 是校验配置。
type VerifyConfig struct {
	Level              string `yaml:"level" json:"level"`
	ChecksumSampleRows int    `yaml:"checksum_sample_rows" json:"checksum_sample_rows"`
	FailOnNullMismatch *bool  `yaml:"fail_on_null_mismatch" json:"fail_on_null_mismatch"`
}

// ColumnsConfig 是列筛选配置。
type ColumnsConfig struct {
	Include          []string `yaml:"include" json:"include"`
	Exclude          []string `yaml:"exclude" json:"exclude"`
	AllOptional      bool     `yaml:"all_optional" json:"all_optional"`
	UnsignedAsString *bool    `yaml:"unsigned_as_string" json:"unsigned_as_string"`
	// ZeroDateAsNull 为 true 时，0000-00-00 的 DATE/DATETIME 按 NULL 归档。
	ZeroDateAsNull bool `yaml:"zero_date_as_null" json:"zero_date_as_null"`
}

// PurgeConfig 是清理配置。
type PurgeConfig struct {
	Enabled              bool   `yaml:"enabled" json:"enabled"`
	MinMonthAge          int    `yaml:"min_month_age" json:"min_month_age"`
	MaxVerifyAge         string `yaml:"max_verify_age" json:"max_verify_age"`
	MaxRowsPerRun        int64  `yaml:"max_rows_per_run" json:"max_rows_per_run"`
	BatchDeleteRows      int    `yaml:"batch_delete_rows" json:"batch_delete_rows"`
	BatchSleepMS         int    `yaml:"batch_sleep_ms" json:"batch_sleep_ms"`
	ReplicaLagLimitSec   int    `yaml:"replica_lag_limit_sec" json:"replica_lag_limit_sec"`
	ReplicaLagCheckEvery int    `yaml:"replica_lag_check_every" json:"replica_lag_check_every"`
	RequireParquetSHA256 *bool  `yaml:"require_parquet_sha256" json:"require_parquet_sha256"`
	// RequireReadOnlyArchive=true（默认）要求归档账号没有 DELETE 权限，清理走独立账号。
	// 单账号部署设 false：归档与清理共用读写账号，闸门 4 改为校验该账号确实能 DELETE。
	RequireReadOnlyArchive *bool  `yaml:"require_readonly_archive" json:"require_readonly_archive"`
	DeepVerify             bool   `yaml:"deep_verify" json:"deep_verify"`
	AllowForce             *bool  `yaml:"allow_force" json:"allow_force"`
	KeepHours              string `yaml:"keep_hours" json:"keep_hours"`
}

// SchedulerConfig 是内置调度器配置。
type SchedulerConfig struct {
	Enabled           bool        `yaml:"enabled" json:"enabled"`
	Timezone          string      `yaml:"timezone" json:"timezone"`
	MisfirePolicy     string      `yaml:"misfire_policy" json:"misfire_policy"`
	CatchUpWindow     string      `yaml:"catch_up_window" json:"catch_up_window"`
	OnOverlap         string      `yaml:"on_overlap" json:"on_overlap"`
	MaxConcurrentJobs int         `yaml:"max_concurrent_jobs" json:"max_concurrent_jobs"`
	JobTimeout        string      `yaml:"job_timeout" json:"job_timeout"`
	Jobs              []JobConfig `yaml:"jobs" json:"jobs"`
}

// JobConfig 是一个调度任务。
type JobConfig struct {
	Name     string         `yaml:"name" json:"name"`
	Schedule string         `yaml:"schedule" json:"schedule"`
	Action   string         `yaml:"action" json:"action"`
	Args     map[string]any `yaml:"args" json:"args"`
}

// TimeRange 是一天内的半开时间区间 [StartMin, EndMin)，单位分钟。
type TimeRange struct {
	StartMin int
	EndMin   int
}

// Contains 判断墙钟时刻是否落在区间内。
func (r TimeRange) Contains(t time.Time) bool {
	m := t.Hour()*60 + t.Minute()
	return m >= r.StartMin && m < r.EndMin
}

// String 返回 HH:MM-HH:MM 形式。
func (r TimeRange) String() string {
	return fmt.Sprintf("%02d:%02d-%02d:%02d",
		r.StartMin/60, r.StartMin%60, r.EndMin/60, r.EndMin%60)
}

// BoolOr 解引用可能为 nil 的 bool 指针，nil 时返回 def。
func BoolOr(p *bool, def bool) bool {
	if p == nil {
		return def
	}
	return *p
}

func boolPtr(v bool) *bool { return &v }

// ParseTimeRange 解析 "HH:MM-HH:MM"，要求起点早于终点（不支持跨午夜）。
func ParseTimeRange(s string) (TimeRange, error) {
	parts := strings.Split(strings.TrimSpace(s), "-")
	if len(parts) != 2 {
		return TimeRange{}, fmt.Errorf("时间窗口 %q 格式应为 HH:MM-HH:MM", s)
	}
	start, err := parseClock(parts[0])
	if err != nil {
		return TimeRange{}, fmt.Errorf("时间窗口 %q: %w", s, err)
	}
	end, err := parseClock(parts[1])
	if err != nil {
		return TimeRange{}, fmt.Errorf("时间窗口 %q: %w", s, err)
	}
	if start >= end {
		return TimeRange{}, fmt.Errorf("时间窗口 %q 的起点必须早于终点", s)
	}
	return TimeRange{StartMin: start, EndMin: end}, nil
}

// ParseTimeRanges 解析逗号分隔的多个时间窗口，空串返回 nil。
func ParseTimeRanges(s string) ([]TimeRange, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, nil
	}
	parts := strings.Split(s, ",")
	out := make([]TimeRange, 0, len(parts))
	for _, p := range parts {
		r, err := ParseTimeRange(p)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, nil
}

func parseClock(s string) (int, error) {
	parts := strings.Split(strings.TrimSpace(s), ":")
	if len(parts) != 2 {
		return 0, fmt.Errorf("时刻 %q 格式应为 HH:MM", s)
	}
	h, err := strconv.Atoi(parts[0])
	if err != nil {
		return 0, fmt.Errorf("时刻 %q 的小时不是数字", s)
	}
	m, err := strconv.Atoi(parts[1])
	if err != nil {
		return 0, fmt.Errorf("时刻 %q 的分钟不是数字", s)
	}
	if h < 0 || h > 23 || m < 0 || m > 59 {
		return 0, fmt.Errorf("时刻 %q 超出范围", s)
	}
	return h*60 + m, nil
}

// ParseDuration 解析时长，支持 d（天）与 w（周）后缀，例如 "7d"、"168h"。
func ParseDuration(s string) (time.Duration, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, errors.New("时长不能为空")
	}
	if d, err := time.ParseDuration(s); err == nil {
		return d, nil
	}
	unit := s[len(s)-1]
	n, err := strconv.Atoi(s[:len(s)-1])
	if err != nil {
		return 0, fmt.Errorf("时长 %q 无法解析（示例：90s、6h、7d）", s)
	}
	switch unit {
	case 'd':
		return time.Duration(n) * 24 * time.Hour, nil
	case 'w':
		return time.Duration(n) * 7 * 24 * time.Hour, nil
	default:
		return 0, fmt.Errorf("时长 %q 无法解析（示例：90s、6h、7d）", s)
	}
}

// FindPath 按 --config → 当前目录 config.yaml → 二进制所在目录 config.yaml 的顺序查找配置。
func FindPath(explicit string) (string, error) {
	if explicit != "" {
		abs, err := filepath.Abs(explicit)
		if err != nil {
			return "", fmt.Errorf("解析配置路径 %q 失败: %w", explicit, err)
		}
		if _, err := os.Stat(abs); err != nil {
			return "", fmt.Errorf("配置文件 %s 不可用: %w", abs, err)
		}
		return abs, nil
	}
	if wd, err := os.Getwd(); err == nil {
		p := filepath.Join(wd, "config.yaml")
		if _, err := os.Stat(p); err == nil {
			return p, nil
		}
	}
	if exe, err := os.Executable(); err == nil {
		p := filepath.Join(filepath.Dir(exe), "config.yaml")
		if _, err := os.Stat(p); err == nil {
			return p, nil
		}
	}
	return "", errors.New("未找到 config.yaml：请用 --config 指定，或在当前目录/二进制所在目录放置 config.yaml")
}

// Load 读取并校验配置。path 为空时按 FindPath 的顺序查找。
func Load(path string) (*Config, error) {
	p, err := FindPath(path)
	if err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(p)
	if err != nil {
		return nil, fmt.Errorf("读取配置文件 %s 失败: %w", p, err)
	}
	cfg, err := LoadBytes(raw, filepath.Dir(p))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	return cfg, nil
}

// LoadBytes 从内存内容加载配置，baseDir 用于解析相对路径。
func LoadBytes(raw []byte, baseDir string) (*Config, error) {
	expanded, err := expandEnv(string(raw))
	if err != nil {
		return nil, err
	}
	var cfg Config
	dec := yaml.NewDecoder(strings.NewReader(expanded))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, errors.New("配置文件为空")
		}
		return nil, fmt.Errorf("YAML 解析失败: %w", err)
	}
	cfg.BaseDir = baseDir
	cfg.applyDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// expandEnv 展开 ${ENV:NAME} 与 ${ENV:NAME:-default}。
func expandEnv(s string) (string, error) {
	var missing []string
	out := envRe.ReplaceAllStringFunc(s, func(m string) string {
		sub := envRe.FindStringSubmatch(m)
		name := sub[1]
		if v, ok := os.LookupEnv(name); ok {
			return v
		}
		if strings.Contains(m, ":-") {
			return sub[3]
		}
		missing = append(missing, name)
		return m
	})
	if len(missing) > 0 {
		return "", fmt.Errorf("环境变量 %s 未设置（可写成 ${ENV:%s:-默认值}）",
			strings.Join(missing, ", "), missing[0])
	}
	return out, nil
}

func (c *Config) hasReplica() bool {
	for _, s := range c.Sources {
		if len(s.Replicas) > 0 {
			return true
		}
	}
	return false
}

func (c *Config) applyDefaults() {
	if c.Version == 0 {
		c.Version = Version
	}
	c.OutDir = defaultString(c.OutDir, "./out")
	c.StateDir = defaultString(c.StateDir, "./state")
	c.LogDir = defaultString(c.LogDir, "./logs")
	c.Timezone = defaultString(c.Timezone, "Asia/Shanghai")
	c.LogLevel = defaultString(c.LogLevel, "info")
	if c.BatchRows == 0 {
		c.BatchRows = 5000
	}
	if c.RowGroupMaxBytes == 0 {
		c.RowGroupMaxBytes = 128 << 20
	}
	c.OutDir = c.resolvePath(c.OutDir)
	c.StateDir = c.resolvePath(c.StateDir)
	c.LogDir = c.resolvePath(c.LogDir)

	if len(c.Notify.OnCodes) == 0 {
		c.Notify.OnCodes = []int{2, 7, 8}
	}
	c.Notify.Timeout = defaultString(c.Notify.Timeout, "5s")

	if c.Throttle.RowsPerSec == 0 {
		if c.hasReplica() {
			c.Throttle.RowsPerSec = 8000
		} else {
			c.Throttle.RowsPerSec = 3000
		}
	}
	if c.Throttle.MBPerSec == 0 {
		c.Throttle.MBPerSec = 8
	}
	if c.Throttle.Adaptive == nil {
		c.Throttle.Adaptive = boolPtr(true)
	}

	c.Scheduler.Timezone = defaultString(c.Scheduler.Timezone, c.Timezone)
	c.Scheduler.MisfirePolicy = defaultString(c.Scheduler.MisfirePolicy, "run_once")
	c.Scheduler.CatchUpWindow = defaultString(c.Scheduler.CatchUpWindow, "7d")
	c.Scheduler.OnOverlap = defaultString(c.Scheduler.OnOverlap, "skip")
	if c.Scheduler.MaxConcurrentJobs == 0 {
		c.Scheduler.MaxConcurrentJobs = 1
	}
	c.Scheduler.JobTimeout = defaultString(c.Scheduler.JobTimeout, "6h")

	if c.Purge.MinMonthAge == 0 {
		c.Purge.MinMonthAge = 2
	}
	c.Purge.MaxVerifyAge = defaultString(c.Purge.MaxVerifyAge, "168h")
	if c.Purge.MaxRowsPerRun == 0 {
		c.Purge.MaxRowsPerRun = 500000
	}
	if c.Purge.BatchDeleteRows == 0 {
		c.Purge.BatchDeleteRows = 500
	}
	if c.Purge.BatchSleepMS == 0 {
		c.Purge.BatchSleepMS = 50
	}
	if c.Purge.ReplicaLagLimitSec == 0 {
		c.Purge.ReplicaLagLimitSec = 30
	}
	if c.Purge.ReplicaLagCheckEvery == 0 {
		c.Purge.ReplicaLagCheckEvery = 10
	}
	if c.Purge.RequireParquetSHA256 == nil {
		c.Purge.RequireParquetSHA256 = boolPtr(true)
	}
	if c.Purge.RequireReadOnlyArchive == nil {
		c.Purge.RequireReadOnlyArchive = boolPtr(true)
	}
	if c.Purge.AllowForce == nil {
		c.Purge.AllowForce = boolPtr(true)
	}

	for name, s := range c.Sources {
		switch s.Type {
		case "mysql":
			if s.Port == 0 {
				s.Port = 3306
			}
			if s.MaxReplicaLagSec == 0 {
				s.MaxReplicaLagSec = 60
			}
			for i := range s.Replicas {
				if s.Replicas[i].Port == 0 {
					s.Replicas[i].Port = 3306
				}
			}
			if s.Purge != nil && s.Purge.Port == 0 {
				s.Purge.Port = s.Port
			}
		case "mongodb":
			if s.Port == 0 {
				s.Port = 27017
			}
			s.ReadPreference = defaultString(s.ReadPreference, "secondaryPreferred")
			if s.MaxTimeMS == 0 {
				s.MaxTimeMS = 30000
			}
			if s.Purge != nil && s.Purge.Port == 0 {
				s.Purge.Port = s.Port
			}
		}
		c.Sources[name] = s
	}

	for i := range c.Tables {
		t := &c.Tables[i]
		t.Partition.By = defaultString(t.Partition.By, "month")
		t.Cursor.Mode = defaultString(t.Cursor.Mode, "keyset")
		if t.Cursor.ShardCount == 0 {
			t.Cursor.ShardCount = 1
		}
		if t.MaxParallelParts == 0 {
			t.MaxParallelParts = 1
		}
		t.Schema.Mode = defaultString(t.Schema.Mode, "infer")
		if t.Schema.InferSampleRows == 0 {
			t.Schema.InferSampleRows = 5000
		}
		t.Schema.OnTypeConflict = defaultString(t.Schema.OnTypeConflict, "string")
		if t.Schema.KeepUnknownFields == nil {
			t.Schema.KeepUnknownFields = boolPtr(true)
		}
		t.Verify.Level = defaultString(t.Verify.Level, "count_range")
		if t.Verify.ChecksumSampleRows == 0 {
			t.Verify.ChecksumSampleRows = 10000
		}
		if t.Verify.FailOnNullMismatch == nil {
			t.Verify.FailOnNullMismatch = boolPtr(true)
		}
		if t.Columns.UnsignedAsString == nil {
			t.Columns.UnsignedAsString = boolPtr(true)
		}
	}
}

func (c *Config) resolvePath(p string) string {
	if p == "" || filepath.IsAbs(p) {
		return filepath.Clean(p)
	}
	return filepath.Join(c.BaseDir, p)
}

func defaultString(v, def string) string {
	if strings.TrimSpace(v) == "" {
		return def
	}
	return v
}

func (c *Config) validate() error {
	if c.Version != Version {
		return fmt.Errorf("配置 version 必须为 %d，当前为 %d", Version, c.Version)
	}
	switch c.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		return fmt.Errorf("log_level 必须为 debug|info|warn|error，当前为 %q", c.LogLevel)
	}
	loc, err := time.LoadLocation(c.Timezone)
	if err != nil {
		return fmt.Errorf("timezone %q 无法加载: %w（Linux 需安装 tzdata）", c.Timezone, err)
	}
	c.Location = loc
	if c.BatchRows <= 0 {
		return fmt.Errorf("batch_rows 必须大于 0，当前为 %d", c.BatchRows)
	}
	if c.RowGroupMaxBytes <= 0 {
		return fmt.Errorf("row_group_max_bytes 必须大于 0，当前为 %d", c.RowGroupMaxBytes)
	}
	ranges, err := ParseTimeRanges(c.RunWindow)
	if err != nil {
		return fmt.Errorf("run_window: %w", err)
	}
	c.RunWindowRanges = ranges
	keepRanges, err := ParseTimeRanges(c.Purge.KeepHours)
	if err != nil {
		return fmt.Errorf("purge.keep_hours: %w", err)
	}
	c.KeepHourRanges = keepRanges
	if c.Throttle.RowsPerSec <= 0 {
		return fmt.Errorf("throttle.rows_per_sec 必须大于 0，当前为 %d", c.Throttle.RowsPerSec)
	}
	if c.Throttle.MBPerSec <= 0 {
		return fmt.Errorf("throttle.mb_per_sec 必须大于 0，当前为 %d", c.Throttle.MBPerSec)
	}
	if err := c.validateNotify(); err != nil {
		return err
	}
	if err := c.validateScheduler(); err != nil {
		return err
	}
	if err := c.validatePurge(); err != nil {
		return err
	}
	if len(c.Sources) == 0 {
		return errors.New("sources 不能为空")
	}
	names := make([]string, 0, len(c.Sources))
	for name := range c.Sources {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if err := c.validateSource(name, c.Sources[name]); err != nil {
			return err
		}
	}
	if len(c.Tables) == 0 {
		return errors.New("tables 不能为空")
	}
	seen := make(map[string]bool, len(c.Tables))
	for i := range c.Tables {
		t := &c.Tables[i]
		if t.Name == "" {
			return fmt.Errorf("tables[%d].name 不能为空", i)
		}
		if !tableNameRe.MatchString(t.Name) {
			return fmt.Errorf("tables[%d].name %q 非法：只允许字母、数字、下划线", i, t.Name)
		}
		if seen[t.Name] {
			return fmt.Errorf("表名 %q 重复：tables[].name 必须全局唯一", t.Name)
		}
		seen[t.Name] = true
		if err := c.validateTable(t); err != nil {
			return fmt.Errorf("表 %s: %w", t.Name, err)
		}
	}
	return nil
}

func (c *Config) validateSource(name string, s SourceConfig) error {
	switch s.Type {
	case "mysql":
		if s.Host == "" {
			return fmt.Errorf("sources.%s.host 不能为空", name)
		}
		if s.User == "" {
			return fmt.Errorf("sources.%s.user 不能为空", name)
		}
		if s.Database == "" {
			return fmt.Errorf("sources.%s.database 不能为空", name)
		}
		if s.Port <= 0 || s.Port > 65535 {
			return fmt.Errorf("sources.%s.port 非法: %d", name, s.Port)
		}
		for i, r := range s.Replicas {
			if r.Host == "" || r.Port <= 0 || r.Port > 65535 {
				return fmt.Errorf("sources.%s.replicas[%d] 需要合法的 host 与 port", name, i)
			}
		}
		if s.Purge != nil {
			// host/port/user 留空表示复用归档账号，单账号部署无需重复填写。
			if s.Purge.Port < 0 || s.Purge.Port > 65535 {
				return fmt.Errorf("sources.%s.purge.port 非法: %d", name, s.Purge.Port)
			}
		}
	case "mongodb":
		if s.URI == "" && s.Host == "" {
			return fmt.Errorf("sources.%s 需要 uri（或 host+port）", name)
		}
		if s.Database == "" {
			return fmt.Errorf("sources.%s.database 不能为空", name)
		}
		switch s.ReadPreference {
		case "primary", "primaryPreferred", "secondary", "secondaryPreferred", "nearest":
		default:
			return fmt.Errorf("sources.%s.read_preference %q 非法", name, s.ReadPreference)
		}
		switch s.ReadConcern {
		case "", "local", "majority", "linearizable", "available", "snapshot":
		default:
			return fmt.Errorf("sources.%s.read_concern %q 非法", name, s.ReadConcern)
		}
	default:
		return fmt.Errorf("sources.%s.type %q 不支持：只能是 mysql 或 mongodb", name, s.Type)
	}
	if s.Purge != nil {
		if err := c.checkAccountSeparation(name, s); err != nil {
			return err
		}
	}
	return nil
}

// checkAccountSeparation 阻止"要求归档账号只读、却复用同一账号清理"的矛盾配置。
func (c *Config) checkAccountSeparation(name string, s SourceConfig) error {
	if s.Purge == nil || !s.Purge.Enabled || !c.Purge.Enabled || !BoolOr(c.Purge.RequireReadOnlyArchive, true) {
		return nil
	}
	if s.Type == "mongodb" && s.Purge.User == "" {
		// uri 里没有账号（免认证部署）时不存在隔离问题。
		if u, err := url.Parse(s.URI); err == nil && u.User != nil && u.User.Username() != "" {
			return fmt.Errorf("sources.%s.purge 复用归档账号，但 purge.require_readonly_archive=true 要求单独只读账号；单账号部署请设为 false", name)
		}
	}
	if s.Purge.SharesArchiveAccount(s) {
		return fmt.Errorf("sources.%s.purge 与归档账号相同，但 purge.require_readonly_archive=true 要求单独只读账号；单账号部署请设为 false", name)
	}
	return nil
}

func (c *Config) validateTable(t *TableConfig) error {
	src, ok := c.Sources[t.Source]
	if !ok {
		return fmt.Errorf("source %q 不存在", t.Source)
	}
	switch src.Type {
	case "mysql":
		if t.Table == "" {
			return errors.New("mysql 源必须配置 table")
		}
	case "mongodb":
		if t.Collection == "" {
			return errors.New("mongodb 源必须配置 collection")
		}
	}
	if t.Partition.By != "month" {
		return fmt.Errorf("partition.by 只支持 month，当前为 %q", t.Partition.By)
	}
	if t.Partition.TimeColumn == "" {
		return errors.New("partition.time_column 不能为空")
	}
	if t.Partition.Timezone != "" {
		if _, err := time.LoadLocation(t.Partition.Timezone); err != nil {
			return fmt.Errorf("partition.timezone %q 无法加载: %w", t.Partition.Timezone, err)
		}
	}
	if len(t.Partition.MonthRange) != 0 {
		if len(t.Partition.MonthRange) != 2 {
			return fmt.Errorf("partition.month_range 必须是 [起始月, 结束月] 两个元素，当前 %d 个", len(t.Partition.MonthRange))
		}
		for _, m := range t.Partition.MonthRange {
			if !monthRe.MatchString(m) {
				return fmt.Errorf("partition.month_range 中的 %q 不是 YYYY-MM", m)
			}
		}
		if t.Partition.MonthRange[0] > t.Partition.MonthRange[1] {
			return fmt.Errorf("partition.month_range 起始月 %s 晚于结束月 %s",
				t.Partition.MonthRange[0], t.Partition.MonthRange[1])
		}
	}
	if t.Cursor.Mode != "keyset" {
		return fmt.Errorf("cursor.mode 只支持 keyset，当前为 %q", t.Cursor.Mode)
	}
	if len(t.Cursor.KeyColumns) == 0 || len(t.Cursor.KeyColumns) > 2 {
		return fmt.Errorf("cursor.key_columns 必须是 1 或 2 列，当前 %d 列", len(t.Cursor.KeyColumns))
	}
	for _, k := range t.Cursor.KeyColumns {
		if strings.TrimSpace(k) == "" {
			return errors.New("cursor.key_columns 含空列名")
		}
	}
	if t.Cursor.ShardCount < 1 {
		return fmt.Errorf("cursor.shard_count 必须 >= 1，当前为 %d", t.Cursor.ShardCount)
	}
	if t.MaxParallelParts < 1 {
		return fmt.Errorf("max_parallel_parts 必须 >= 1，当前为 %d", t.MaxParallelParts)
	}
	if t.MinRows < 0 {
		return fmt.Errorf("min_rows 不能为负，当前为 %d", t.MinRows)
	}
	if err := ValidateWhere(t.Where); err != nil {
		return err
	}
	switch t.Verify.Level {
	case "count", "count_range", "checksum":
	default:
		return fmt.Errorf("verify.level 必须为 count|count_range|checksum，当前为 %q", t.Verify.Level)
	}
	if t.Verify.ChecksumSampleRows <= 0 {
		return fmt.Errorf("verify.checksum_sample_rows 必须大于 0，当前为 %d", t.Verify.ChecksumSampleRows)
	}
	switch t.Schema.Mode {
	case "infer", "fixed":
	default:
		return fmt.Errorf("schema.mode 必须为 infer|fixed，当前为 %q", t.Schema.Mode)
	}
	if t.Schema.Mode == "fixed" && len(t.Schema.Columns) == 0 {
		return errors.New("schema.mode=fixed 时必须配置 schema.columns")
	}
	if t.Schema.OnTypeConflict != "string" {
		return fmt.Errorf("schema.on_type_conflict 只支持 string，当前为 %q", t.Schema.OnTypeConflict)
	}
	if t.Schema.InferSampleRows <= 0 {
		return fmt.Errorf("schema.infer_sample_rows 必须大于 0，当前为 %d", t.Schema.InferSampleRows)
	}
	inc := make(map[string]bool, len(t.Columns.Include))
	for _, col := range t.Columns.Include {
		inc[col] = true
	}
	for _, col := range t.Columns.Exclude {
		if inc[col] {
			return fmt.Errorf("columns.include 与 columns.exclude 同时包含 %q", col)
		}
	}
	return nil
}

// ValidateWhere 拒绝含分号、注释或 DML 关键字的过滤条件。
func ValidateWhere(where string) error {
	if where == "" {
		return nil
	}
	if strings.Contains(where, ";") {
		return errors.New("where 不允许包含分号")
	}
	if strings.Contains(where, "--") {
		return errors.New("where 不允许包含 SQL 注释")
	}
	if m := dmlRe.FindString(where); m != "" {
		return fmt.Errorf("where 不允许包含 DML 关键字 %q", strings.ToUpper(m))
	}
	return nil
}

func (c *Config) validateNotify() error {
	if c.Notify.Webhook != "" {
		if !strings.HasPrefix(c.Notify.Webhook, "http://") && !strings.HasPrefix(c.Notify.Webhook, "https://") {
			return fmt.Errorf("notify.webhook 必须是 http(s) URL，当前为 %q", c.Notify.Webhook)
		}
	}
	for _, code := range c.Notify.OnCodes {
		if code < 0 || code > 10 {
			return fmt.Errorf("notify.on_codes 含非法退出码 %d（应为 0-10）", code)
		}
	}
	d, err := ParseDuration(c.Notify.Timeout)
	if err != nil {
		return fmt.Errorf("notify.timeout: %w", err)
	}
	if d <= 0 {
		return errors.New("notify.timeout 必须大于 0")
	}
	return nil
}

func (c *Config) validateScheduler() error {
	s := c.Scheduler
	if _, err := time.LoadLocation(s.Timezone); err != nil {
		return fmt.Errorf("scheduler.timezone %q 无法加载: %w", s.Timezone, err)
	}
	switch s.MisfirePolicy {
	case "run_once", "skip":
	default:
		return fmt.Errorf("scheduler.misfire_policy 必须为 run_once|skip，当前为 %q", s.MisfirePolicy)
	}
	switch s.OnOverlap {
	case "skip", "queue":
	default:
		return fmt.Errorf("scheduler.on_overlap 必须为 skip|queue，当前为 %q", s.OnOverlap)
	}
	if _, err := ParseDuration(s.CatchUpWindow); err != nil {
		return fmt.Errorf("scheduler.catch_up_window: %w", err)
	}
	timeout, err := ParseDuration(s.JobTimeout)
	if err != nil {
		return fmt.Errorf("scheduler.job_timeout: %w", err)
	}
	if timeout <= 0 {
		return errors.New("scheduler.job_timeout 必须大于 0")
	}
	if s.MaxConcurrentJobs < 1 {
		return fmt.Errorf("scheduler.max_concurrent_jobs 必须 >= 1，当前为 %d", s.MaxConcurrentJobs)
	}
	if s.Enabled && len(s.Jobs) == 0 {
		return errors.New("scheduler.enabled=true 但未配置任何 jobs")
	}
	seen := make(map[string]bool, len(s.Jobs))
	for i, j := range s.Jobs {
		if j.Name == "" {
			return fmt.Errorf("scheduler.jobs[%d].name 不能为空", i)
		}
		if seen[j.Name] {
			return fmt.Errorf("scheduler.jobs 名称 %q 重复", j.Name)
		}
		seen[j.Name] = true
		if len(strings.Fields(j.Schedule)) != 5 {
			return fmt.Errorf("scheduler.jobs[%d] (%s) 的 schedule 必须是 5 段 cron", i, j.Name)
		}
		switch j.Action {
		case "export", "verify", "compact", "views", "manifest", "purge":
		default:
			return fmt.Errorf("scheduler.jobs[%d] (%s) 的 action %q 不支持", i, j.Name, j.Action)
		}
	}
	return nil
}

func (c *Config) validatePurge() error {
	p := c.Purge
	if p.MinMonthAge < 1 {
		return fmt.Errorf("purge.min_month_age 必须 >= 1，当前为 %d", p.MinMonthAge)
	}
	age, err := ParseDuration(p.MaxVerifyAge)
	if err != nil {
		return fmt.Errorf("purge.max_verify_age: %w", err)
	}
	if age <= 0 {
		return errors.New("purge.max_verify_age 必须大于 0")
	}
	if p.MaxRowsPerRun <= 0 {
		return fmt.Errorf("purge.max_rows_per_run 必须大于 0，当前为 %d", p.MaxRowsPerRun)
	}
	if p.BatchDeleteRows <= 0 {
		return fmt.Errorf("purge.batch_delete_rows 必须大于 0，当前为 %d", p.BatchDeleteRows)
	}
	if p.BatchSleepMS < 0 {
		return fmt.Errorf("purge.batch_sleep_ms 不能为负，当前为 %d", p.BatchSleepMS)
	}
	if p.ReplicaLagLimitSec <= 0 {
		return fmt.Errorf("purge.replica_lag_limit_sec 必须大于 0，当前为 %d", p.ReplicaLagLimitSec)
	}
	if p.ReplicaLagCheckEvery <= 0 {
		return fmt.Errorf("purge.replica_lag_check_every 必须大于 0，当前为 %d", p.ReplicaLagCheckEvery)
	}
	if p.Enabled {
		found := false
		for _, s := range c.Sources {
			if s.Purge != nil && s.Purge.Enabled {
				found = true
				break
			}
		}
		if !found {
			return errors.New("purge.enabled=true 但没有任何 source 配置可用的 purge 账号")
		}
	}
	return nil
}
