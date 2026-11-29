package cmd

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sort"
	"strings"
	"time"

	"duckdb-archive/internal/clock"
	"duckdb-archive/internal/config"
	"duckdb-archive/internal/infra"
	"duckdb-archive/internal/partition"
	"duckdb-archive/internal/source"
)

// Check 是 doctor 的一项检查结果。
type Check struct {
	Name   string `json:"name"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail"`
}

// DoctorReport 是 doctor 的稳定输出结构。
type DoctorReport struct {
	OK      bool    `json:"ok"`
	Version string  `json:"version"`
	Config  string  `json:"config"`
	Checks  []Check `json:"checks"`
}

// RunDoctor 做配置校验、目录创建与可写性检查。M0 阶段不连接任何数据库。
func RunDoctor(g Globals, info BuildInfo, out io.Writer) (int, error) {
	if err := g.RejectForce("doctor"); err != nil {
		return ExitConfig, err
	}
	path, err := config.FindPath(g.ConfigPath)
	if err != nil {
		return ExitConfig, err
	}
	cfg, err := g.LoadConfig()
	if err != nil {
		return ExitConfig, err
	}
	report := DoctorReport{OK: true, Version: info.Version, Config: path}
	report.Checks = append(report.Checks, Check{
		Name:   "config",
		OK:     true,
		Detail: fmt.Sprintf("version=%d sources=%d tables=%d", cfg.Version, len(cfg.Sources), len(cfg.Tables)),
	})

	logger, closeLog, err := infra.NewFile(cfg.LogLevel, cfg.LogDir)
	if err != nil {
		report.Checks = append(report.Checks, Check{Name: "log_dir", OK: false, Detail: err.Error()})
		return finishReport(report, g.JSON, out)
	}
	defer func() {
		if cerr := closeLog(); cerr != nil {
			fmt.Fprintf(os.Stderr, "关闭日志文件失败: %v\n", cerr)
		}
	}()
	logger.Info("doctor 开始检查", "config", path)

	dirs := []struct {
		name string
		path string
	}{
		{"out_dir", cfg.OutDir},
		{"state_dir", cfg.StateDir},
		{"log_dir", cfg.LogDir},
	}
	for _, d := range dirs {
		report.Checks = append(report.Checks, checkWritable(d.name, d.path))
	}
	report.Checks = append(report.Checks, checkRunWindow(cfg))
	report.Checks = append(report.Checks, checkSources(cfg, logger)...)
	report.Checks = append(report.Checks, checkPurgeAccounts(cfg, logger)...)

	for _, c := range report.Checks {
		if !c.OK {
			report.OK = false
			break
		}
	}
	logger.Info("doctor 检查完成", "ok", report.OK, "checks", len(report.Checks))
	return finishReport(report, g.JSON, out)
}

// finishReport 输出报告并返回退出码。
func finishReport(r DoctorReport, asJSON bool, out io.Writer) (int, error) {
	if asJSON {
		enc := json.NewEncoder(out)
		enc.SetEscapeHTML(false)
		enc.SetIndent("", "  ")
		if err := enc.Encode(r); err != nil {
			return ExitGeneric, err
		}
	} else {
		fmt.Fprintf(out, "archive doctor (%s)\n", r.Version)
		fmt.Fprintf(out, "config: %s\n", r.Config)
		for _, c := range r.Checks {
			mark := "ok  "
			if !c.OK {
				mark = "fail"
			}
			fmt.Fprintf(out, "  [%s] %-10s %s\n", mark, c.Name, c.Detail)
		}
		if r.OK {
			fmt.Fprintln(out, "result: OK")
		} else {
			fmt.Fprintln(out, "result: FAILED")
		}
	}
	if !r.OK {
		return ExitSource, nil
	}
	return ExitOK, nil
}

func checkWritable(name, dir string) Check {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return Check{Name: name, OK: false, Detail: fmt.Sprintf("%s 无法创建: %v", dir, err)}
	}
	f, err := os.CreateTemp(dir, ".doctor-*")
	if err != nil {
		return Check{Name: name, OK: false, Detail: fmt.Sprintf("%s 不可写: %v", dir, err)}
	}
	tmp := f.Name()
	_, werr := f.WriteString("ok")
	cerr := f.Close()
	rerr := os.Remove(tmp)
	if werr != nil {
		return Check{Name: name, OK: false, Detail: fmt.Sprintf("%s 写入失败: %v", dir, werr)}
	}
	if cerr != nil {
		return Check{Name: name, OK: false, Detail: fmt.Sprintf("%s 关闭失败: %v", dir, cerr)}
	}
	if rerr != nil {
		return Check{Name: name, OK: false, Detail: fmt.Sprintf("%s 无法删除临时文件: %v", dir, rerr)}
	}
	return Check{Name: name, OK: true, Detail: dir + " 可写"}
}

func checkRunWindow(cfg *config.Config) Check {
	if len(cfg.RunWindowRanges) == 0 {
		return Check{Name: "run_window", OK: true, Detail: "不限"}
	}
	now := clock.Real{}.Now().In(cfg.Location)
	inside := false
	for _, r := range cfg.RunWindowRanges {
		if r.Contains(now) {
			inside = true
			break
		}
	}
	labels := make([]string, 0, len(cfg.RunWindowRanges))
	for _, r := range cfg.RunWindowRanges {
		labels = append(labels, r.String())
	}
	state := "当前不在窗口内，手动执行不受限制"
	if inside {
		state = "当前在窗口内"
	}
	return Check{Name: "run_window", OK: true, Detail: strings.Join(labels, ",") + "（" + state + "）"}
}

// checkSources 连接每个 MySQL 源并校验表索引；Mongo 源留到 M3。
func checkSources(cfg *config.Config, logger *slog.Logger) []Check {
	var checks []Check
	names := make([]string, 0, len(cfg.Sources))
	for name := range cfg.Sources {
		names = append(names, name)
	}
	sort.Strings(names)

	conns := make(map[string]*source.MySQL, len(names))
	defer func() {
		for _, s := range conns {
			s.Close()
		}
	}()

	for _, name := range names {
		sc := cfg.Sources[name]
		if sc.Type == "mongodb" {
			ms, err := source.NewMongo(name, sc, cfg.Location, cfg.BatchRows, logger)
			if err != nil {
				checks = append(checks, Check{Name: "source:" + name, OK: false, Detail: err.Error()})
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			err = ms.Ping(ctx)
			cancel()
			ms.Close()
			if err != nil {
				checks = append(checks, Check{
					Name:   "source:" + name,
					OK:     false,
					Detail: fmt.Sprintf("%s 连接失败: %v", sc.URI, err),
				})
				continue
			}
			checks = append(checks, Check{
				Name:   "source:" + name,
				OK:     true,
				Detail: fmt.Sprintf("%s 连接成功（%s）", sc.URI, sc.Database),
			})
			continue
		}
		if sc.Type != "mysql" {
			checks = append(checks, Check{
				Name:   "source:" + name,
				OK:     false,
				Detail: fmt.Sprintf("type=%s 不支持", sc.Type),
			})
			continue
		}
		src, err := source.NewMySQL(name, sc, cfg.Location, cfg.BatchRows, logger)
		if err != nil {
			checks = append(checks, Check{Name: "source:" + name, OK: false, Detail: err.Error()})
			continue
		}
		conns[name] = src
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err = src.Ping(ctx)
		cancel()
		if err != nil {
			checks = append(checks, Check{
				Name:   "source:" + name,
				OK:     false,
				Detail: fmt.Sprintf("%s:%d 连接失败: %v", sc.Host, sc.Port, err),
			})
			continue
		}
		checks = append(checks, Check{
			Name:   "source:" + name,
			OK:     true,
			Detail: fmt.Sprintf("%s:%d 连接成功（%s）", sc.Host, sc.Port, sc.Database),
		})
	}

	for i := range cfg.Tables {
		t := &cfg.Tables[i]
		sc := cfg.Sources[t.Source]
		if sc.Type != "mysql" {
			checks = append(checks, Check{
				Name:   "table:" + t.Name,
				OK:     true,
				Detail: fmt.Sprintf("type=%s：Mongo 集合不做索引检查", sc.Type),
			})
			continue
		}
		src, ok := conns[t.Source]
		if !ok {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		metas, err := src.Columns(ctx, t)
		if err != nil {
			cancel()
			checks = append(checks, Check{Name: "table:" + t.Name, OK: false, Detail: err.Error()})
			continue
		}
		found := false
		for _, m := range metas {
			if m.Name == t.Partition.TimeColumn {
				found = true
				break
			}
		}
		if !found {
			cancel()
			checks = append(checks, Check{
				Name:   "table:" + t.Name,
				OK:     false,
				Detail: fmt.Sprintf("时间列 %s 不存在（实际列数 %d）", t.Partition.TimeColumn, len(metas)),
			})
			continue
		}
		w, err := prevWindow(cfg, t)
		if err != nil {
			cancel()
			checks = append(checks, Check{Name: "table:" + t.Name, OK: false, Detail: err.Error()})
			continue
		}
		err = src.CheckIndex(ctx, t, w)
		cancel()
		if err != nil {
			checks = append(checks, Check{
				Name:   "table:" + t.Name,
				OK:     false,
				Detail: fmt.Sprintf("%s（窗口 %s）", err, w.Label()),
			})
			continue
		}
		checks = append(checks, Check{
			Name:   "table:" + t.Name,
			OK:     true,
			Detail: fmt.Sprintf("%d 列，索引检查通过（窗口 %s）", len(metas), w.Label()),
		})
	}

	// 归档账号的 DELETE 能力必须与配置的账号模式一致。
	requireRO := config.BoolOr(cfg.Purge.RequireReadOnlyArchive, true)
	for i := range cfg.Tables {
		t := &cfg.Tables[i]
		src, ok := conns[t.Source]
		if !ok {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		canDelete, err := src.CanDelete(ctx, t)
		cancel()
		name := "account:" + t.Name
		if err != nil {
			checks = append(checks, Check{Name: name, OK: false, Detail: err.Error()})
			continue
		}
		sc := cfg.Sources[t.Source]
		shared := sc.Purge != nil && sc.Purge.Enabled && sc.Purge.SharesArchiveAccount(sc)
		switch {
		case requireRO && canDelete:
			checks = append(checks, Check{Name: name, OK: false,
				Detail: "归档账号可以 DELETE，与 purge.require_readonly_archive=true 冲突"})
		case !requireRO && shared && !canDelete:
			checks = append(checks, Check{Name: name, OK: false,
				Detail: "单账号模式下归档账号即清理账号，但它没有 DELETE 权限"})
		case requireRO:
			checks = append(checks, Check{Name: name, OK: true, Detail: "归档账号不能 DELETE（双账号模式）"})
		default:
			checks = append(checks, Check{Name: name, OK: true, Detail: "归档账号可 DELETE（单账号模式）"})
		}
	}
	return checks
}

// checkPurgeAccounts 校验清理账号连通性与归档/清理账号的权限边界。
func checkPurgeAccounts(cfg *config.Config, logger *slog.Logger) []Check {
	names := make([]string, 0, len(cfg.Sources))
	for name := range cfg.Sources {
		names = append(names, name)
	}
	sort.Strings(names)
	var checks []Check
	for _, name := range names {
		sc := cfg.Sources[name]
		if sc.Purge == nil || !sc.Purge.Enabled {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		var err error
		switch sc.Type {
		case "mysql":
			var p *source.MySQLPurger
			if p, err = source.NewMySQLPurger(name, sc, cfg.Location, logger); err == nil {
				err = p.Ping(ctx)
				p.Close()
			}
		case "mongodb":
			var p *source.MongoPurger
			if p, err = source.NewMongoPurger(name, sc, cfg.Location, logger); err == nil {
				err = p.Ping(ctx)
				p.Close()
			}
		}
		cancel()
		if err != nil {
			checks = append(checks, Check{Name: "purge:" + name, OK: false, Detail: err.Error()})
			continue
		}
		mode := "独立清理账号"
		if sc.Purge.SharesArchiveAccount(sc) {
			mode = "复用归档账号"
		}
		checks = append(checks, Check{
			Name:   "purge:" + name,
			OK:     true,
			Detail: fmt.Sprintf("清理账号连接成功（%s）", mode),
		})
	}
	return checks
}

func prevWindow(cfg *config.Config, t *config.TableConfig) (partition.Window, error) {
	loc := cfg.Location
	if t.Partition.Timezone != "" {
		l, err := time.LoadLocation(t.Partition.Timezone)
		if err != nil {
			return partition.Window{}, fmt.Errorf("partition.timezone 无法加载: %w", err)
		}
		loc = l
	}
	ws, err := partition.Solve(partition.MonthSpec{Month: "prev"}, clock.Real{}.Now(), loc)
	if err != nil || len(ws) == 0 {
		return partition.Window{}, fmt.Errorf("计算上一月窗口失败: %v", err)
	}
	return ws[0], nil
}
