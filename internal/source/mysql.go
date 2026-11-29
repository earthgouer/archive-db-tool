package source

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	mysqldrv "github.com/go-sql-driver/mysql"

	"duckdb-archive/internal/config"
	"duckdb-archive/internal/infra"
	"duckdb-archive/internal/partition"
)

// ErrFullScan 表示窗口查询会导致全表扫描。
var ErrFullScan = errors.New("窗口查询会全表扫描")

// MySQL 是只读 MySQL 源实现。
type MySQL struct {
	name      string
	cfg       config.SourceConfig
	db        *sql.DB
	readDB    *sql.DB
	loc       *time.Location
	batchRows int
	logger    *slog.Logger
	// bound 是导出时捕获的主键上界（字符串形式），用于固定扫描快照。
	bound []string
}

// NewMySQL 创建 MySQL 源。loc 决定 DATETIME/TIMESTAMP 墙钟的解释时区。
func NewMySQL(name string, cfg config.SourceConfig, loc *time.Location, batchRows int, logger *slog.Logger) (*MySQL, error) {
	if loc == nil {
		return nil, errors.New("MySQL 源需要时区")
	}
	if batchRows <= 0 {
		batchRows = 5000
	}
	mc := mysqldrv.NewConfig()
	mc.User = cfg.User
	mc.Passwd = cfg.Password
	mc.Net = "tcp"
	mc.Addr = fmt.Sprintf("%s:%d", cfg.Host, cfg.Port)
	mc.DBName = cfg.Database
	mc.ParseTime = true
	mc.Loc = loc
	mc.InterpolateParams = false
	mc.Timeout = 10 * time.Second
	mc.Params = map[string]string{
		"charset":   "utf8mb4",
		"time_zone": "'" + sessionOffset(loc) + "'",
	}
	for k, v := range cfg.Params {
		mc.Params[k] = v
	}
	db, err := sql.Open("mysql", mc.FormatDSN())
	if err != nil {
		return nil, fmt.Errorf("打开 MySQL 连接失败: %w", err)
	}
	db.SetMaxOpenConns(2)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(30 * time.Minute)
	m := &MySQL{name: name, cfg: cfg, db: db, readDB: db, loc: loc, batchRows: batchRows, logger: logger}
	if cfg.PreferReplica && len(cfg.Replicas) > 0 {
		if replica, lag := m.pickReplica(); replica != nil {
			m.readDB = replica
			logger.Info("使用从库读取", "source", name, "lag", lag)
		} else {
			logger.Warn("没有可用的从库，回退主库", "source", name)
		}
	}
	return m, nil
}

// pickReplica 选择延迟最小且在阈值内的从库。
func (s *MySQL) pickReplica() (*sql.DB, time.Duration) {
	bestLag := time.Duration(-1)
	var best *sql.DB
	for _, r := range s.cfg.Replicas {
		db, err := s.openDB(r.Host, r.Port)
		if err != nil {
			s.logger.Warn("连接从库失败", "host", r.Host, "port", r.Port, "error", err)
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		err = db.PingContext(ctx)
		cancel()
		if err != nil {
			s.logger.Warn("从库不可用", "host", r.Host, "port", r.Port, "error", err)
			db.Close()
			continue
		}
		lag := replicaSecondsBehind(db)
		limit := time.Duration(s.cfg.MaxReplicaLagSec) * time.Second
		if limit <= 0 {
			limit = 60 * time.Second
		}
		if lag > limit {
			s.logger.Warn("从库延迟超阈值，跳过", "host", r.Host, "lag", lag, "limit", limit)
			db.Close()
			continue
		}
		if bestLag < 0 || lag < bestLag {
			if best != nil {
				best.Close()
			}
			best, bestLag = db, lag
		} else {
			db.Close()
		}
	}
	return best, bestLag
}

func (s *MySQL) openDB(host string, port int) (*sql.DB, error) {
	mc := mysqldrv.NewConfig()
	mc.User = s.cfg.User
	mc.Passwd = s.cfg.Password
	mc.Net = "tcp"
	mc.Addr = fmt.Sprintf("%s:%d", host, port)
	mc.DBName = s.cfg.Database
	mc.ParseTime = true
	mc.Loc = s.loc
	mc.InterpolateParams = false
	mc.Timeout = 10 * time.Second
	mc.Params = map[string]string{
		"charset":   "utf8mb4",
		"time_zone": "'" + sessionOffset(s.loc) + "'",
	}
	for k, v := range s.cfg.Params {
		mc.Params[k] = v
	}
	db, err := sql.Open("mysql", mc.FormatDSN())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(2)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(30 * time.Minute)
	return db, nil
}

// reader 返回数据读取连接（从库优先）。
func (s *MySQL) reader() *sql.DB {
	if s.readDB != nil {
		return s.readDB
	}
	return s.db
}

// replicaSecondsBehind 读取 SHOW REPLICA STATUS 的延迟；非从库返回 0。
func replicaSecondsBehind(db *sql.DB) time.Duration {
	for _, q := range []string{"SHOW REPLICA STATUS", "SHOW SLAVE STATUS"} {
		rows, err := db.Query(q)
		if err != nil {
			continue
		}
		cols, err := rows.Columns()
		if err != nil {
			rows.Close()
			return 0
		}
		idx := -1
		for i, c := range cols {
			if c == "Seconds_Behind_Source" || c == "Seconds_Behind_Master" {
				idx = i
				break
			}
		}
		if idx < 0 || !rows.Next() {
			rows.Close()
			return 0
		}
		dest := make([]sql.NullString, len(cols))
		ptrs := make([]any, len(cols))
		for i := range dest {
			ptrs[i] = &dest[i]
		}
		scanErr := rows.Scan(ptrs...)
		rows.Close()
		if scanErr != nil || !dest[idx].Valid {
			return 0
		}
		sec, _ := strconv.Atoi(dest[idx].String)
		return time.Duration(sec) * time.Second
	}
	return 0
}

// sessionOffset 返回固定偏移（如 +08:00），用于把会话时区对齐到业务时区。
// 对无夏令时的分区时区（如 Asia/Shanghai）安全。
func sessionOffset(loc *time.Location) string {
	_, offset := time.Date(2020, 1, 1, 0, 0, 0, 0, loc).Zone()
	sign := "+"
	if offset < 0 {
		sign = "-"
		offset = -offset
	}
	return fmt.Sprintf("%s%02d:%02d", sign, offset/3600, (offset%3600)/60)
}

// Name 返回配置中的 source key。
func (s *MySQL) Name() string { return s.name }

// Ping 探测连通性。
func (s *MySQL) Ping(ctx context.Context) error {
	return infra.Retry(ctx, 3, 500*time.Millisecond, func(ctx context.Context) error {
		return s.db.PingContext(ctx)
	})
}

// Close 关闭主库与从库连接池。
func (s *MySQL) Close() error {
	err := s.db.Close()
	if s.readDB != nil && s.readDB != s.db {
		if rerr := s.readDB.Close(); rerr != nil && err == nil {
			err = rerr
		}
	}
	return err
}

// Columns 读取列元数据（按源顺序）。
func (s *MySQL) Columns(ctx context.Context, t *config.TableConfig) ([]ColumnMeta, error) {
	const q = `SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLUMN_KEY, ORDINAL_POSITION
FROM information_schema.COLUMNS
WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
ORDER BY ORDINAL_POSITION`
	rows, err := s.reader().QueryContext(ctx, q, s.cfg.Database, t.Table)
	if err != nil {
		return nil, fmt.Errorf("读取表 %s 的列信息失败: %w", t.Table, err)
	}
	defer rows.Close()

	var out []ColumnMeta
	for rows.Next() {
		var name, colType, nullable, key string
		var ordinal int
		if err := rows.Scan(&name, &colType, &nullable, &key, &ordinal); err != nil {
			return nil, fmt.Errorf("解析表 %s 的列信息失败: %w", t.Table, err)
		}
		out = append(out, ColumnMeta{
			Name:     name,
			DBType:   colType,
			Nullable: strings.EqualFold(nullable, "YES"),
			Unsigned: strings.Contains(strings.ToLower(colType), "unsigned"),
			IsPK:     strings.EqualFold(key, "PRI"),
			Ordinal:  ordinal,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("读取表 %s 的列信息失败: %w", t.Table, err)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("表 %s.%s 不存在或没有列", s.cfg.Database, t.Table)
	}
	return out, nil
}

// AvgRowBytes 返回表平均行长（information_schema 的 AVG_ROW_LENGTH），用于 plan 估算。
func (s *MySQL) AvgRowBytes(ctx context.Context, t *config.TableConfig) (int64, error) {
	const q = `SELECT IFNULL(AVG_ROW_LENGTH, 0) FROM information_schema.TABLES
WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?`
	var v int64
	if err := s.reader().QueryRowContext(ctx, q, s.cfg.Database, t.Table).Scan(&v); err != nil {
		return 0, fmt.Errorf("读取表 %s 的平均行长失败: %w", t.Table, err)
	}
	return v, nil
}

// CanDelete 探测归档账号是否拥有 DELETE 权限（purge 闸门 4 要求为 false）。
func (s *MySQL) CanDelete(ctx context.Context, t *config.TableConfig) (bool, error) {
	q := "DELETE FROM " + tableRef(s.cfg.Database, t.Table) + " WHERE 1=0"
	if _, err := s.db.ExecContext(ctx, q); err == nil {
		return true, nil
	} else {
		var me *mysqldrv.MySQLError
		if errors.As(err, &me) && (me.Number == 1142 || me.Number == 1143) {
			return false, nil
		}
		return false, fmt.Errorf("DELETE 权限探测失败: %w", err)
	}
}

// Count 返回窗口内行数。
func (s *MySQL) Count(ctx context.Context, t *config.TableConfig, w partition.Window) (int64, error) {
	where, args := s.windowWhere(t, w)
	q := "SELECT COUNT(*) FROM " + tableRef(s.cfg.Database, t.Table) + " WHERE " + where
	var n int64
	if err := s.reader().QueryRowContext(ctx, q, args...).Scan(&n); err != nil {
		return 0, fmt.Errorf("统计表 %s 窗口 %s 行数失败: %w", t.Table, w.Label(), err)
	}
	return n, nil
}

// TimeBounds 返回窗口内时间列的 min/max。
func (s *MySQL) TimeBounds(ctx context.Context, t *config.TableConfig, w partition.Window) (time.Time, time.Time, error) {
	where, args := s.windowWhere(t, w)
	col := quoteIdent(t.Partition.TimeColumn)
	q := fmt.Sprintf("SELECT MIN(%s), MAX(%s) FROM %s WHERE %s", col, col, tableRef(s.cfg.Database, t.Table), where)
	var minT, maxT sql.NullTime
	if err := s.reader().QueryRowContext(ctx, q, args...).Scan(&minT, &maxT); err != nil {
		return time.Time{}, time.Time{}, fmt.Errorf("读取表 %s 时间边界失败: %w", t.Table, err)
	}
	if !minT.Valid || !maxT.Valid {
		return time.Time{}, time.Time{}, nil
	}
	return minT.Time.In(s.loc), maxT.Time.In(s.loc), nil
}

// NullCounts 返回窗口内每列 null 数。
func (s *MySQL) NullCounts(ctx context.Context, t *config.TableConfig, w partition.Window, cols []string) (map[string]int64, error) {
	if len(cols) == 0 {
		return map[string]int64{}, nil
	}
	exprs := make([]string, len(cols))
	for i, c := range cols {
		exprs[i] = fmt.Sprintf("SUM(%s IS NULL)", quoteIdent(c))
	}
	where, args := s.windowWhere(t, w)
	q := fmt.Sprintf("SELECT %s FROM %s WHERE %s", strings.Join(exprs, ", "), tableRef(s.cfg.Database, t.Table), where)
	vals := make([]sql.NullInt64, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if err := s.reader().QueryRowContext(ctx, q, args...).Scan(ptrs...); err != nil {
		return nil, fmt.Errorf("统计表 %s 各列 null 数失败: %w", t.Table, err)
	}
	out := make(map[string]int64, len(cols))
	for i, c := range cols {
		if vals[i].Valid {
			out[c] = vals[i].Int64
		}
	}
	return out, nil
}

// CheckIndex 用 EXPLAIN 判断窗口查询是否会全表扫描。
func (s *MySQL) CheckIndex(ctx context.Context, t *config.TableConfig, w partition.Window) error {
	keys := t.Cursor.KeyColumns
	if len(keys) == 0 {
		return errors.New("cursor.key_columns 为空")
	}
	col := quoteIdent(t.Partition.TimeColumn)
	var b strings.Builder
	b.WriteString("SELECT * FROM ")
	b.WriteString(tableRef(s.cfg.Database, t.Table))
	b.WriteString(" WHERE ")
	b.WriteString(col)
	b.WriteString(" >= ? AND ")
	b.WriteString(col)
	b.WriteString(" < ?")
	args := []any{w.StartSQL(), w.EndSQL()}
	if t.Where != "" {
		b.WriteString(" AND (")
		b.WriteString(t.Where)
		b.WriteString(")")
	}
	if len(keys) == 1 {
		b.WriteString(" AND ")
		b.WriteString(quoteIdent(keys[0]))
		b.WriteString(" >= ?")
		args = append(args, int64(0))
	} else {
		b.WriteString(" AND (")
		b.WriteString(quoteIdent(keys[0]))
		b.WriteString(", ")
		b.WriteString(quoteIdent(keys[1]))
		b.WriteString(") >= (?, ?)")
		args = append(args, int64(0), int64(0))
	}
	b.WriteString(" ORDER BY ")
	for i, k := range keys {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(quoteIdent(k))
	}
	b.WriteString(" LIMIT 1")
	return s.explain(ctx, t, b.String(), args)
}

func (s *MySQL) explain(ctx context.Context, t *config.TableConfig, q string, args []any) error {
	rows, err := s.reader().QueryContext(ctx, "EXPLAIN "+q, args...)
	if err != nil {
		return fmt.Errorf("EXPLAIN 表 %s 失败: %w", t.Table, err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return fmt.Errorf("读取 EXPLAIN 列名失败: %w", err)
	}
	typeIdx := -1
	for i, c := range cols {
		if strings.EqualFold(c, "type") {
			typeIdx = i
			break
		}
	}
	if typeIdx < 0 {
		return fmt.Errorf("EXPLAIN 输出缺少 type 列（实际列：%v）", cols)
	}
	fullScan := false
	for rows.Next() {
		dest := make([]sql.NullString, len(cols))
		ptrs := make([]any, len(cols))
		for i := range dest {
			ptrs[i] = &dest[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return fmt.Errorf("解析 EXPLAIN 结果失败: %w", err)
		}
		if strings.EqualFold(dest[typeIdx].String, "ALL") {
			fullScan = true
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("读取 EXPLAIN 结果失败: %w", err)
	}
	if !fullScan {
		return nil
	}
	if s.cfg.AllowFullScan {
		s.logger.Warn("窗口查询将全表扫描（allow_full_scan=true，继续执行）",
			"source", s.name, "table", t.Table, "time_column", t.Partition.TimeColumn)
		return nil
	}
	return fmt.Errorf("%w：表 %s 的时间列 %s 没有可用索引，请加索引或设置 sources.%s.allow_full_scan: true",
		ErrFullScan, t.Table, t.Partition.TimeColumn, s.name)
}

// Extract 按 keyset 分页拉取窗口数据。
func (s *MySQL) Extract(ctx context.Context, t *config.TableConfig, w partition.Window,
	resume *infra.Checkpoint, emit func(batch Batch) error) error {
	metas, err := s.Columns(ctx, t)
	if err != nil {
		return err
	}
	cols, err := OutputColumns(metas, t)
	if err != nil {
		return err
	}
	keyMetas, err := resolveKeyMetas(metas, t.Cursor.KeyColumns)
	if err != nil {
		return err
	}
	var cursor []any
	if resume != nil && len(resume.LastKeyRaw) == len(keyMetas) {
		cursor = make([]any, len(keyMetas))
		for i, meta := range keyMetas {
			v, convErr := bindRawValue(meta, resume.LastKeyRaw[i], s.loc)
			if convErr != nil {
				return fmt.Errorf("断点游标第 %d 列无法解析: %w", i+1, convErr)
			}
			cursor[i] = v
		}
		s.logger.Info("从断点继续", "table", t.Name, "month", w.Label(), "last_key", resume.LastKeyRaw)
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		q, args := s.selectSQL(t, w, cols, keyMetas, cursor)
		rows, err := s.reader().QueryContext(ctx, q, args...)
		if err != nil {
			return fmt.Errorf("查询表 %s 窗口 %s 失败: %w", t.Table, w.Label(), err)
		}
		batch, lastRow, err := scanBatch(rows, cols, s.loc, config.BoolOr(t.Columns.UnsignedAsString, true), t.Columns.ZeroDateAsNull)
		closeErr := rows.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return fmt.Errorf("关闭结果集失败: %w", closeErr)
		}
		if len(batch.Rows) == 0 {
			return nil
		}
		if err := emit(batch); err != nil {
			return err
		}
		if len(batch.Rows) < s.batchRows {
			return nil
		}
		cursor = pickKeys(lastRow, cols, keyMetas)
	}
}

func (s *MySQL) windowWhere(t *config.TableConfig, w partition.Window) (string, []any) {
	col := quoteIdent(t.Partition.TimeColumn)
	where := col + " >= ? AND " + col + " < ?"
	args := []any{w.StartSQL(), w.EndSQL()}
	if t.Where != "" {
		where += " AND (" + t.Where + ")"
	}
	if len(s.bound) > 0 && len(t.Cursor.KeyColumns) > 0 {
		where += " AND " + quoteIdent(t.Cursor.KeyColumns[0]) + " <= ?"
		args = append(args, s.bound[0])
	}
	return where, args
}

// WithBound 返回固定主键上界的副本，用于导出/校验同一快照。
func (s *MySQL) WithBound(upper []string) Source {
	cp := *s
	cp.bound = append([]string(nil), upper...)
	return &cp
}

// MaxKey 返回窗口内主键的最大值（字符串形式），空窗口返回 nil。
func (s *MySQL) MaxKey(ctx context.Context, t *config.TableConfig, w partition.Window) ([]string, error) {
	if len(t.Cursor.KeyColumns) == 0 {
		return nil, nil
	}
	col := quoteIdent(t.Partition.TimeColumn)
	key := quoteIdent(t.Cursor.KeyColumns[0])
	q := "SELECT MAX(" + key + ") FROM " + tableRef(s.cfg.Database, t.Table) +
		" WHERE " + col + " >= ? AND " + col + " < ?"
	args := []any{w.StartSQL(), w.EndSQL()}
	if t.Where != "" {
		q += " AND (" + t.Where + ")"
	}
	var raw []byte
	if err := s.reader().QueryRowContext(ctx, q, args...).Scan(&raw); err != nil {
		return nil, fmt.Errorf("读取表 %s 的主键上界失败: %w", t.Table, err)
	}
	if raw == nil {
		return nil, nil
	}
	return []string{string(raw)}, nil
}

func (s *MySQL) selectSQL(t *config.TableConfig, w partition.Window, cols []ColumnMeta,
	keys []ColumnMeta, cursor []any) (string, []any) {
	var b strings.Builder
	b.WriteString("SELECT ")
	for i, c := range cols {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(quoteIdent(c.Name))
	}
	b.WriteString(" FROM ")
	b.WriteString(tableRef(s.cfg.Database, t.Table))
	where, args := s.windowWhere(t, w)
	b.WriteString(" WHERE ")
	b.WriteString(where)
	if len(cursor) > 0 {
		if len(keys) == 1 {
			b.WriteString(" AND ")
			b.WriteString(quoteIdent(keys[0].Name))
			b.WriteString(" > ?")
			args = append(args, cursor[0])
		} else {
			b.WriteString(" AND (")
			b.WriteString(quoteIdent(keys[0].Name))
			b.WriteString(", ")
			b.WriteString(quoteIdent(keys[1].Name))
			b.WriteString(") > (?, ?)")
			args = append(args, cursor[0], cursor[1])
		}
	}
	b.WriteString(" ORDER BY ")
	for i, k := range keys {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(quoteIdent(k.Name))
	}
	b.WriteString(" LIMIT ?")
	args = append(args, s.batchRows)
	return b.String(), args
}

// OutputColumns 按 columns.include/exclude 过滤列，并校验 key 列必须保留。
func OutputColumns(metas []ColumnMeta, t *config.TableConfig) ([]ColumnMeta, error) {
	include := make(map[string]bool, len(t.Columns.Include))
	for _, c := range t.Columns.Include {
		include[c] = true
	}
	exclude := make(map[string]bool, len(t.Columns.Exclude))
	for _, c := range t.Columns.Exclude {
		exclude[c] = true
	}
	byName := make(map[string]ColumnMeta, len(metas))
	for _, m := range metas {
		byName[m.Name] = m
	}
	for _, c := range t.Columns.Include {
		if _, ok := byName[c]; !ok {
			return nil, fmt.Errorf("columns.include 中的 %q 在表 %s 中不存在", c, t.Table)
		}
	}
	for _, k := range t.Cursor.KeyColumns {
		if len(include) > 0 && !include[k] {
			return nil, fmt.Errorf("key 列 %q 必须包含在 columns.include 中", k)
		}
		if exclude[k] {
			return nil, fmt.Errorf("key 列 %q 不能出现在 columns.exclude 中", k)
		}
	}
	var out []ColumnMeta
	for _, m := range metas {
		if len(include) > 0 && !include[m.Name] {
			continue
		}
		if exclude[m.Name] {
			continue
		}
		out = append(out, m)
	}
	if len(out) == 0 {
		return nil, errors.New("没有可导出的列（检查 columns.include/exclude）")
	}
	return out, nil
}

func resolveKeyMetas(metas []ColumnMeta, keys []string) ([]ColumnMeta, error) {
	byName := make(map[string]ColumnMeta, len(metas))
	for _, m := range metas {
		byName[m.Name] = m
	}
	out := make([]ColumnMeta, len(keys))
	for i, k := range keys {
		m, ok := byName[k]
		if !ok {
			return nil, fmt.Errorf("cursor.key_columns 中的 %q 在源表中不存在", k)
		}
		out[i] = m
	}
	return out, nil
}

func quoteIdent(s string) string {
	return "`" + strings.ReplaceAll(s, "`", "``") + "`"
}

func tableRef(db, table string) string {
	return quoteIdent(db) + "." + quoteIdent(table)
}

// SampleRows 按主键集合取源端行，供 checksum 档位抽样比对。
// keys 的每个元素按 keyCols 顺序排列，元素为游标的原始字符串表示。
func (s *MySQL) SampleRows(ctx context.Context, t *config.TableConfig, w partition.Window,
	keyCols []string, keys [][]string) ([]SampleRow, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	metas, err := s.Columns(ctx, t)
	if err != nil {
		return nil, err
	}
	cols, err := OutputColumns(metas, t)
	if err != nil {
		return nil, err
	}
	keyMetas, err := resolveKeyMetas(metas, keyCols)
	if err != nil {
		return nil, err
	}
	const chunk = 500
	var out []SampleRow
	for start := 0; start < len(keys); start += chunk {
		end := start + chunk
		if end > len(keys) {
			end = len(keys)
		}
		q, args, err := s.sampleSQL(t, w, cols, keyMetas, keys[start:end])
		if err != nil {
			return nil, err
		}
		rows, err := s.reader().QueryContext(ctx, q, args...)
		if err != nil {
			return nil, fmt.Errorf("抽样查询失败: %w", err)
		}
		batch, _, scanErr := scanBatch(rows, cols, s.loc, config.BoolOr(t.Columns.UnsignedAsString, true), t.Columns.ZeroDateAsNull)
		closeErr := rows.Close()
		if scanErr != nil {
			return nil, scanErr
		}
		if closeErr != nil {
			return nil, closeErr
		}
		for _, r := range batch.Rows {
			out = append(out, SampleRow{Columns: batch.Columns, Values: r})
		}
	}
	return out, nil
}

func (s *MySQL) sampleSQL(t *config.TableConfig, w partition.Window, cols []ColumnMeta,
	keys []ColumnMeta, keyValues [][]string) (string, []any, error) {
	var b strings.Builder
	b.WriteString("SELECT ")
	for i, c := range cols {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(quoteIdent(c.Name))
	}
	b.WriteString(" FROM ")
	b.WriteString(tableRef(s.cfg.Database, t.Table))
	where, args := s.windowWhere(t, w)
	b.WriteString(" WHERE ")
	b.WriteString(where)

	if len(keys) == 1 {
		b.WriteString(" AND ")
		b.WriteString(quoteIdent(keys[0].Name))
		b.WriteString(" IN (")
		for i := range keyValues {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString("?")
		}
		b.WriteString(")")
		for _, kv := range keyValues {
			if len(kv) != 1 {
				return "", nil, fmt.Errorf("主键样本列数不匹配")
			}
			v, err := bindRawValue(keys[0], kv[0], s.loc)
			if err != nil {
				return "", nil, err
			}
			args = append(args, v)
		}
	} else {
		b.WriteString(" AND (")
		b.WriteString(quoteIdent(keys[0].Name))
		b.WriteString(", ")
		b.WriteString(quoteIdent(keys[1].Name))
		b.WriteString(") IN (")
		for i := range keyValues {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString("(?, ?)")
		}
		b.WriteString(")")
		for _, kv := range keyValues {
			if len(kv) != 2 {
				return "", nil, fmt.Errorf("主键样本列数不匹配")
			}
			v1, err := bindRawValue(keys[0], kv[0], s.loc)
			if err != nil {
				return "", nil, err
			}
			v2, err := bindRawValue(keys[1], kv[1], s.loc)
			if err != nil {
				return "", nil, err
			}
			args = append(args, v1, v2)
		}
	}
	return b.String(), args, nil
}

// ReplicaLag 返回从库延迟。当前连接不是从库时返回 0。
func (s *MySQL) ReplicaLag(ctx context.Context) (time.Duration, error) {
	for _, q := range []string{"SHOW REPLICA STATUS", "SHOW SLAVE STATUS"} {
		rows, err := s.reader().QueryContext(ctx, q)
		if err != nil {
			continue
		}
		cols, err := rows.Columns()
		if err != nil {
			rows.Close()
			continue
		}
		idx := -1
		for i, c := range cols {
			if c == "Seconds_Behind_Source" || c == "Seconds_Behind_Master" {
				idx = i
				break
			}
		}
		if idx < 0 || !rows.Next() {
			rows.Close()
			return 0, nil
		}
		dest := make([]sql.NullString, len(cols))
		ptrs := make([]any, len(cols))
		for i := range dest {
			ptrs[i] = &dest[i]
		}
		scanErr := rows.Scan(ptrs...)
		rows.Close()
		if scanErr != nil {
			return 0, fmt.Errorf("解析复制状态失败: %w", scanErr)
		}
		if !dest[idx].Valid {
			return 0, nil
		}
		sec, err := strconv.Atoi(dest[idx].String)
		if err != nil {
			return 0, nil
		}
		return time.Duration(sec) * time.Second, nil
	}
	return 0, nil
}

// EarliestMonth 返回表内时间列的最早月份（YYYY-MM）。
func (s *MySQL) EarliestMonth(ctx context.Context, t *config.TableConfig) (string, error) {
	q := "SELECT MIN(" + quoteIdent(t.Partition.TimeColumn) + ") FROM " + tableRef(s.cfg.Database, t.Table)
	var nt sql.NullTime
	if err := s.reader().QueryRowContext(ctx, q).Scan(&nt); err != nil {
		return "", fmt.Errorf("查询表 %s 最早时间失败: %w", t.Table, err)
	}
	if !nt.Valid {
		return "", nil
	}
	return nt.Time.In(s.loc).Format("2006-01"), nil
}
