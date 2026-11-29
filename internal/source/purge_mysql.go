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
	"duckdb-archive/internal/partition"
)

// MySQLPurger 使用清理专用账号执行分批 DELETE。
type MySQLPurger struct {
	name   string
	cfg    config.SourceConfig
	acct   config.PurgeAccount
	db     *sql.DB
	loc    *time.Location
	logger *slog.Logger
}

// NewMySQLPurger 创建清理连接。
func NewMySQLPurger(name string, cfg config.SourceConfig, loc *time.Location, logger *slog.Logger) (*MySQLPurger, error) {
	if cfg.Purge == nil || !cfg.Purge.Enabled {
		return nil, fmt.Errorf("source %s 未启用 purge 账号（sources.%s.purge.enabled）", name, name)
	}
	// host/port/user 留空时复用归档账号（单账号部署）。
	acct := cfg.Purge.Resolve(cfg)
	mc := mysqldrv.NewConfig()
	mc.User = acct.User
	mc.Passwd = acct.Password
	mc.Net = "tcp"
	mc.Addr = fmt.Sprintf("%s:%d", acct.Host, acct.Port)
	mc.DBName = cfg.Database
	mc.ParseTime = true
	mc.Loc = loc
	mc.InterpolateParams = false
	mc.Timeout = 10 * time.Second
	mc.Params = map[string]string{
		"charset":   "utf8mb4",
		"time_zone": "'" + sessionOffset(loc) + "'",
	}
	db, err := sql.Open("mysql", mc.FormatDSN())
	if err != nil {
		return nil, fmt.Errorf("打开清理连接失败: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetConnMaxLifetime(30 * time.Minute)
	return &MySQLPurger{name: name, cfg: cfg, acct: acct, db: db, loc: loc, logger: logger}, nil
}

// Ping 探测清理账号连通性。
func (p *MySQLPurger) Ping(ctx context.Context) error { return p.db.PingContext(ctx) }

// Close 关闭连接。
func (p *MySQLPurger) Close() error { return p.db.Close() }

// DeletePlan 返回本批待删主键。
func (p *MySQLPurger) DeletePlan(ctx context.Context, t *config.TableConfig, w partition.Window,
	where string, afterKey string, limit int) ([]string, error) {
	key := t.Cursor.KeyColumns[0]
	var b strings.Builder
	b.WriteString("SELECT ")
	b.WriteString(quoteIdent(key))
	b.WriteString(" FROM ")
	b.WriteString(tableRef(p.cfg.Database, t.Table))
	b.WriteString(" WHERE ")
	b.WriteString(quoteIdent(t.Partition.TimeColumn))
	b.WriteString(" >= ? AND ")
	b.WriteString(quoteIdent(t.Partition.TimeColumn))
	b.WriteString(" < ?")
	args := []any{w.StartSQL(), w.EndSQL()}
	if where != "" {
		b.WriteString(" AND (")
		b.WriteString(where)
		b.WriteString(")")
	}
	if afterKey != "" {
		b.WriteString(" AND ")
		b.WriteString(quoteIdent(key))
		b.WriteString(" > ?")
		v, err := parsePurgeKey(t.Cursor.KeyColumns, afterKey)
		if err != nil {
			return nil, err
		}
		args = append(args, v)
	}
	b.WriteString(" ORDER BY ")
	b.WriteString(quoteIdent(key))
	b.WriteString(" LIMIT ?")
	args = append(args, limit)

	rows, err := p.db.QueryContext(ctx, b.String(), args...)
	if err != nil {
		return nil, fmt.Errorf("查询待删主键失败: %w", err)
	}
	defer rows.Close()
	var keys []string
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, fmt.Errorf("读取待删主键失败: %w", err)
		}
		keys = append(keys, string(raw))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("读取待删主键失败: %w", err)
	}
	return keys, nil
}

// DeleteBatch 删除一批主键，返回实际影响行数。
func (p *MySQLPurger) DeleteBatch(ctx context.Context, t *config.TableConfig, keys []string) (int64, error) {
	if len(keys) == 0 {
		return 0, nil
	}
	key := t.Cursor.KeyColumns[0]
	var b strings.Builder
	b.WriteString("DELETE FROM ")
	b.WriteString(tableRef(p.cfg.Database, t.Table))
	b.WriteString(" WHERE ")
	b.WriteString(quoteIdent(key))
	b.WriteString(" IN (")
	args := make([]any, 0, len(keys))
	for i, k := range keys {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString("?")
		v, err := parsePurgeKey(t.Cursor.KeyColumns, k)
		if err != nil {
			return 0, err
		}
		args = append(args, v)
	}
	b.WriteString(")")
	res, err := p.db.ExecContext(ctx, b.String(), args...)
	if err != nil {
		return 0, fmt.Errorf("批量删除失败: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("读取删除行数失败: %w", err)
	}
	return n, nil
}

// RecoveredKey 返回已删除区间后的起点；当前实现不支持中途恢复，返回空串。
func (p *MySQLPurger) RecoveredKey(ctx context.Context, t *config.TableConfig, w partition.Window) (string, error) {
	return "", nil
}

// ReplicaLag 返回清理连接的复制延迟。
func (p *MySQLPurger) ReplicaLag(ctx context.Context) (time.Duration, error) {
	for _, q := range []string{"SHOW REPLICA STATUS", "SHOW SLAVE STATUS"} {
		rows, err := p.db.QueryContext(ctx, q)
		if err != nil {
			continue
		}
		cols, err := rows.Columns()
		if err != nil {
			rows.Close()
			return 0, nil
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
		err = rows.Scan(ptrs...)
		rows.Close()
		if err != nil {
			return 0, nil
		}
		if !dest[idx].Valid {
			return 0, nil
		}
		sec, _ := strconv.Atoi(dest[idx].String)
		return time.Duration(sec) * time.Second, nil
	}
	return 0, nil
}

func parsePurgeKey(keyCols []string, raw string) (any, error) {
	if len(keyCols) != 1 {
		return nil, errors.New("purge 只支持单列主键")
	}
	return raw, nil
}
