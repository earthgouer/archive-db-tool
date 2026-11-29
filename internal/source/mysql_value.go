package source

import (
	"database/sql"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

var dateTimeLayouts = []string{
	"2006-01-02 15:04:05.999999",
	"2006-01-02 15:04:05",
}

// parseDateTime 兼容两种来源：
//  1. 驱动在 parseTime=true 时把 DATETIME 格式化成带偏移量的 RFC3339；
//  2. 文本协议返回的墙钟字符串。
func parseDateTime(s string, loc *time.Location) (time.Time, error) {
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t, nil
	}
	for _, layout := range dateTimeLayouts {
		if t, err := time.ParseInLocation(layout, s, loc); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("不支持的 datetime 格式")
}

// scanBatch 把结果集读成 Batch。RawBytes 在下一次 Next 后失效，因此立即转成稳定值。
func scanBatch(rows *sql.Rows, cols []ColumnMeta, loc *time.Location, unsignedAsString, zeroAsNull bool) (Batch, []any, error) {
	raw := make([]sql.RawBytes, len(cols))
	ptrs := make([]any, len(cols))
	for i := range raw {
		ptrs[i] = &raw[i]
	}
	names := make([]string, len(cols))
	for i, c := range cols {
		names[i] = c.Name
	}
	batch := Batch{Columns: names}
	var lastRow []any
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return batch, nil, fmt.Errorf("扫描行失败: %w", err)
		}
		row := make([]any, len(cols))
		for i, meta := range cols {
			if raw[i] == nil {
				continue
			}
			v, err := convertValueOpt(raw[i], meta, loc, unsignedAsString, zeroAsNull)
			if err != nil {
				return batch, nil, err
			}
			row[i] = v
			batch.Bytes += estimateSize(v)
		}
		batch.Rows = append(batch.Rows, row)
		lastRow = row
	}
	if err := rows.Err(); err != nil {
		return batch, nil, fmt.Errorf("读取结果集失败: %w", err)
	}
	return batch, lastRow, nil
}

func estimateSize(v any) int64 {
	switch x := v.(type) {
	case string:
		return int64(len(x))
	case []byte:
		return int64(len(x))
	default:
		return 8
	}
}

// convertValue 按 MySQL 列类型把文本值转成 Go 值（零日期按错误处理）。
func convertValue(raw []byte, meta ColumnMeta, loc *time.Location, unsignedAsString bool) (any, error) {
	return convertValueOpt(raw, meta, loc, unsignedAsString, false)
}

func convertValueOpt(raw []byte, meta ColumnMeta, loc *time.Location, unsignedAsString, zeroAsNull bool) (any, error) {
	s := string(raw)
	if zeroAsNull && strings.HasPrefix(s, "0000-00-00") {
		return nil, nil
	}
	switch mysqlBaseType(meta.DBType) {
	case "tinyint", "smallint", "mediumint", "int", "integer":
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("列 %s 的值 %q 不是整数: %w", meta.Name, s, err)
		}
		return n, nil
	case "bigint":
		if meta.Unsigned && unsignedAsString {
			return s, nil
		}
		if meta.Unsigned {
			u, err := strconv.ParseUint(s, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("列 %s 的值 %q 不是无符号整数: %w", meta.Name, s, err)
			}
			if u > math.MaxInt64 {
				return nil, fmt.Errorf("列 %s 的值 %s 超出 int64，请保持 columns.unsigned_as_string: true", meta.Name, s)
			}
			return int64(u), nil
		}
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("列 %s 的值 %q 不是整数: %w", meta.Name, s, err)
		}
		return n, nil
	case "decimal", "numeric":
		return s, nil
	case "float", "double", "real":
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return nil, fmt.Errorf("列 %s 的值 %q 不是浮点数: %w", meta.Name, s, err)
		}
		return f, nil
	case "date":
		t, err := time.ParseInLocation("2006-01-02", s, loc)
		if err != nil {
			return nil, fmt.Errorf("列 %s 的日期值 %q 无法解析（不支持零日期）: %w", meta.Name, s, err)
		}
		// DATE 是日历日期，天数必须按 UTC 的同一日历日计算，不能受时区偏移影响。
		days := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC).Unix() / 86400
		return int32(days), nil
	case "datetime", "timestamp":
		t, err := parseDateTime(s, loc)
		if err != nil {
			return nil, fmt.Errorf("列 %s 的时间值 %q 无法解析（不支持零日期）: %w", meta.Name, s, err)
		}
		return t, nil
	case "time":
		return s, nil
	case "year":
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("列 %s 的 YEAR 值 %q 无法解析: %w", meta.Name, s, err)
		}
		return n, nil
	case "bit":
		var n int64
		b := raw
		for _, c := range b {
			n = n<<8 | int64(c)
		}
		return n, nil
	case "binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob":
		// RawBytes 会被复用，必须拷贝。
		out := make([]byte, len(raw))
		copy(out, raw)
		return out, nil
	case "char", "varchar", "tinytext", "text", "mediumtext", "longtext",
		"enum", "set", "json":
		return s, nil
	default:
		return nil, fmt.Errorf("列 %s 的类型 %q 暂不支持归档", meta.Name, meta.DBType)
	}
}

// bindRawValue 把断点里的字符串游标按列类型还原成查询参数。
func bindRawValue(meta ColumnMeta, raw string, loc *time.Location) (any, error) {
	switch mysqlBaseType(meta.DBType) {
	case "tinyint", "smallint", "mediumint", "int", "integer", "bigint", "year":
		return strconv.ParseInt(raw, 10, 64)
	case "float", "double", "real":
		return strconv.ParseFloat(raw, 64)
	case "date", "datetime", "timestamp", "time":
		return raw, nil
	case "binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob":
		return []byte(raw), nil
	default:
		return raw, nil
	}
}

// pickKeys 从一行中按 key 列名取出游标值。
func pickKeys(row []any, cols []ColumnMeta, keys []ColumnMeta) []any {
	pos := make(map[string]int, len(cols))
	for i, c := range cols {
		pos[c.Name] = i
	}
	out := make([]any, len(keys))
	for i, k := range keys {
		if p, ok := pos[k.Name]; ok {
			out[i] = row[p]
		}
	}
	return out
}

// rawKeys 用于把游标值序列化成断点里的原始字符串。
func rawKeyStrings(row []any, cols []ColumnMeta, keys []ColumnMeta) []string {
	pos := make(map[string]int, len(cols))
	for i, c := range cols {
		pos[c.Name] = i
	}
	out := make([]string, len(keys))
	for i, k := range keys {
		p, ok := pos[k.Name]
		if !ok || row[p] == nil {
			continue
		}
		out[i] = fmt.Sprint(row[p])
	}
	return out
}

func mysqlBaseType(dbType string) string {
	s := strings.ToLower(strings.TrimSpace(dbType))
	if i := strings.IndexByte(s, '('); i >= 0 {
		s = s[:i]
	}
	s = strings.ReplaceAll(s, " unsigned", "")
	s = strings.ReplaceAll(s, " zerofill", "")
	return strings.TrimSpace(s)
}
