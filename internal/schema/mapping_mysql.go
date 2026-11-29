package schema

import (
	"fmt"
	"strings"
)

// Options 控制 MySQL 列映射的可选项。
type Options struct {
	AllOptional      bool
	UnsignedAsString bool
}

// FieldFor 根据 MySQL 列元数据生成 Parquet 字段映射。
// 返回 skipped=true 表示该列无法归档，调用方应打 WARN 并跳过（如 GEOMETRY）。
func FieldFor(name, dbType string, nullable, unsigned bool, ordinal int, opt Options) (Field, bool, error) {
	base := baseType(dbType)
	f := Field{Name: name, DBType: dbType, Ordinal: ordinal}

	var forcedOptional bool
	switch base {
	case "tinyint", "smallint", "mediumint", "int", "integer":
		if unsigned {
			f.ParquetType = TypeInt64
		} else {
			f.ParquetType = TypeInt32
		}
	case "bigint":
		if unsigned && opt.UnsignedAsString {
			f.ParquetType = TypeString
			forcedOptional = true
		} else {
			f.ParquetType = TypeInt64
		}
	case "decimal", "numeric":
		f.ParquetType = TypeString
		forcedOptional = true
	case "float":
		f.ParquetType = TypeFloat
	case "double", "real":
		f.ParquetType = TypeDouble
	case "date":
		f.ParquetType = TypeDate
	case "datetime", "timestamp":
		f.ParquetType = TypeTimestamp
	case "time":
		f.ParquetType = TypeString
		forcedOptional = true
	case "year":
		f.ParquetType = TypeInt32
	case "char", "varchar", "tinytext", "text", "mediumtext", "longtext",
		"enum", "set", "json":
		f.ParquetType = TypeString
		forcedOptional = true
	case "binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob":
		f.ParquetType = TypeByteArray
		forcedOptional = true
	case "bit":
		f.ParquetType = TypeInt64
	case "geometry", "point", "linestring", "polygon", "multipoint",
		"multilinestring", "multipolygon", "geometrycollection":
		return Field{}, true, nil
	default:
		return Field{}, false, fmt.Errorf("列 %s 的类型 %q 暂不支持归档", name, dbType)
	}

	f.Nullable = nullable || forcedOptional || opt.AllOptional
	return f, false, nil
}

// baseType 把 "int(11) unsigned zerofill" 归一化为 "int"。
func baseType(dbType string) string {
	s := strings.ToLower(strings.TrimSpace(dbType))
	if i := strings.IndexByte(s, '('); i >= 0 {
		s = s[:i]
	}
	s = strings.ReplaceAll(s, " unsigned", "")
	s = strings.ReplaceAll(s, " zerofill", "")
	return strings.TrimSpace(s)
}
