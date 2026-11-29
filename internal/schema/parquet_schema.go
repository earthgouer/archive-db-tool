// Package schema 负责源类型到 Parquet 类型的映射、schema 快照与值转换。
package schema

import (
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/parquet-go/parquet-go"
)

// Field 是源列到 Parquet 列的映射单元，同时序列化为 schema_vN.json。
type Field struct {
	Name        string `json:"name"`
	DBType      string `json:"db_type"`
	ParquetType string `json:"parquet_type"`
	Nullable    bool   `json:"nullable"`
	Ordinal     int    `json:"ordinal"`
}

// Parquet 物理/逻辑类型标识，写入 ParquetType 并决定 schema 与值编码。
const (
	TypeInt32     = "INT32"
	TypeInt64     = "INT64"
	TypeFloat     = "FLOAT"
	TypeDouble    = "DOUBLE"
	TypeBoolean   = "BOOLEAN"
	TypeString    = "STRING"
	TypeByteArray = "BYTE_ARRAY"
	TypeTimestamp = "INT64(TIMESTAMP_MICROS)"
	TypeDate      = "INT32(DATE)"
)

// BuildParquetSchema 把 Field 列表编译成 parquet.Schema。
// 注意：parquet.Group 是 map，列顺序会被规范化为字典序，调用方不得假设等于入参顺序。
func BuildParquetSchema(fields []Field) (*parquet.Schema, error) {
	if len(fields) == 0 {
		return nil, errors.New("字段列表为空")
	}
	group := make(parquet.Group, len(fields))
	for _, f := range fields {
		if f.Name == "" {
			return nil, fmt.Errorf("字段名为空（ordinal=%d）", f.Ordinal)
		}
		if _, dup := group[f.Name]; dup {
			return nil, fmt.Errorf("列名 %q 重复", f.Name)
		}
		n, err := nodeFor(f)
		if err != nil {
			return nil, fmt.Errorf("列 %s: %w", f.Name, err)
		}
		group[f.Name] = n
	}
	return parquet.NewSchema("row", group), nil
}

func nodeFor(f Field) (parquet.Node, error) {
	var n parquet.Node
	switch f.ParquetType {
	case TypeInt32:
		n = parquet.Int(32)
	case TypeInt64:
		n = parquet.Leaf(parquet.Int64Type)
	case TypeFloat:
		n = parquet.Leaf(parquet.FloatType)
	case TypeDouble:
		n = parquet.Leaf(parquet.DoubleType)
	case TypeBoolean:
		n = parquet.Leaf(parquet.BooleanType)
	case TypeString:
		n = parquet.String()
	case TypeByteArray:
		n = parquet.Leaf(parquet.ByteArrayType)
	case TypeTimestamp:
		n = parquet.Timestamp(parquet.Microsecond)
	case TypeDate:
		n = parquet.Date()
	default:
		return nil, fmt.Errorf("未知 Parquet 类型 %q", f.ParquetType)
	}
	if f.Nullable {
		return parquet.Optional(n), nil
	}
	return n, nil
}

// ToValue 按目标列类型把源值编码成 parquet.Value（不含 Level）。
// 调用方按 f.Nullable 决定 definition level 后再调用 .Level()。
// 这里按目标类型收敛，避免 INT32 列写入 int64 值导致类型不匹配。
func ToValue(v any, f Field) parquet.Value {
	switch f.ParquetType {
	case TypeInt32, TypeDate:
		return parquet.Int32Value(int32(asInt64(v)))
	case TypeInt64:
		return parquet.Int64Value(asInt64(v))
	case TypeTimestamp:
		if t, ok := v.(time.Time); ok {
			return parquet.Int64Value(t.UnixMicro())
		}
		return parquet.Int64Value(asInt64(v))
	case TypeFloat:
		return parquet.FloatValue(float32(asFloat64(v)))
	case TypeDouble:
		return parquet.DoubleValue(asFloat64(v))
	case TypeBoolean:
		return parquet.BooleanValue(asBool(v))
	case TypeString:
		return parquet.ValueOf(asString(v))
	case TypeByteArray:
		return parquet.ByteArrayValue(asBytes(v))
	default:
		// 兜底：转字符串，绝不 panic（铁律 2）。
		return parquet.ValueOf(asString(v))
	}
}

func asInt64(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int32:
		return int64(x)
	case int:
		return int64(x)
	case uint64:
		return int64(x)
	case float64:
		return int64(x)
	case bool:
		if x {
			return 1
		}
		return 0
	case time.Time:
		return x.UnixMicro()
	case []byte:
		n, _ := strconv.ParseInt(string(x), 10, 64)
		return n
	case string:
		n, _ := strconv.ParseInt(x, 10, 64)
		return n
	default:
		return 0
	}
}

func asFloat64(v any) float64 {
	switch x := v.(type) {
	case float64:
		return x
	case float32:
		return float64(x)
	case int64:
		return float64(x)
	case int32:
		return float64(x)
	case int:
		return float64(x)
	case []byte:
		f, _ := strconv.ParseFloat(string(x), 64)
		return f
	case string:
		f, _ := strconv.ParseFloat(x, 64)
		return f
	default:
		return 0
	}
}

func asBool(v any) bool {
	switch x := v.(type) {
	case bool:
		return x
	case int64:
		return x != 0
	case int32:
		return x != 0
	case int:
		return x != 0
	case []byte:
		s := string(x)
		return s == "1" || s == "true"
	case string:
		return x == "1" || x == "true"
	default:
		return false
	}
}

func asString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	case time.Time:
		return x.Format(time.RFC3339Nano)
	default:
		return fmt.Sprint(v)
	}
}

func asBytes(v any) []byte {
	switch x := v.(type) {
	case []byte:
		return x
	case string:
		return []byte(x)
	default:
		return []byte(fmt.Sprint(v))
	}
}
