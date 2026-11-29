package schema

import "fmt"

// BSON 类型名，写入 Field.DBType / ColumnMeta.DBType。
const (
	BSONObjectID  = "objectId"
	BSONString    = "string"
	BSONInt32     = "int32"
	BSONInt64     = "int64"
	BSONDouble    = "double"
	BSONDecimal   = "decimal128"
	BSONBoolean   = "boolean"
	BSONDate      = "date"
	BSONTimestamp = "timestamp"
	BSONBinary    = "binary"
	BSONArray     = "array"
	BSONObject    = "object"
	BSONNull      = "null"
	BSONOther     = "other"
)

// ExtraFieldName 是未知字段的兜底列。
const ExtraFieldName = "_extras"

// FieldForBSON 把 BSON 字段类型映射成 Parquet 列。Mongo 字段一律可空。
func FieldForBSON(name, bsonType string, ordinal int) (Field, error) {
	f := Field{Name: name, DBType: bsonType, Nullable: true, Ordinal: ordinal}
	switch bsonType {
	case BSONObjectID, BSONString, BSONDecimal, BSONArray, BSONObject, BSONNull, BSONOther:
		f.ParquetType = TypeString
	case BSONInt32:
		f.ParquetType = TypeInt32
	case BSONInt64, BSONTimestamp:
		f.ParquetType = TypeInt64
	case BSONDouble:
		f.ParquetType = TypeDouble
	case BSONBoolean:
		f.ParquetType = TypeBoolean
	case BSONDate:
		f.ParquetType = TypeTimestamp
	case BSONBinary:
		f.ParquetType = TypeByteArray
	default:
		return Field{}, fmt.Errorf("字段 %s 的 BSON 类型 %q 暂不支持", name, bsonType)
	}
	return f, nil
}
