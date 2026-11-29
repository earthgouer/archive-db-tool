package schema

import (
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func mustRaw(t *testing.T, v any) bson.Raw {
	t.Helper()
	data, err := bson.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestInferFieldsTypes(t *testing.T) {
	dec, err := bson.ParseDecimal128("123.45")
	if err != nil {
		t.Fatal(err)
	}
	doc := bson.D{
		{Key: "_id", Value: bson.NewObjectID()},
		{Key: "name", Value: "user-1"},
		{Key: "n", Value: int32(7)},
		{Key: "big", Value: int64(1 << 40)},
		{Key: "amount", Value: dec},
		{Key: "ok", Value: true},
		{Key: "ts", Value: bson.DateTime(1700000000000)},
		{Key: "tsmp", Value: bson.Timestamp{T: 1, I: 2}},
		{Key: "meta", Value: bson.D{{Key: "ip", Value: "1.2.3.4"}}},
		{Key: "tags", Value: bson.A{"a", "b"}},
		{Key: "bin", Value: bson.Binary{Subtype: 0, Data: []byte{1, 2}}},
	}
	fields, err := InferFields([]bson.Raw{mustRaw(t, doc)}, InferOptions{KeepUnknownFields: false})
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"_id": BSONObjectID, "name": BSONString, "n": BSONInt32, "big": BSONInt64,
		"amount": BSONDecimal, "ok": BSONBoolean, "ts": BSONDate, "tsmp": BSONTimestamp,
		"meta": BSONObject, "tags": BSONArray, "bin": BSONBinary,
	}
	if len(fields) != len(want) {
		t.Fatalf("字段数 = %d, want %d (%+v)", len(fields), len(want), fields)
	}
	for _, f := range fields {
		if want[f.Name] != f.DBType {
			t.Fatalf("字段 %s 类型 = %s, want %s", f.Name, f.DBType, want[f.Name])
		}
		if !f.Nullable {
			t.Fatalf("Mongo 字段 %s 必须可空", f.Name)
		}
	}
	// Parquet 类型抽查
	byName := map[string]Field{}
	for _, f := range fields {
		byName[f.Name] = f
	}
	if byName["_id"].ParquetType != TypeString || byName["ts"].ParquetType != TypeTimestamp ||
		byName["meta"].ParquetType != TypeString || byName["bin"].ParquetType != TypeByteArray {
		t.Fatalf("Parquet 类型映射错误: %+v", byName)
	}
}

func TestInferTypeConflictBecomesString(t *testing.T) {
	a := mustRaw(t, bson.D{{Key: "n", Value: int32(1)}})
	b := mustRaw(t, bson.D{{Key: "n", Value: int64(2)}})
	fields, err := InferFields([]bson.Raw{a, b}, InferOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(fields) != 1 || fields[0].DBType != BSONString || fields[0].ParquetType != TypeString {
		t.Fatalf("类型冲突应降级为 string，得到 %+v", fields)
	}
}

func TestInferMissingAndNullMarkers(t *testing.T) {
	a := mustRaw(t, bson.D{{Key: "x", Value: nil}})
	b := mustRaw(t, bson.D{{Key: "y", Value: "v"}})
	fields, err := InferFields([]bson.Raw{a, b}, InferOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(fields) != 2 {
		t.Fatalf("字段数 = %d", len(fields))
	}
	if fields[0].Name != "x" || fields[0].DBType != BSONString {
		t.Fatalf("全 null 字段应按 string 处理: %+v", fields[0])
	}
	if fields[1].Name != "y" || fields[1].DBType != BSONString {
		t.Fatalf("缺失字段应保留并标记可空: %+v", fields[1])
	}
}

func TestInferExtrasColumn(t *testing.T) {
	doc := mustRaw(t, bson.D{{Key: "a", Value: "v"}})
	withExtras, err := InferFields([]bson.Raw{doc}, InferOptions{KeepUnknownFields: true})
	if err != nil {
		t.Fatal(err)
	}
	if withExtras[len(withExtras)-1].Name != ExtraFieldName {
		t.Fatalf("应追加 _extras 列，得到 %+v", withExtras)
	}
	without, err := InferFields([]bson.Raw{doc}, InferOptions{KeepUnknownFields: false})
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range without {
		if f.Name == ExtraFieldName {
			t.Fatal("KeepUnknownFields=false 时不应有 _extras")
		}
	}
}

func TestInferFixedColumns(t *testing.T) {
	doc := mustRaw(t, bson.D{{Key: "a", Value: "1"}, {Key: "b", Value: "2"}})
	fields, err := InferFields([]bson.Raw{doc}, InferOptions{KeepUnknownFields: false, FixedColumns: []string{"b"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(fields) != 1 || fields[0].Name != "b" {
		t.Fatalf("fixed 模式应只保留指定列，得到 %+v", fields)
	}
}

func TestInferEmptyDocs(t *testing.T) {
	if _, err := InferFields(nil, InferOptions{}); err == nil {
		t.Fatal("空样本应报错")
	}
}
