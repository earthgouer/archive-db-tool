package schema

import (
	"os"
	"path/filepath"
	"testing"
)

func TestFieldForMySQLTypes(t *testing.T) {
	opt := Options{UnsignedAsString: true}
	cases := []struct {
		dbType   string
		nullable bool
		unsigned bool
		wantType string
		wantNull bool
		wantSkip bool
	}{
		{"int(11)", false, false, TypeInt32, false, false},
		{"int(10) unsigned", false, true, TypeInt64, false, false},
		{"bigint(20)", false, false, TypeInt64, false, false},
		{"bigint(20) unsigned", false, true, TypeString, true, false},
		{"decimal(18,2)", false, false, TypeString, true, false},
		{"double", false, false, TypeDouble, false, false},
		{"float", true, false, TypeFloat, true, false},
		{"date", false, false, TypeDate, false, false},
		{"datetime", false, false, TypeTimestamp, false, false},
		{"timestamp", true, false, TypeTimestamp, true, false},
		{"time", false, false, TypeString, true, false},
		{"varchar(64)", false, false, TypeString, true, false},
		{"json", false, false, TypeString, true, false},
		{"blob", false, false, TypeByteArray, true, false},
		{"bit(1)", false, false, TypeInt64, false, false},
		{"geometry", false, false, "", false, true},
	}
	for _, c := range cases {
		f, skip, err := FieldFor("c", c.dbType, c.nullable, c.unsigned, 1, opt)
		if err != nil {
			t.Fatalf("FieldFor(%q): %v", c.dbType, err)
		}
		if skip != c.wantSkip {
			t.Fatalf("FieldFor(%q) skip = %v, want %v", c.dbType, skip, c.wantSkip)
		}
		if skip {
			continue
		}
		if f.ParquetType != c.wantType {
			t.Fatalf("FieldFor(%q) type = %q, want %q", c.dbType, f.ParquetType, c.wantType)
		}
		if f.Nullable != c.wantNull {
			t.Fatalf("FieldFor(%q) nullable = %v, want %v", c.dbType, f.Nullable, c.wantNull)
		}
	}
}

func TestFieldForUnsignedAsInt64(t *testing.T) {
	f, skip, err := FieldFor("c", "bigint(20) unsigned", false, true, 1, Options{UnsignedAsString: false})
	if err != nil || skip {
		t.Fatalf("err=%v skip=%v", err, skip)
	}
	if f.ParquetType != TypeInt64 {
		t.Fatalf("unsigned_as_string=false 时 bigint unsigned 应为 INT64，得到 %q", f.ParquetType)
	}
}

func TestFieldForUnsupported(t *testing.T) {
	if _, _, err := FieldFor("c", "mystery_type", false, false, 1, Options{}); err == nil {
		t.Fatal("未知类型应报错")
	}
}

func TestBuildParquetSchemaColumnOrder(t *testing.T) {
	fields := []Field{
		{Name: "z", DBType: "bigint", ParquetType: TypeInt64},
		{Name: "a", DBType: "varchar(8)", ParquetType: TypeString, Nullable: true},
	}
	ps, err := BuildParquetSchema(fields)
	if err != nil {
		t.Fatal(err)
	}
	cols := ps.Columns()
	if len(cols) != 2 || cols[0][0] != "a" || cols[1][0] != "z" {
		t.Fatalf("列顺序应为字典序 [a z]，得到 %v", cols)
	}
	if len(ps.Fields()) != 2 {
		t.Fatalf("Fields 长度 = %d", len(ps.Fields()))
	}
}

func TestHashOrderIndependent(t *testing.T) {
	a := []Field{{Name: "b", DBType: "int"}, {Name: "a", DBType: "int"}}
	b := []Field{{Name: "a", DBType: "int"}, {Name: "b", DBType: "int"}}
	if Hash(a) != Hash(b) {
		t.Fatal("字段顺序不应影响 hash")
	}
	c := []Field{{Name: "a", DBType: "int"}, {Name: "b", DBType: "bigint"}}
	if Hash(a) == Hash(c) {
		t.Fatal("类型变化必须改变 hash")
	}
	if len(Hash(a)) != 16 {
		t.Fatalf("hash 长度 = %d, want 16", len(Hash(a)))
	}
}

func TestSaveSnapshotVersions(t *testing.T) {
	root := t.TempDir()
	fields := []Field{{Name: "a", DBType: "int", ParquetType: TypeInt64}}
	v1, h1, err := SaveSnapshot(root, "orders", fields)
	if err != nil {
		t.Fatal(err)
	}
	if v1 != 1 {
		t.Fatalf("首次版本 = %d, want 1", v1)
	}
	v1b, h1b, err := SaveSnapshot(root, "orders", fields)
	if err != nil {
		t.Fatal(err)
	}
	if v1b != 1 || h1b != h1 {
		t.Fatalf("相同 schema 不应升版本: v=%d h=%s", v1b, h1b)
	}
	changed := []Field{{Name: "a", DBType: "int", ParquetType: TypeInt64, Nullable: true}}
	v2, h2, err := SaveSnapshot(root, "orders", changed)
	if err != nil {
		t.Fatal(err)
	}
	if v2 != 2 || h2 == h1 {
		t.Fatalf("schema 变化应升到 v2: v=%d h=%s", v2, h2)
	}
	if _, err := os.Stat(filepath.Join(root, "orders", "schema_v1.json")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "orders", "schema_v2.json")); err != nil {
		t.Fatal(err)
	}
}
