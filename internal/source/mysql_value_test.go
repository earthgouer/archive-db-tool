package source

import (
	"bytes"
	"testing"
	"time"
)

func shanghai(t *testing.T) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	return loc
}

func TestConvertValueIntegers(t *testing.T) {
	loc := shanghai(t)
	cases := []struct {
		raw      string
		meta     ColumnMeta
		want     any
		asString bool
	}{
		{"42", ColumnMeta{Name: "n", DBType: "int(11)"}, int64(42), true},
		{"-7", ColumnMeta{Name: "n", DBType: "bigint(20)"}, int64(-7), true},
		{"18446744073709551615", ColumnMeta{Name: "n", DBType: "bigint(20) unsigned", Unsigned: true}, "18446744073709551615", true},
		{"123", ColumnMeta{Name: "n", DBType: "int(10) unsigned", Unsigned: true}, int64(123), true},
		{"2025", ColumnMeta{Name: "n", DBType: "year"}, int64(2025), true},
	}
	for _, c := range cases {
		got, err := convertValue([]byte(c.raw), c.meta, loc, c.asString)
		if err != nil {
			t.Fatalf("convertValue(%q): %v", c.raw, err)
		}
		if got != c.want {
			t.Fatalf("convertValue(%q) = %#v, want %#v", c.raw, got, c.want)
		}
	}
}

func TestConvertValueUnsignedBigIntOverflow(t *testing.T) {
	loc := shanghai(t)
	_, err := convertValue([]byte("18446744073709551615"),
		ColumnMeta{Name: "n", DBType: "bigint(20) unsigned", Unsigned: true}, loc, false)
	if err == nil {
		t.Fatal("unsigned bigint 越界且 unsigned_as_string=false 时应报错")
	}
}

func TestConvertValueDecimalKeepsPrecision(t *testing.T) {
	loc := shanghai(t)
	got, err := convertValue([]byte("1234567890.12"), ColumnMeta{Name: "amount", DBType: "decimal(18,2)"}, loc, true)
	if err != nil {
		t.Fatal(err)
	}
	if got != "1234567890.12" {
		t.Fatalf("decimal 应保留原始精度，得到 %#v", got)
	}
}

func TestConvertValueDateTimeUsesLocation(t *testing.T) {
	loc := shanghai(t)
	got, err := convertValue([]byte("2025-01-31 23:59:59"), ColumnMeta{Name: "created_at", DBType: "datetime"}, loc, true)
	if err != nil {
		t.Fatal(err)
	}
	tm, ok := got.(time.Time)
	if !ok {
		t.Fatalf("应返回 time.Time，得到 %T", got)
	}
	want := time.Date(2025, 1, 31, 23, 59, 59, 0, loc)
	if !tm.Equal(want) {
		t.Fatalf("时间 = %v, want %v", tm, want)
	}
	if tm.UnixMicro() != want.UnixMicro() {
		t.Fatalf("micros 不一致: %d vs %d", tm.UnixMicro(), want.UnixMicro())
	}
}

func TestConvertValueMicroseconds(t *testing.T) {
	loc := shanghai(t)
	got, err := convertValue([]byte("2025-01-31 23:59:59.123456"), ColumnMeta{Name: "created_at", DBType: "timestamp"}, loc, true)
	if err != nil {
		t.Fatal(err)
	}
	want := time.Date(2025, 1, 31, 23, 59, 59, 123456000, loc)
	if !got.(time.Time).Equal(want) {
		t.Fatalf("时间 = %v, want %v", got, want)
	}
}

func TestConvertValueDateDays(t *testing.T) {
	loc := shanghai(t)
	got, err := convertValue([]byte("1970-01-02"), ColumnMeta{Name: "d", DBType: "date"}, loc, true)
	if err != nil {
		t.Fatal(err)
	}
	if got != int32(1) {
		t.Fatalf("1970-01-02 应为第 1 天，得到 %#v", got)
	}
}

func TestConvertValueBit(t *testing.T) {
	loc := shanghai(t)
	got, err := convertValue([]byte{0x01, 0x02}, ColumnMeta{Name: "b", DBType: "bit(16)"}, loc, true)
	if err != nil {
		t.Fatal(err)
	}
	if got != int64(258) {
		t.Fatalf("bit 解析 = %#v, want 258", got)
	}
}

func TestConvertValueBlobIsCopied(t *testing.T) {
	loc := shanghai(t)
	raw := []byte{1, 2, 3}
	got, err := convertValue(raw, ColumnMeta{Name: "payload", DBType: "blob"}, loc, true)
	if err != nil {
		t.Fatal(err)
	}
	raw[0] = 9
	if !bytes.Equal(got.([]byte), []byte{1, 2, 3}) {
		t.Fatalf("blob 必须拷贝，得到 %v", got.([]byte))
	}
}

func TestConvertValueZeroDateRejected(t *testing.T) {
	loc := shanghai(t)
	if _, err := convertValue([]byte("0000-00-00 00:00:00"), ColumnMeta{Name: "t", DBType: "datetime"}, loc, true); err == nil {
		t.Fatal("零日期应报错")
	}
}

func TestQuoteIdentEscapesBackticks(t *testing.T) {
	want := "`a``b`"
	if got := quoteIdent("a`b"); got != want {
		t.Fatalf("quoteIdent = %q, want %q", got, want)
	}
}

func TestSessionOffset(t *testing.T) {
	loc := shanghai(t)
	if got := sessionOffset(loc); got != "+08:00" {
		t.Fatalf("sessionOffset = %q, want +08:00", got)
	}
	if got := sessionOffset(time.UTC); got != "+00:00" {
		t.Fatalf("sessionOffset(UTC) = %q", got)
	}
}

func TestMysqlBaseType(t *testing.T) {
	cases := map[string]string{
		"BIGINT(20) UNSIGNED": "bigint",
		"varchar(64)":         "varchar",
		"decimal(18,2)":       "decimal",
		"int(11) zerofill":    "int",
		"datetime":            "datetime",
	}
	for in, want := range cases {
		if got := mysqlBaseType(in); got != want {
			t.Fatalf("mysqlBaseType(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestConvertValueZeroDateAsNull(t *testing.T) {
	loc := shanghai(t)
	got, err := convertValueOpt([]byte("0000-00-00 00:00:00"), ColumnMeta{Name: "t", DBType: "datetime"}, loc, true, true)
	if err != nil {
		t.Fatal(err)
	}
	if got != nil {
		t.Fatalf("零日期应转 NULL，得到 %#v", got)
	}
	if _, err := convertValueOpt([]byte("0000-00-00"), ColumnMeta{Name: "d", DBType: "date"}, loc, true, false); err == nil {
		t.Fatal("未开启 zero_date_as_null 时零日期应报错")
	}
}
