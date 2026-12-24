package icebergsql

import (
	"reflect"
	"testing"

	"github.com/apache/iceberg-go"
)

func TestIcebergDefaultValues(t *testing.T) {
	p := iceberg.PrimitiveTypes
	for _, tc := range []struct {
		value    any
		typ      Type
		physical iceberg.Type
		want     any
	}{
		{true, Type{Kind: BooleanKind}, p.Bool, true},
		{int64(3), Type{Kind: IntKind}, p.Int32, int32(3)},
		{int64(4), Type{Kind: LongKind}, p.Int64, int64(4)},
		{float64(1.5), Type{Kind: FloatKind}, p.Float32, float32(1.5)},
		{float64(1.5), Type{Kind: DoubleKind}, p.Float64, float64(1.5)},
		{"text", Type{Kind: StringKind}, p.String, "text"},
		{"00112233-4455-6677-8899-aabbccddeeff", Type{Kind: UUIDKind}, p.UUID, nil},
		{[]byte{1, 2}, Type{Kind: BinaryKind}, p.Binary, []byte{1, 2}},
		{[]byte{1, 2}, Type{Kind: BinaryKind, Length: 2}, iceberg.MustFixedTypeOf(2), nil},
		{Date(1), Type{Kind: DateKind}, p.Date, "1970-01-02"},
		{Time(1234567), Type{Kind: TimeKind}, p.Time, "00:00:01.234567"},
		{Timestamp(1234567), Type{Kind: TimestampKind}, p.Timestamp, "1970-01-01T00:00:01.234567"},
		{TimestampTZ(1234567), Type{Kind: TimestampTZKind}, p.TimestampTz, "1970-01-01T00:00:01.234567+00:00"},
		{TimestampNS(1234567890), Type{Kind: TimestampNSKind}, p.TimestampNs, "1970-01-01T00:00:01.234567890"},
		{TimestampTZNS(1234567890), Type{Kind: TimestampTZNSKind}, p.TimestampTzNs, "1970-01-01T00:00:01.234567890+00:00"},
		{mustDecimal(t, "12.34"), Type{Kind: DecimalKind, Precision: 5, Scale: 2}, iceberg.MustDecimalTypeOf(5, 2), "12.34"},
	} {
		lit, err := icebergDefault(tc.value, tc.typ, tc.physical)
		if err != nil || lit == nil || !lit.Type().Equals(tc.physical) {
			t.Errorf("%s: %v, %v", tc.typ, lit, err)
			continue
		}
		if tc.want != nil && !reflect.DeepEqual(lit.Any(), tc.want) {
			t.Errorf("%s: got %#v, want %#v", tc.typ, lit.Any(), tc.want)
		}
	}
	if lit, err := icebergDefault(nil, Type{Kind: IntKind}, p.Int32); lit != nil || err != nil {
		t.Fatalf("null default: %v %v", lit, err)
	}
	for _, tc := range []struct {
		value    any
		typ      Type
		physical iceberg.Type
	}{
		{"bad", Type{Kind: IntKind}, p.Int32},
		{"bad", Type{Kind: UUIDKind}, p.UUID},
		{[]byte{1}, Type{Kind: BinaryKind, Length: 2}, iceberg.MustFixedTypeOf(2)},
		{[]any{int64(1)}, Type{Kind: ArrayKind, Element: &Type{Kind: IntKind}}, iceberg.NewListType(1, p.Int32, false)},
	} {
		if _, err := icebergDefault(tc.value, tc.typ, tc.physical); err == nil {
			t.Errorf("%s accepted %#v", tc.typ, tc.value)
		}
	}
}

func TestNativeScanDefaults(t *testing.T) {
	p := iceberg.PrimitiveTypes
	date := iceberg.NestedField{ID: 2, Name: "day", Type: p.Date, InitialDefault: "2024-02-29", WriteDefault: "2024-03-01"}
	for _, typ := range []iceberg.Type{
		iceberg.NewStructType(date),
		iceberg.NewListType(1, iceberg.NewStructType(date), false),
		iceberg.NewMapType(1, p.String, 3, iceberg.NewStructType(date), false),
		iceberg.NewMapType(1, iceberg.NewStructType(date), 3, p.String, false),
	} {
		got, changed, err := nativeScanType(typ)
		if err != nil || !changed || got == nil {
			t.Errorf("%s: %v, %t, %v", typ, got, changed, err)
		}
	}
	for _, typ := range []iceberg.Type{p.Date, p.Time, p.Timestamp, p.TimestampTz, p.TimestampNs, p.TimestampTzNs} {
		value := "2024-02-29"
		switch typ.(type) {
		case iceberg.TimeType:
			value = "12:34:56"
		case iceberg.TimestampType, iceberg.TimestampTzType, iceberg.TimestampNsType, iceberg.TimestampTzNsType:
			value = "2024-02-29T12:34:56.123456"
		}
		fields, changed, err := nativeScanFields([]iceberg.NestedField{{ID: 1, Name: "v", Type: typ, InitialDefault: value}})
		if err != nil || !changed || fields[0].InitialDefault == value {
			t.Errorf("%s: %#v, %t, %v", typ, fields, changed, err)
		}
	}
	bad := iceberg.NestedField{ID: 1, Name: "bad", Type: p.Date, InitialDefault: "invalid"}
	if _, _, err := nativeScanFields([]iceberg.NestedField{bad}); err == nil {
		t.Fatal("accepted invalid date default")
	}
	if _, _, err := nativeScanType(iceberg.NewListType(2, iceberg.NewStructType(bad), false)); err == nil {
		t.Fatal("accepted invalid nested default")
	}
}
