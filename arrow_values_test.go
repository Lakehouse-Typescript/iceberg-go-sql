package icebergsql

import (
	"math"
	"reflect"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

func TestArrowValueRoundTrips(t *testing.T) {
	integer, text := Type{Kind: IntKind}, Type{Kind: StringKind}
	decimal := Type{Kind: DecimalKind, Precision: 8, Scale: 2}
	for _, tc := range []struct {
		name     string
		physical arrow.DataType
		typ      Type
		value    any
	}{
		{"boolean", arrow.FixedWidthTypes.Boolean, Type{Kind: BooleanKind}, true},
		{"int", arrow.PrimitiveTypes.Int32, integer, int64(-12)},
		{"long", arrow.PrimitiveTypes.Int64, Type{Kind: LongKind}, int64(1 << 40)},
		{"float", arrow.PrimitiveTypes.Float32, Type{Kind: FloatKind}, float64(1.25)},
		{"double", arrow.PrimitiveTypes.Float64, Type{Kind: DoubleKind}, float64(2.5)},
		{"string", arrow.BinaryTypes.String, text, "é"},
		{"large string", arrow.BinaryTypes.LargeString, text, "abc"},
		{"binary", arrow.BinaryTypes.Binary, Type{Kind: BinaryKind}, []byte{0, 1, 255}},
		{"fixed", &arrow.FixedSizeBinaryType{ByteWidth: 3}, Type{Kind: BinaryKind, Length: 3}, []byte{1, 2, 3}},
		{"uuid", &arrow.FixedSizeBinaryType{ByteWidth: 16}, Type{Kind: UUIDKind}, "abcdef01-2345-6789-abcd-ef0123456789"},
		{"date", arrow.FixedWidthTypes.Date32, Type{Kind: DateKind}, Date(-1)},
		{"time", arrow.FixedWidthTypes.Time64us, Type{Kind: TimeKind}, Time(123456)},
		{"timestamp", arrow.FixedWidthTypes.Timestamp_us, Type{Kind: TimestampKind}, Timestamp(-123)},
		{"timestamp zone", arrow.FixedWidthTypes.Timestamp_us, Type{Kind: TimestampTZKind}, TimestampTZ(456)},
		{"timestamp nanos", arrow.FixedWidthTypes.Timestamp_ns, Type{Kind: TimestampNSKind}, TimestampNS(123)},
		{"timestamp nanos zone", arrow.FixedWidthTypes.Timestamp_ns, Type{Kind: TimestampTZNSKind}, TimestampTZNS(-123)},
		{"decimal", &arrow.Decimal128Type{Precision: 8, Scale: 2}, decimal, mustDecimal(t, "-12.34")},
		{"list", arrow.ListOf(arrow.PrimitiveTypes.Int32), Type{Kind: ArrayKind, Element: &integer}, []any{int64(1), nil, int64(3)}},
		{"large list", arrow.LargeListOf(arrow.PrimitiveTypes.Int32), Type{Kind: ArrayKind, Element: &integer}, []any{int64(1), nil}},
		{"map", arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int32), Type{Kind: MapKind, Key: &text, Value: &integer}, MapValue{{"a", int64(2)}, {"b", nil}}},
		{"struct", arrow.StructOf(arrow.Field{Name: "n", Type: arrow.PrimitiveTypes.Int32}, arrow.Field{Name: "s", Type: arrow.BinaryTypes.String}), Type{Kind: StructKind, Fields: []Column{{Name: "n", Type: integer}, {Name: "s", Type: text}}}, StructValue{int64(2), "x"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := array.NewBuilder(memory.DefaultAllocator, tc.physical)
			defer b.Release()
			if err := appendArrow(b, tc.value, tc.typ); err != nil {
				t.Fatal(err)
			}
			if err := appendArrow(b, nil, tc.typ); err != nil {
				t.Fatal(err)
			}
			a := b.NewArray()
			defer a.Release()
			for i, want := range []any{tc.value, nil} {
				got, err := readArrow(a, i, tc.typ)
				if err != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("row %d got %#v, %v; want %#v", i, got, err, want)
				}
			}
		})
	}
}

func TestArrowReadViewsAndDictionary(t *testing.T) {
	for _, tc := range []struct {
		physical arrow.DataType
		typ      Type
		text     string
		want     any
	}{
		{arrow.BinaryTypes.StringView, Type{Kind: StringKind}, "hello", "hello"},
		{arrow.BinaryTypes.LargeString, Type{Kind: StringKind}, "hello", "hello"},
		{arrow.BinaryTypes.BinaryView, Type{Kind: BinaryKind}, "aGVsbG8=", []byte("hello")},
		{arrow.BinaryTypes.LargeBinary, Type{Kind: BinaryKind}, "aGVsbG8=", []byte("hello")},
	} {
		t.Run(tc.physical.String(), func(t *testing.T) {
			b := array.NewBuilder(memory.DefaultAllocator, tc.physical)
			defer b.Release()
			if err := b.AppendValueFromString(tc.text); err != nil {
				t.Fatal(err)
			}
			a := b.NewArray()
			defer a.Release()
			got, err := readArrow(a, 0, tc.typ)
			if err != nil || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %#v, %v; want %#v", got, err, tc.want)
			}
		})
	}
	ib := array.NewInt8Builder(memory.DefaultAllocator)
	defer ib.Release()
	ib.Append(1)
	ib.Append(0)
	sb := array.NewStringBuilder(memory.DefaultAllocator)
	defer sb.Release()
	sb.AppendValues([]string{"a", "b"}, nil)
	indices, values := ib.NewArray(), sb.NewArray()
	defer indices.Release()
	defer values.Release()
	d := array.NewDictionaryArray(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}, indices, values)
	defer d.Release()
	got, err := readArrow(d, 0, Type{Kind: StringKind})
	if err != nil || got != "b" {
		t.Fatalf("dictionary: %v, %v", got, err)
	}
}

func TestArrowConversionErrors(t *testing.T) {
	for _, tc := range []struct {
		v        int64
		from, to arrow.TimeUnit
		want     int64
		code     ErrorCode
	}{
		{123, arrow.Microsecond, arrow.Microsecond, 123, ""},
		{-1, arrow.Nanosecond, arrow.Microsecond, -1, ""},
		{2, arrow.Second, arrow.Microsecond, 2000000, ""},
		{math.MaxInt64, arrow.Microsecond, arrow.Nanosecond, 0, Overflow},
		{math.MinInt64, arrow.Microsecond, arrow.Nanosecond, 0, Overflow},
	} {
		got, err := convertTimeUnit(tc.v, tc.from, tc.to)
		if tc.code != "" {
			if !IsCode(err, tc.code) {
				t.Errorf("got %v, want %s", err, tc.code)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Errorf("got %d, %v; want %d", got, err, tc.want)
		}
	}
	b := array.NewInt16Builder(memory.DefaultAllocator)
	defer b.Release()
	if err := appendArrow(b, int64(1), Type{Kind: IntKind}); err == nil {
		t.Fatal("unsupported builder accepted")
	}
	b.Append(1)
	a := b.NewArray()
	defer a.Release()
	if _, err := readArrow(a, 0, Type{Kind: IntKind}); !IsCode(err, Unsupported) {
		t.Fatalf("unsupported array: %v", err)
	}
}

func TestArrowNestedWriteFailures(t *testing.T) {
	binary := Type{Kind: BinaryKind}
	text := Type{Kind: StringKind}
	fixed := &arrow.FixedSizeBinaryType{ByteWidth: 2}
	for _, tc := range []struct {
		physical arrow.DataType
		typ      Type
		value    any
	}{
		{arrow.ListOf(fixed), Type{Kind: ArrayKind, Element: &binary}, []any{[]byte{1}}},
		{arrow.LargeListOf(fixed), Type{Kind: ArrayKind, Element: &binary}, []any{[]byte{1}}},
		{arrow.MapOf(arrow.BinaryTypes.String, fixed), Type{Kind: MapKind, Key: &text, Value: &binary}, MapValue{{"x", []byte{1}}}},
		{arrow.StructOf(arrow.Field{Name: "x", Type: fixed}), Type{Kind: StructKind, Fields: []Column{{Name: "x", Type: binary}}}, StructValue{[]byte{1}}},
	} {
		b := array.NewBuilder(memory.DefaultAllocator, tc.physical)
		err := appendArrow(b, tc.value, tc.typ)
		b.Release()
		if !IsCode(err, InvalidArgument) {
			t.Errorf("%s: %v", tc.physical, err)
		}
	}
	b := array.NewFixedSizeBinaryBuilder(memory.DefaultAllocator, fixed)
	defer b.Release()
	if err := appendArrow(b, []byte{1}, Type{Kind: BinaryKind}); !IsCode(err, InvalidArgument) {
		t.Fatalf("fixed binary: %v", err)
	}
}

func TestArrowNestedReadFailures(t *testing.T) {
	integer, text := Type{Kind: IntKind}, Type{Kind: StringKind}
	for _, tc := range []struct {
		physical arrow.DataType
		typ      Type
		fill     func(array.Builder)
	}{
		{arrow.ListOf(arrow.PrimitiveTypes.Int16), Type{Kind: ArrayKind, Element: &integer}, func(b array.Builder) {
			l := testType[*array.ListBuilder](t, b)
			l.Append(true)
			testType[*array.Int16Builder](t, l.ValueBuilder()).Append(1)
		}},
		{arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int16), Type{Kind: MapKind, Key: &text, Value: &integer}, func(b array.Builder) {
			m := testType[*array.MapBuilder](t, b)
			m.Append(true)
			testType[*array.StringBuilder](t, m.KeyBuilder()).Append("x")
			testType[*array.Int16Builder](t, m.ItemBuilder()).Append(1)
		}},
		{arrow.StructOf(arrow.Field{Name: "x", Type: arrow.PrimitiveTypes.Int16}), Type{Kind: StructKind, Fields: []Column{{Name: "x", Type: integer}}}, func(b array.Builder) {
			s := testType[*array.StructBuilder](t, b)
			s.Append(true)
			testType[*array.Int16Builder](t, s.FieldBuilder(0)).Append(1)
		}},
		{&arrow.FixedSizeBinaryType{ByteWidth: 2}, Type{Kind: UUIDKind}, func(b array.Builder) {
			testType[*array.FixedSizeBinaryBuilder](t, b).Append([]byte{1, 2})
		}},
		{arrow.FixedWidthTypes.Timestamp_us, Type{Kind: TimestampNSKind}, func(b array.Builder) {
			testType[*array.TimestampBuilder](t, b).Append(arrow.Timestamp(math.MaxInt64))
		}},
	} {
		b := array.NewBuilder(memory.DefaultAllocator, tc.physical)
		tc.fill(b)
		a := b.NewArray()
		b.Release()
		_, err := readArrow(a, 0, tc.typ)
		a.Release()
		if err == nil {
			t.Errorf("%s as %s: expected error", tc.physical, tc.typ)
		}
	}
}
