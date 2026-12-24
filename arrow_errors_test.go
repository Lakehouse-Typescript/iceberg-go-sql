package icebergsql

import (
	"math"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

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
