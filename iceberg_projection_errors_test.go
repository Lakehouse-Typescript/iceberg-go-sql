package icebergsql

import (
	"context"
	"errors"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
)

func TestArrowProjectionErrors(t *testing.T) {
	p := iceberg.PrimitiveTypes
	intType := Type{Kind: IntKind}
	list := iceberg.NewListType(2, p.Int32, false)
	mapType := iceberg.NewMapType(2, p.String, 3, p.Int32, false)
	record := iceberg.NewStructType(iceberg.NestedField{ID: 2, Name: "x", Type: p.Int32})
	for _, tc := range []struct {
		field  iceberg.NestedField
		typ    Type
		actual arrow.DataType
	}{
		{iceberg.NestedField{ID: 1, Name: "l", Type: list}, intType, arrow.PrimitiveTypes.Int32},
		{iceberg.NestedField{ID: 1, Name: "m", Type: mapType}, Type{Kind: MapKind}, arrow.PrimitiveTypes.Int32},
		{iceberg.NestedField{ID: 1, Name: "r", Type: record}, Type{Kind: StructKind}, arrow.PrimitiveTypes.Int32},
	} {
		if _, err := bindArrowValue(tc.actual, tc.field, tc.typ); !IsCode(err, Unsupported) {
			t.Errorf("%s: %v", tc.field.Name, err)
		}
	}
	field := iceberg.NestedField{ID: 1, Name: "day", Type: p.Date, InitialDefault: "bad"}
	if _, err := bindArrowProjection(nil, field, Type{Kind: DateKind}); !IsCode(err, InvalidCast) {
		t.Fatalf("invalid default: %v", err)
	}
	builder := array.NewInt32Builder(memory.DefaultAllocator)
	builder.Append(1)
	a := builder.NewArray()
	builder.Release()
	defer a.Release()
	for _, projection := range []arrowProjection{
		{index: 0, element: &arrowProjection{}},
		{index: 0, key: &arrowProjection{}, value: &arrowProjection{}},
		{index: 0, typ: Type{Kind: StructKind}},
	} {
		if _, err := projection.read(a, 0); !IsCode(err, InvalidOperation) {
			t.Errorf("%#v: %v", projection, err)
		}
	}
	dictionary := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.PrimitiveTypes.Int32}
	if _, err := bindArrowValue(dictionary, iceberg.NestedField{ID: 1, Name: "x", Type: p.Int32}, intType); err != nil {
		t.Fatalf("dictionary: %v", err)
	}
	for _, field := range []arrow.Field{
		{Name: "x", Type: arrow.PrimitiveTypes.Int32},
		{Name: "x", Type: arrow.PrimitiveTypes.Int32, Metadata: arrow.MetadataFrom(map[string]string{"PARQUET:field_id": "bad"})},
	} {
		if _, ok := parquetFieldID(field); ok {
			t.Errorf("unexpected field ID: %v", field)
		}
	}
}

func TestNestedVariantIteratorCleanup(t *testing.T) {
	_, table := newLocalCatalogTable(t)
	scan, err := selectedScan(table, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	rows := &nestedVariantRows{ctx: ctx, scan: scan}
	if _, err := rows.Next(); !errors.Is(err, context.Canceled) || !rows.closed {
		t.Fatalf("cancel: %v, closed %t", err, rows.closed)
	}
	if _, err := rows.Next(); !isEOF(err) {
		t.Fatalf("closed: %v", err)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
}
