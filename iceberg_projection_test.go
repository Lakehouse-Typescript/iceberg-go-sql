package icebergsql

import (
	"context"
	"reflect"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go"
)

func TestArrowProjectionEvolution(t *testing.T) {
	p := iceberg.PrimitiveTypes
	old := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "record", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 2, Name: "old", Type: p.Int32},
			iceberg.NestedField{ID: 3, Name: "label", Type: p.String})},
		iceberg.NestedField{ID: 4, Name: "items", Type: iceberg.NewListType(5, iceberg.NewStructType(
			iceberg.NestedField{ID: 6, Name: "n", Type: p.Int32}), false)},
		iceberg.NestedField{ID: 7, Name: "lookup", Type: iceberg.NewMapType(8, p.String, 9, iceberg.NewStructType(
			iceberg.NestedField{ID: 10, Name: "n", Type: p.Int32}), false)},
	)
	next := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "renamed", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 2, Name: "new", Type: p.Int64},
			iceberg.NestedField{ID: 11, Name: "added", Type: p.String, InitialDefault: "fallback"})},
		iceberg.NestedField{ID: 4, Name: "items", Type: iceberg.NewListType(5, iceberg.NewStructType(
			iceberg.NestedField{ID: 6, Name: "n", Type: p.Int64}), false)},
		iceberg.NestedField{ID: 7, Name: "lookup", Type: iceberg.NewMapType(8, p.String, 9, iceberg.NewStructType(
			iceberg.NestedField{ID: 10, Name: "n", Type: p.Int64}), false)},
	)
	cols, err := icebergColumns(old)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := rowsToArrow(context.Background(), old, cols, []Row{{StructValue{int64(3), "x"}, []any{StructValue{int64(4)}, nil}, MapValue{{"a", StructValue{int64(5)}}}}})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Release()
	if !reader.Next() {
		t.Fatalf("no record: %v", reader.Err())
	}
	record := reader.RecordBatch()
	nextCols, err := icebergColumns(next)
	if err != nil {
		t.Fatal(err)
	}
	want := []any{StructValue{int64(3), "fallback"}, []any{StructValue{int64(4)}, nil}, MapValue{{"a", StructValue{int64(5)}}}}
	for i, field := range next.Fields() {
		proj, err := bindArrowProjection(record.Schema().Fields(), field, nextCols[i].Type)
		if err != nil {
			t.Fatalf("%s: %v", field.Name, err)
		}
		got, err := proj.read(record.Column(proj.index), 0)
		if err != nil || !reflect.DeepEqual(got, want[i]) {
			t.Errorf("%s got %#v, %v; want %#v", field.Name, got, err, want[i])
		}
	}
}

func TestArrowProjectionValidation(t *testing.T) {
	field := iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32}
	typ := Type{Kind: IntKind}
	p, err := bindArrowProjection(nil, field, typ)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := p.read(nil, 0); err != nil || got != nil {
		t.Fatalf("optional: %v %v", got, err)
	}
	field.Required = true
	if _, err := bindArrowProjection(nil, field, typ); !IsCode(err, InvalidOperation) {
		t.Fatalf("required: %v", err)
	}
	field.InitialDefault = int64(9)
	p, err = bindArrowProjection(nil, field, typ)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := p.read(nil, 0); err != nil || got != int64(9) {
		t.Fatalf("default: %v %v", got, err)
	}
	meta := arrow.MetadataFrom(map[string]string{"PARQUET:field_id": "1"})
	fields := []arrow.Field{{Name: "a", Type: arrow.PrimitiveTypes.Int32, Metadata: meta}, {Name: "b", Type: arrow.PrimitiveTypes.Int32, Metadata: meta}}
	if _, err := findArrowField(fields, field); !IsCode(err, InvalidOperation) {
		t.Fatalf("duplicate ID: %v", err)
	}
	if _, err := bindArrowValue(arrow.BinaryTypes.String, field, typ); !IsCode(err, Unsupported) {
		t.Fatalf("incompatible: %v", err)
	}
	for _, tc := range []struct {
		from, to arrow.DataType
		want     bool
	}{
		{arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int64, true},
		{arrow.PrimitiveTypes.Float32, arrow.PrimitiveTypes.Float64, true},
		{&arrow.Decimal128Type{Precision: 5, Scale: 2}, &arrow.Decimal128Type{Precision: 8, Scale: 2}, true},
		{&arrow.Decimal128Type{Precision: 5, Scale: 2}, &arrow.Decimal128Type{Precision: 8, Scale: 3}, false},
		{arrow.FixedWidthTypes.Date32, arrow.FixedWidthTypes.Timestamp_us, true},
		{arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int64, false},
	} {
		if got := arrowPromotion(tc.from, tc.to); got != tc.want {
			t.Errorf("%s to %s: %v", tc.from, tc.to, got)
		}
	}
}
