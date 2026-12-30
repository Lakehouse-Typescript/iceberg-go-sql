package icebergsql

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	icebergio "github.com/apache/iceberg-go/io"
	icebergtable "github.com/apache/iceberg-go/table"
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

type nativeSchemaMetadata struct {
	icebergtable.Metadata
	schema *iceberg.Schema
}

func (m *nativeSchemaMetadata) Schemas() []*iceberg.Schema     { return []*iceberg.Schema{m.schema} }
func (m *nativeSchemaMetadata) CurrentSchema() *iceberg.Schema { return m.schema }

func TestNativeDefaultScanMetadata(t *testing.T) {
	ctx := context.Background()
	_, raw := newLocalCatalogTable(t)
	fs, err := raw.FS(ctx)
	if err != nil {
		t.Fatal(err)
	}
	makeTable := func(schema *iceberg.Schema) *icebergtable.Table {
		return icebergtable.New(raw.Identifier(), &nativeSchemaMetadata{Metadata: raw.Metadata(), schema: schema},
			raw.MetadataLocation(), func(context.Context) (icebergio.IO, error) { return fs, nil }, nil)
	}
	schema := iceberg.NewSchema(3, iceberg.NestedField{
		ID: 1, Name: "day", Type: iceberg.PrimitiveTypes.Date, InitialDefault: "1970-01-02", WriteDefault: "1970-01-03",
	})
	original := makeTable(schema)
	native, err := tableForNativeDefaults(original)
	if err != nil || native == original {
		t.Fatalf("native defaults: %v", err)
	}
	meta := native.Metadata()
	schemas := meta.Schemas()
	if len(schemas) != 1 || !reflect.DeepEqual(schemas[0], meta.CurrentSchema()) ||
		schemas[0].Field(0).InitialDefault != iceberg.Date(1) || schemas[0].Field(0).WriteDefault != iceberg.Date(2) {
		t.Fatalf("native schema: %#v", schemas)
	}
	schemas[0] = nil
	if meta.Schemas()[0] == nil || original.Schema().Field(0).InitialDefault != "1970-01-02" {
		t.Fatal("scan metadata modified the stored schema")
	}
	bad := iceberg.NewSchema(3, iceberg.NestedField{
		ID: 1, Name: "day", Type: iceberg.PrimitiveTypes.Date, InitialDefault: "invalid",
	})
	if _, err := selectedScan(makeTable(bad), nil); !IsCode(err, InvalidCast) {
		t.Fatalf("invalid scan default: %v", err)
	}
}

func TestNestedArrowFieldIDsAndErrors(t *testing.T) {
	p := iceberg.PrimitiveTypes
	integer, text := Type{Kind: IntKind}, Type{Kind: StringKind}
	idField := func(name string, typ arrow.DataType, id string) arrow.Field {
		return arrow.Field{Name: name, Type: typ, Metadata: arrow.MetadataFrom(map[string]string{"PARQUET:field_id": id})}
	}
	list := iceberg.NewListType(2, p.Int32, false)
	mapping := iceberg.NewMapType(2, p.String, 3, p.Int32, false)
	for _, tc := range []struct {
		field    iceberg.NestedField
		typ      Type
		physical arrow.DataType
	}{
		{iceberg.NestedField{ID: 1, Name: "list", Type: list}, Type{Kind: ArrayKind, Element: &integer},
			arrow.ListOfField(idField("item", arrow.PrimitiveTypes.Int32, "9"))},
		{iceberg.NestedField{ID: 1, Name: "map", Type: mapping}, Type{Kind: MapKind, Key: &text, Value: &integer},
			arrow.MapOfFields(idField("key", arrow.BinaryTypes.String, "9"), idField("value", arrow.PrimitiveTypes.Int32, "3"))},
		{iceberg.NestedField{ID: 1, Name: "map", Type: mapping}, Type{Kind: MapKind, Key: &text, Value: &integer},
			arrow.MapOfFields(idField("key", arrow.BinaryTypes.String, "2"), idField("value", arrow.PrimitiveTypes.Int32, "9"))},
	} {
		if _, err := bindArrowValue(tc.physical, tc.field, tc.typ); !IsCode(err, Unsupported) {
			t.Errorf("%s: %v", tc.field.Name, err)
		}
	}
	for _, tc := range []struct {
		typ      Type
		field    iceberg.NestedField
		physical arrow.DataType
	}{
		{Type{Kind: ArrayKind, Element: &integer}, iceberg.NestedField{Type: list},
			arrow.ListOf(arrow.BinaryTypes.String)},
		{Type{Kind: MapKind, Key: &text, Value: &integer}, iceberg.NestedField{Type: mapping},
			arrow.MapOf(arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int32)},
		{Type{Kind: MapKind, Key: &text, Value: &integer}, iceberg.NestedField{Type: mapping},
			arrow.MapOf(arrow.BinaryTypes.String, arrow.BinaryTypes.String)},
	} {
		if _, err := bindArrowValue(tc.physical, tc.field, tc.typ); !IsCode(err, Unsupported) {
			t.Errorf("%s: %v", tc.typ, err)
		}
	}
	field := iceberg.NestedField{ID: 1, Name: "x", Type: p.Int32}
	duplicate := []arrow.Field{idField("a", arrow.PrimitiveTypes.Int32, "1"), idField("b", arrow.PrimitiveTypes.Int32, "1")}
	if _, err := bindArrowProjection(duplicate, field, integer); !IsCode(err, InvalidOperation) {
		t.Fatalf("duplicate field ID: %v", err)
	}
}

func TestNestedArrowReadPropagation(t *testing.T) {
	integer, text := Type{Kind: IntKind}, Type{Kind: StringKind}
	for _, tc := range []struct {
		physical   arrow.DataType
		fill       func(array.Builder)
		projection arrowProjection
	}{
		{arrow.ListOf(arrow.PrimitiveTypes.Int16), func(b array.Builder) {
			x := testType[*array.ListBuilder](t, b)
			x.Append(true)
			testType[*array.Int16Builder](t, x.ValueBuilder()).Append(1)
		}, arrowProjection{index: 0, element: &arrowProjection{index: 0, typ: integer}}},
		{arrow.MapOf(arrow.PrimitiveTypes.Int16, arrow.PrimitiveTypes.Int32), func(b array.Builder) {
			x := testType[*array.MapBuilder](t, b)
			x.Append(true)
			testType[*array.Int16Builder](t, x.KeyBuilder()).Append(1)
			testType[*array.Int32Builder](t, x.ItemBuilder()).Append(2)
		}, arrowProjection{index: 0, key: &arrowProjection{index: 0, typ: integer}, value: &arrowProjection{index: 0, typ: integer}}},
		{arrow.StructOf(arrow.Field{Name: "x", Type: arrow.PrimitiveTypes.Int16}), func(b array.Builder) {
			x := testType[*array.StructBuilder](t, b)
			x.Append(true)
			testType[*array.Int16Builder](t, x.FieldBuilder(0)).Append(1)
		}, arrowProjection{index: 0, typ: Type{Kind: StructKind}, fields: []arrowProjection{{index: 0, typ: integer}}}},
		{arrow.BinaryTypes.String, func(b array.Builder) {
			testType[*array.StringBuilder](t, b).Append("bad")
		}, arrowProjection{index: 0, typ: integer}},
	} {
		b := array.NewBuilder(memory.DefaultAllocator, tc.physical)
		tc.fill(b)
		a := b.NewArray()
		b.Release()
		_, err := tc.projection.read(a, 0)
		a.Release()
		if err == nil {
			t.Errorf("%s: expected read failure", tc.physical)
		}
	}
	b := array.NewBuilder(memory.DefaultAllocator, arrow.PrimitiveTypes.Int16)
	defer b.Release()
	if err := appendArrow(b, "abc", text); err == nil || !strings.Contains(err.Error(), "unsupported Arrow builder") {
		t.Errorf("unsupported builder: %v", err)
	}
}

func TestIcebergScanFilesystemFailure(t *testing.T) {
	ctx := context.Background()
	c, raw := newLocalCatalogTable(t)
	s := NewSession()
	if err := s.AttachCatalog("local", c, "db"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(ctx, "INSERT INTO events VALUES (1, 'one')"); err != nil {
		t.Fatal(err)
	}
	raw, err := c.catalog.LoadTable(ctx, raw.Identifier())
	if err != nil {
		t.Fatal(err)
	}
	boom := errors.New("filesystem unavailable")
	broken := icebergtable.New(raw.Identifier(), raw.Metadata(), raw.MetadataLocation(),
		func(context.Context) (icebergio.IO, error) { return nil, boom }, nil)
	table, err := NewIcebergTable(broken)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := table.Scan(ctx, ScanRequest{}); !errors.Is(err, boom) {
		t.Fatalf("scan: %v", err)
	}
	snapshot, err := table.Snapshot(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := testType[*icebergSnapshot](t, snapshot).scanNestedVariants(ctx, []int{0}); !errors.Is(err, boom) {
		t.Fatalf("nested scan: %v", err)
	}
}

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
