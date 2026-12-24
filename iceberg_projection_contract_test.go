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
