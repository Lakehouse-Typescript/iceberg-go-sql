package icebergsql

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/apache/iceberg-go"
	icebergcatalog "github.com/apache/iceberg-go/catalog"
	icebergtable "github.com/apache/iceberg-go/table"
)

func TestIcebergFieldDefinitions(t *testing.T) {
	i := Type{Kind: IntKind}
	s := Type{Kind: StringKind}
	for _, typ := range []Type{
		{Kind: BooleanKind}, i, {Kind: LongKind}, {Kind: FloatKind}, {Kind: DoubleKind}, s,
		{Kind: BinaryKind}, {Kind: BinaryKind, Length: 4}, {Kind: DecimalKind, Precision: 12, Scale: 3},
		{Kind: DateKind}, {Kind: TimeKind}, {Kind: TimestampKind}, {Kind: TimestampTZKind},
		{Kind: TimestampNSKind}, {Kind: TimestampTZNSKind}, {Kind: UUIDKind}, {Kind: VariantKind},
		{Kind: ArrayKind, Element: &i}, {Kind: MapKind, Key: &s, Value: &i},
		{Kind: StructKind, Fields: []Column{{Name: "x", Type: i, Nullable: true}}},
	} {
		id := 1
		physical, err := icebergFieldType(typ, &id)
		if err != nil {
			t.Errorf("%s: %v", typ, err)
			continue
		}
		got, err := icebergType(physical)
		if err != nil || !reflect.DeepEqual(got, typ) {
			t.Errorf("%s: got %#v, %v", typ, got, err)
		}
	}
	for _, typ := range []Type{
		{Kind: NullKind}, {Kind: ArrayKind}, {Kind: MapKind},
		{Kind: ArrayKind, Element: &Type{Kind: NullKind}},
		{Kind: MapKind, Key: &Type{Kind: NullKind}, Value: &i},
		{Kind: MapKind, Key: &s, Value: &Type{Kind: NullKind}},
		{Kind: StructKind, Fields: []Column{{Name: "x", Type: Type{Kind: NullKind}}}},
	} {
		id := 1
		if _, err := icebergFieldType(typ, &id); !IsCode(err, Unsupported) {
			t.Errorf("%s: %v", typ, err)
		}
	}
	id := 1
	if _, err := icebergFields([]Column{{Name: "", Type: i}}, &id); !IsCode(err, InvalidArgument) {
		t.Fatalf("invalid columns: %v", err)
	}
	if _, err := icebergFields([]Column{{Name: "x", Type: i, HasDefault: true, Default: "bad"}}, &id); !IsCode(err, InvalidCast) {
		t.Fatalf("invalid default: %v", err)
	}
	fields, err := icebergFields([]Column{{Name: "x", Type: i, HasDefault: true, Default: int64(4)}, {Name: "y", Type: s, Nullable: true}}, &id)
	if err != nil || len(fields) != 2 || !fields[0].Required || fields[0].WriteDefault == nil || fields[1].Required {
		t.Fatalf("fields: %#v, %v", fields, err)
	}
}

func TestPartitionDefinitions(t *testing.T) {
	p := iceberg.PrimitiveTypes
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: p.Int32}, iceberg.NestedField{ID: 2, Name: "day", Type: p.Date})
	for _, f := range []PartitionField{
		{Transform: "identity", Source: "id"}, {Transform: "bucket", Source: "id", Width: 4},
		{Transform: "truncate", Source: "id", Width: 3}, {Transform: "years", Source: "day"},
		{Transform: "months", Source: "day"}, {Transform: "days", Source: "day"}, {Transform: "hours", Source: "day"},
	} {
		if _, err := partitionTransform(f); err != nil {
			t.Errorf("%v: %v", f, err)
		}
	}
	for _, f := range []PartitionField{{Transform: "bucket"}, {Transform: "truncate"}, {Transform: "unknown"}} {
		if _, err := partitionTransform(f); err == nil {
			t.Errorf("accepted %v", f)
		}
	}
	spec, err := partitionSpec(schema, []PartitionField{{Transform: "identity", Source: "id"}, {Transform: "bucket", Source: "id", Width: 4}, {Transform: "day", Source: "day"}})
	if err != nil || spec == nil {
		t.Fatalf("spec: %v, %v", spec, err)
	}
	if spec, err := partitionSpec(schema, nil); err != nil || spec != nil {
		t.Fatalf("empty spec: %v, %v", spec, err)
	}
	for _, fields := range [][]PartitionField{
		{{Transform: "identity", Source: "missing"}},
		{{Transform: "bucket", Source: "id", Width: 0}},
		{{Transform: "day", Source: "id"}},
		{{Transform: "identity", Source: "id"}, {Transform: "identity", Source: "id"}},
	} {
		if _, err := partitionSpec(schema, fields); err == nil {
			t.Errorf("accepted %v", fields)
		}
	}
}

func TestCatalogErrorMapping(t *testing.T) {
	unknown := errors.New("catalog unavailable")
	for _, tc := range []struct {
		err  error
		code ErrorCode
	}{
		{iceberg.ErrNotImplemented, Unsupported}, {icebergcatalog.ErrTableAlreadyExists, AlreadyExists},
		{icebergcatalog.ErrNamespaceAlreadyExists, AlreadyExists}, {icebergcatalog.ErrViewAlreadyExists, AlreadyExists},
		{icebergcatalog.ErrNoSuchTable, NotFound}, {icebergcatalog.ErrNoSuchNamespace, NotFound}, {icebergcatalog.ErrNoSuchView, NotFound},
	} {
		if got := catalogError(tc.err); !IsCode(got, tc.code) || !errors.Is(got, tc.err) {
			t.Errorf("%v: %v", tc.err, got)
		}
	}
	if catalogError(nil) != nil || !errors.Is(catalogError(unknown), unknown) {
		t.Fatal("unexpected catalog error mapping")
	}
}

type tableOnlyCatalog struct{ icebergcatalog.TableCatalog }

func TestCatalogCapabilities(t *testing.T) {
	ctx := context.Background()
	cat := NewIcebergCatalog(tableOnlyCatalog{})
	for _, err := range []error{
		cat.CreateNamespace(ctx, []string{"db"}, nil),
		cat.DropNamespace(ctx, []string{"db"}),
		cat.AlterNamespaceProperties(ctx, []string{"db"}, nil, nil),
		cat.DropView(ctx, []string{"db", "v"}),
		cat.CreateView(ctx, []string{"db", "v"}, ViewDefinition{}),
		cat.ReplaceView(ctx, []string{"db", "v"}, ViewDefinition{}),
		cat.AlterViewProperties(ctx, []string{"db", "v"}, nil, nil, false),
	} {
		if !IsCode(err, Unsupported) {
			t.Errorf("unsupported capability: %v", err)
		}
	}
	if views, err := cat.ListViews(ctx, []string{"db"}); err != nil || len(views) != 0 {
		t.Fatalf("views: %v, %v", views, err)
	}
	if _, err := cat.ListNamespaces(ctx, nil); !IsCode(err, Unsupported) {
		t.Fatalf("namespaces: %v", err)
	}
	if _, err := cat.ListTables(ctx, nil); !IsCode(err, InvalidArgument) {
		t.Fatalf("tables: %v", err)
	}
	if _, err := (*IcebergCatalog)(nil).CreateTable(ctx, nil, TableDefinition{}); !IsCode(err, InvalidArgument) {
		t.Fatalf("nil catalog: %v", err)
	}
}

func TestNestedDefaultReplacement(t *testing.T) {
	p := iceberg.PrimitiveTypes
	child := func(id int) *iceberg.StructType {
		return iceberg.NewStructType(iceberg.NestedField{ID: id, Name: "x", Type: p.Int32, WriteDefault: int32(1)})
	}
	fields := []iceberg.NestedField{
		{ID: 1, Name: "struct", Type: child(2)},
		{ID: 3, Name: "list", Type: iceberg.NewListType(4, child(5), false)},
		{ID: 6, Name: "map", Type: iceberg.NewMapType(7, child(8), 9, child(10), false)},
	}
	for _, id := range []int{2, 5, 8, 10} {
		updated, ok := replaceFieldDefault(fields, id, int32(9))
		if !ok {
			t.Fatalf("field %d not found", id)
		}
		field, ok := iceberg.NewSchema(0, updated...).FindFieldByID(id)
		if !ok || field.WriteDefault != int32(9) {
			t.Fatalf("field %d: %#v", id, field)
		}
		original, _ := iceberg.NewSchema(0, fields...).FindFieldByID(id)
		if original.WriteDefault != int32(1) {
			t.Fatalf("original field changed: %#v", original)
		}
	}
	if _, ok := replaceFieldDefault(fields, 100, nil); ok {
		t.Fatal("unexpected field")
	}
}

func TestReferenceValidation(t *testing.T) {
	catalog, table := newLocalCatalogTable(t)
	ctx := context.Background()
	for _, change := range []ReferenceChange{
		{Action: "create", Kind: "bad", Name: "x"},
		{Action: "create", Kind: "tag"},
		{Action: "bad", Kind: "tag", Name: "x"},
		{Action: "create", Kind: "tag", Name: "x"},
		{Action: "drop", Kind: "branch", Name: "missing"},
	} {
		if err := catalog.AlterReference(ctx, table.Identifier(), change); err == nil {
			t.Errorf("accepted %#v", change)
		}
	}
	s := NewSession()
	if err := s.AttachCatalog("local", catalog, "db"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(ctx, "INSERT INTO events VALUES (1, 'a')"); err != nil {
		t.Fatal(err)
	}
	if err := catalog.AlterReference(ctx, table.Identifier(), ReferenceChange{Action: "create", Kind: "tag", Name: "first"}); err != nil {
		t.Fatal(err)
	}
	negative := int64(-1)
	for _, tc := range []struct {
		change ReferenceChange
		code   ErrorCode
	}{
		{ReferenceChange{Action: "create", Kind: "tag", Name: "first"}, AlreadyExists},
		{ReferenceChange{Action: "drop", Kind: "branch", Name: "first"}, InvalidArgument},
		{ReferenceChange{Action: "drop", Kind: "branch", Name: icebergtable.MainBranch}, InvalidOperation},
		{ReferenceChange{Action: "create", Kind: "tag", Name: "bad", MaxSnapshotAgeMillis: &negative}, InvalidArgument},
		{ReferenceChange{Action: "create", Kind: "tag", Name: "bad", SnapshotID: ptrInt64(123)}, NotFound},
	} {
		if err := catalog.AlterReference(ctx, table.Identifier(), tc.change); !IsCode(err, tc.code) {
			t.Errorf("%#v: %v", tc.change, err)
		}
	}
	if err := catalog.AlterReference(ctx, table.Identifier(), ReferenceChange{Action: "drop", Kind: "tag", Name: "missing", IfExists: true}); err != nil {
		t.Fatal(err)
	}
}
