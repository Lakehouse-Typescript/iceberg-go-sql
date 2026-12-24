package icebergsql

import (
	"context"
	"reflect"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog/hadoop"
	icebergtable "github.com/apache/iceberg-go/table"
	icebergview "github.com/apache/iceberg-go/view"
)

func TestViewDefinitionsAndSchemaChanges(t *testing.T) {
	ctx := context.Background()
	integer := Type{Kind: IntKind}
	for _, def := range []ViewDefinition{
		{SQL: "SELECT 1"},
		{SQL: "SELECT ?", Columns: []Column{{Name: "x", Type: integer}}},
		{SQL: "DROP TABLE x", Columns: []Column{{Name: "x", Type: integer}}},
		{SQL: "SELECT (", Columns: []Column{{Name: "x", Type: integer}}},
		{SQL: "SELECT 1", Columns: []Column{{Name: "x", Type: integer}, {Name: "X", Type: integer}}},
	} {
		if _, err := NewView(def); err == nil {
			t.Errorf("accepted %#v", def)
		}
	}
	s := NewSession()
	for _, tc := range []struct {
		name, sql string
		cols      []Column
		code      ErrorCode
	}{
		{"width", "SELECT 1, 2", []Column{{Name: "x", Type: integer}}, InvalidOperation},
		{"cycle", "SELECT * FROM cycle", []Column{{Name: "x", Type: integer}}, InvalidOperation},
		{"catalog", "SELECT * FROM missing", []Column{{Name: "x", Type: integer}}, InvalidOperation},
	} {
		def := ViewDefinition{SQL: tc.sql, Columns: tc.cols}
		if tc.name == "catalog" {
			def.DefaultCatalog = "missing_catalog"
		}
		view, err := NewView(def)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Register(tc.name, view); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Query(ctx, "SELECT * FROM "+tc.name); !IsCode(err, tc.code) {
			t.Errorf("%s: %v", tc.name, err)
		}
		if _, err := view.Scan(ctx, ScanRequest{}); !IsCode(err, InvalidOperation) {
			t.Errorf("direct scan: %v", err)
		}
	}
	view, err := NewView(ViewDefinition{SQL: "SELECT 1", Columns: []Column{{Name: "x", Type: Type{Kind: LongKind}}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Register("widened", view); err != nil {
		t.Fatal(err)
	}
	r, err := s.Query(ctx, "SELECT x FROM widened")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{int64(1)}}) {
		t.Fatalf("widened view: %#v, %v", r, err)
	}
}

func TestIcebergViewMetadataAndProperties(t *testing.T) {
	if _, err := icebergSQLView(nil); !IsCode(err, InvalidOperation) {
		t.Fatalf("nil view: %v", err)
	}
	p := iceberg.PrimitiveTypes
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "x", Type: p.Int32})
	version, err := icebergview.NewVersionFromSQL(1, schema.ID, icebergview.Representation{SQL: "SELECT 1", Dialect: "trino"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	meta, err := icebergview.NewMetadata(version, schema, "memory://view", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := icebergSQLView(icebergview.New(icebergtable.Identifier{"db", "v"}, meta, "memory://view")); !IsCode(err, Unsupported) {
		t.Fatalf("non-Spark view: %v", err)
	}
	if _, _, err := icebergViewDefinition(ViewDefinition{Columns: []Column{{Name: "x", Type: Type{Kind: NullKind}}}}); err == nil {
		t.Fatal("accepted unsupported view type")
	}
	local, err := hadoop.NewCatalog(context.Background(), "local", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestResource(t, local)
	catalog := &memoryViewCatalog{Catalog: local, views: make(map[string]*icebergview.View)}
	c := NewIcebergCatalog(catalog)
	ctx := context.Background()
	name := []string{"db", "v"}
	def := ViewDefinition{SQL: "SELECT 1", Columns: []Column{{Name: "x", Type: Type{Kind: IntKind}}}, Properties: map[string]string{"owner": "one"}}
	if err := c.CreateView(ctx, name, def); err != nil {
		t.Fatal(err)
	}
	def.Properties = map[string]string{"owner": "two"}
	if err := c.ReplaceView(ctx, name, def); err != nil {
		t.Fatal(err)
	}
	if err := c.AlterViewProperties(ctx, name, nil, []string{"missing"}, false); !IsCode(err, InvalidArgument) {
		t.Fatalf("missing property: %v", err)
	}
	if err := c.AlterViewProperties(ctx, name, map[string]string{"tag": "v"}, []string{"owner"}, true); err != nil {
		t.Fatal(err)
	}
	if err := c.ReplaceView(ctx, []string{"db", "missing"}, def); !IsCode(err, NotFound) {
		t.Fatalf("missing view: %v", err)
	}
}
