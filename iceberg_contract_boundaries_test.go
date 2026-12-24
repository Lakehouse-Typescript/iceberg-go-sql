package icebergsql

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	icebergcatalog "github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/hadoop"
	icebergtable "github.com/apache/iceberg-go/table"
	icebergview "github.com/apache/iceberg-go/view"
)

func TestCatalogAlterationBoundaries(t *testing.T) {
	ctx := context.Background()
	c, _ := newLocalCatalogTable(t)
	s := NewSession()
	if err := s.AttachCatalog("local", c, "db"); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"CREATE TABLE keys (id INT NOT NULL, other INT NOT NULL) TBLPROPERTIES ('commit.retry.num-retries'='0')",
		"ALTER TABLE keys SET IDENTIFIER FIELDS id, other",
		"ALTER TABLE keys DROP IDENTIFIER FIELDS id",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	raw, err := c.catalog.LoadTable(ctx, icebergtable.Identifier{"db", "keys"})
	if err != nil {
		t.Fatal(err)
	}
	other, ok := raw.Schema().FindFieldByName("other")
	ids, err := icebergIdentifierIDs(raw.Schema())
	if err != nil {
		t.Fatal(err)
	}
	if !ok || !reflect.DeepEqual(ids, []int{other.ID}) {
		t.Fatalf("remaining identifiers: %v", ids)
	}
	if err := c.AlterTable(ctx, []string{"db", "missing"}, nil, nil); !IsCode(err, NotFound) {
		t.Fatalf("missing table: %v", err)
	}
	if _, err := c.CreateTable(ctx, []string{"db", "bad"}, TableDefinition{Columns: []Column{{Name: "x", Type: Type{Kind: NullKind}}}}); err == nil {
		t.Fatal("accepted an unsupported column type")
	}
	for _, change := range []Alteration{
		{Action: "set-default", Path: []string{"missing"}, HasDefault: true, Default: int64(1)},
		{Action: "set-default", Path: []string{"id"}, HasDefault: true, Default: "bad"},
		{Action: "drop-identifiers", Names: []string{"missing"}},
	} {
		if err := c.AlterTable(ctx, []string{"db", "keys"}, []Alteration{change}, map[string]string{"owner": "test"}); err == nil {
			t.Errorf("accepted %#v", change)
		}
	}
	for _, cause := range []error{icebergtable.ErrCommitFailed, icebergtable.ErrCommitRejected} {
		failed := NewIcebergCatalog(&failingCommitCatalog{TableCatalog: c.catalog, cause: cause})
		err := failed.AlterTable(ctx, []string{"db", "keys"}, nil, map[string]string{"owner": "new"})
		if !errors.Is(err, cause) || errors.Is(cause, icebergtable.ErrCommitFailed) && !IsCode(err, Conflict) {
			t.Errorf("alteration commit %v: %v", cause, err)
		}
	}
}

func TestMaintenanceBranchAndSortBoundaries(t *testing.T) {
	ctx := context.Background()
	c, raw := newLocalCatalogTable(t)
	s := NewSession()
	if err := s.AttachCatalog("local", c, "db"); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{"INSERT INTO events VALUES (1, 'one')", "ALTER TABLE events CREATE TAG release"} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := c.catalog.LoadTable(ctx, raw.Identifier())
	if err != nil {
		t.Fatal(err)
	}
	for _, args := range []map[string]any{
		{"branch": "release"}, {"branch": "missing"},
		{"strategy": "sort"}, {"strategy": "sort", "sort_order": "("},
		{"where": 42}, {"options": MapValue{{"target-file-size-bytes", "bad"}}},
	} {
		if _, err := rewriteDataFiles(ctx, raw, args); err == nil {
			t.Errorf("accepted rewrite options %v", args)
		}
	}
	if _, err := rewritePositionDeleteFiles(ctx, raw, map[string]any{"options": 1}); !IsCode(err, InvalidArgument) {
		t.Fatalf("position delete options: %v", err)
	}
}

func TestViewSchemaAndDefinitionFailures(t *testing.T) {
	ctx := context.Background()
	local, err := hadoop.NewCatalog(ctx, "local", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestResource(t, local)
	views := &memoryViewCatalog{Catalog: local, views: make(map[string]*icebergview.View)}
	c := NewIcebergCatalog(views)
	name := []string{"db", "v"}
	def := ViewDefinition{SQL: "SELECT 1", Columns: []Column{{Name: "x", Type: Type{Kind: IntKind}}}}
	if err := c.CreateView(ctx, name, def); err != nil {
		t.Fatal(err)
	}
	bad := ViewDefinition{SQL: "SELECT 1", Columns: []Column{{Name: "x", Type: Type{Kind: NullKind}}}}
	for _, err := range []error{c.CreateView(ctx, name, bad), c.ReplaceView(ctx, name, bad)} {
		if err == nil {
			t.Fatal("accepted an unsupported view column")
		}
	}
	geom, err := iceberg.GeometryTypeOf("projjson:missing")
	if err != nil {
		t.Fatal(err)
	}
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "x", Type: geom})
	version, err := icebergview.NewVersionFromSQL(1, schema.ID, icebergview.Representation{SQL: "SELECT 1", Dialect: "spark"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	meta, err := icebergview.NewMetadata(version, schema, "memory://view", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := icebergSQLView(icebergview.New(icebergtable.Identifier(name), meta, "memory://view")); !IsCode(err, Unsupported) {
		t.Fatalf("unsupported view schema: %v", err)
	}
}

type failReloadCatalog struct {
	icebergcatalog.TableCatalog
	calls int
	err   error
}

func (c *failReloadCatalog) LoadTable(ctx context.Context, id icebergtable.Identifier) (*icebergtable.Table, error) {
	c.calls++
	if c.calls > 1 {
		return nil, c.err
	}
	return c.TableCatalog.LoadTable(ctx, id)
}

func TestProcedureReloadAndRegistrationMetadata(t *testing.T) {
	ctx := context.Background()
	c, raw := newLocalCatalogTable(t)
	s := NewSession()
	if err := s.AttachCatalog("local", c, "db"); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"INSERT INTO events VALUES (1, 'one')", "ALTER TABLE events CREATE BRANCH audit",
		"INSERT INTO events VALUES (2, 'two')", "ALTER TABLE events CREATE TAG latest",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	boom := errors.New("catalog reload failed")
	failed := NewIcebergCatalog(&failReloadCatalog{TableCatalog: c.catalog, err: boom})
	call := ProcedureCall{Name: "fast_forward", DefaultNamespace: []string{"db"}, Arguments: []ProcedureArgument{
		{Value: "events"}, {Value: "audit"}, {Value: "latest"},
	}}
	if _, err := failed.CallProcedure(ctx, call); !errors.Is(err, boom) {
		t.Fatalf("reload after fast-forward: %v", err)
	}
	raw, err := c.catalog.LoadTable(ctx, raw.Identifier())
	if err != nil || raw.Metadata().SnapshotByName("audit").SnapshotID != raw.Metadata().SnapshotByName("latest").SnapshotID {
		t.Fatalf("fast-forward was not committed: %v", err)
	}
	meta := &snapshotContractMetadata{Metadata: raw.Metadata(), snapshots: []icebergtable.Snapshot{{
		SnapshotID: 42, Summary: &icebergtable.Summary{Properties: iceberg.Properties{"total-records": "bad", "total-data-files": "-1"}},
	}}}
	table := icebergtable.New(raw.Identifier(), meta, raw.MetadataLocation(), nil, nil)
	register := NewIcebergCatalog(&registeringTestCatalog{TableCatalog: c.catalog, table: table})
	r, err := register.CallProcedure(ctx, ProcedureCall{Name: "register_table", Arguments: []ProcedureArgument{{Value: "copy"}, {Value: "metadata.json"}}})
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{int64(42), nil, nil}}) {
		t.Fatalf("registration summary: %#v, %v", r, err)
	}
	for _, arg := range []ProcedureArgument{{Name: "ref", Value: 1}, {Name: "snapshot_id", Value: "bad"}} {
		_, err := c.CallProcedure(ctx, ProcedureCall{Name: "set_current_snapshot", DefaultNamespace: []string{"db"},
			Arguments: []ProcedureArgument{{Value: "events"}, arg}})
		if !IsCode(err, InvalidArgument) {
			t.Errorf("%s: %v", arg.Name, err)
		}
	}
}

func TestProjectionAndNestedDefaultsBoundaries(t *testing.T) {
	p := iceberg.PrimitiveTypes
	integer := Type{Kind: IntKind}
	field := iceberg.NestedField{ID: 1, Name: "x", Type: p.Int32, InitialDefault: "bad"}
	if _, err := bindArrowProjection(nil, field, integer); !IsCode(err, InvalidCast) {
		t.Fatalf("bad initial default: %v", err)
	}
	geom, err := iceberg.GeometryTypeOf("projjson:missing")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bindArrowValue(arrow.BinaryTypes.Binary, iceberg.NestedField{ID: 1, Name: "geometry", Type: geom}, Type{Kind: BinaryKind}); err == nil {
		t.Fatal("accepted unsupported geometry")
	}
	b := array.NewUint64Builder(memory.DefaultAllocator)
	b.Append(1)
	a := b.NewArray()
	b.Release()
	defer a.Release()
	projection := arrowProjection{index: 0, typ: integer}
	if _, err := projection.read(a, 0); !IsCode(err, Unsupported) {
		t.Fatalf("bad physical value: %v", err)
	}
	key := iceberg.NewStructType(iceberg.NestedField{ID: 3, Name: "key", Type: p.String})
	val := iceberg.NewStructType(iceberg.NestedField{ID: 5, Name: "value", Type: p.Int32})
	nested := iceberg.NewMapType(2, key, 4, iceberg.NewListType(6, val, false), false)
	for _, id := range []int{3, 5} {
		typ, found := replaceNestedDefault(nested, id, int64(7))
		if !found || typ == nil {
			t.Errorf("nested default for field %d was not found", id)
		}
	}
}
