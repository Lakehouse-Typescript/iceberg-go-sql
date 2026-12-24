package icebergsql

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/apache/iceberg-go"
	icebergio "github.com/apache/iceberg-go/io"
	icebergtable "github.com/apache/iceberg-go/table"
)

type namespaceLookupFailure struct {
	parentLookupFailure
}

func (c namespaceLookupFailure) NamespaceExists(context.Context, []string) (bool, error) {
	return false, c.err
}

func TestCatalogCapabilityFailures(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("catalog unavailable")
	for _, c := range []*IcebergCatalog{nil, NewIcebergCatalog(nil)} {
		if _, err := c.NamespaceExists(ctx, []string{"db"}); !IsCode(err, InvalidArgument) {
			t.Errorf("nil namespace catalog: %v", err)
		}
	}
	limited := NewIcebergCatalog(tableOnlyCatalog{})
	if _, err := limited.NamespaceExists(ctx, []string{"db"}); !IsCode(err, Unsupported) {
		t.Fatalf("namespace capability: %v", err)
	}
	if _, err := limited.CallProcedure(ctx, ProcedureCall{Name: "register_table", Arguments: []ProcedureArgument{{Value: "db.t"}, {Value: "metadata.json"}}}); !IsCode(err, Unsupported) {
		t.Fatalf("registration capability: %v", err)
	}
	s := NewSession()
	if err := s.AttachCatalog("local", &ddlTestCatalog{}, "db"); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		sql  string
		code ErrorCode
	}{
		{"USE CATALOG local.extra", InvalidArgument},
		{"USE db", Unsupported},
		{"CREATE NAMESPACE db", Unsupported},
		{"DROP NAMESPACE db", Unsupported},
		{"ALTER NAMESPACE db SET DBPROPERTIES ('owner' = 'me')", Unsupported},
		{"ALTER TABLE t CREATE TAG release", Unsupported},
		{"CREATE VIEW v AS SELECT 1 AS x", Unsupported},
		{"ALTER VIEW v SET TBLPROPERTIES ('owner' = 'me')", Unsupported},
		{"CALL other.proc()", InvalidArgument},
		{"CALL local.other.proc()", InvalidArgument},
		{"CALL a.b.c.d()", InvalidArgument},
		{"CALL missing.system.proc()", NotFound},
		{"CALL system.proc()", Unsupported},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			if _, err := s.Exec(ctx, tc.sql); !IsCode(err, tc.code) {
				t.Fatalf("got %v, want %s", err, tc.code)
			}
		})
	}
	failed := NewSession()
	if err := failed.AttachCatalog("local", namespaceLookupFailure{parentLookupFailure{boom}}, "db"); err != nil {
		t.Fatal(err)
	}
	if _, err := failed.Exec(ctx, "USE db"); !errors.Is(err, boom) {
		t.Fatalf("namespace lookup: %v", err)
	}
	c, _ := newLocalCatalogTable(t)
	real := NewSession()
	if err := real.AttachCatalog("local", c, "db"); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"CALL system.ancestors_of(missing)",
		"CALL system.ancestors_of(CAST('bad' AS INT))",
		"CALL system.ancestors_of('bad.')",
		"CALL system.register_table('events', 42)",
		"CALL system.ancestors_of('missing')",
	} {
		if _, err := real.Exec(ctx, sql); err == nil {
			t.Errorf("accepted %s", sql)
		}
	}
}

func TestDDLPlannerInvalidOperations(t *testing.T) {
	s := NewSession()
	if err := s.AttachCatalog("local", &ddlTestCatalog{}, "db"); err != nil {
		t.Fatal(err)
	}
	p, e, err := s.newPlanner(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		stmt *ddlStatement
		code ErrorCode
	}{
		{&ddlStatement{action: "create-table", name: []string{"t"}}, InvalidArgument},
		{&ddlStatement{action: "unknown", name: []string{"t"}}, Unsupported},
	} {
		if _, err := p.executeDDL(tc.stmt, e); !IsCode(err, tc.code) {
			t.Errorf("%s: %v", tc.stmt.action, err)
		}
	}
	if _, err := NewSession().Exec(t.Context(), "DROP TABLE t"); !IsCode(err, InvalidOperation) {
		t.Fatalf("unattached catalog: %v", err)
	}
}

func TestIcebergDefaultAlterationContracts(t *testing.T) {
	ctx := context.Background()
	c, _ := newLocalCatalogTable(t)
	s := NewSession()
	if err := s.AttachCatalog("local", c, "db"); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"CREATE TABLE defaults (id INT NOT NULL, label STRING DEFAULT 'first', payload STRUCT<x:INT>) TBLPROPERTIES ('format-version'='3')",
		"ALTER TABLE defaults ALTER COLUMN label SET DEFAULT 'first'",
		"ALTER TABLE defaults ALTER COLUMN label SET DEFAULT 'second'",
		"ALTER TABLE defaults ALTER COLUMN label SET DEFAULT 'second'",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	for _, change := range []Alteration{
		{Action: "drop-default", Path: []string{"id"}},
		{Action: "set-default", Path: []string{"payload"}, Default: int64(1), HasDefault: true},
	} {
		if err := c.AlterTable(ctx, []string{"db", "defaults"}, []Alteration{change}, nil); err == nil {
			t.Errorf("accepted %#v", change)
		}
	}
	change := Alteration{Action: "set-default", Path: []string{"label"}, Default: "third", HasDefault: true}
	if err := c.AlterTable(ctx, []string{"db", "defaults"}, []Alteration{change}, map[string]string{"owner": "me"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(ctx, "INSERT INTO defaults (id) VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	r, err := s.Query(ctx, "SELECT id, label FROM defaults")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{int64(1), "third"}}) {
		t.Fatalf("default after combined alteration: %#v, %v", r, err)
	}
}

type snapshotContractMetadata struct {
	icebergtable.Metadata
	snapshots []icebergtable.Snapshot
}

func (m *snapshotContractMetadata) Snapshots() []icebergtable.Snapshot      { return m.snapshots }
func (m *snapshotContractMetadata) CurrentSnapshot() *icebergtable.Snapshot { return &m.snapshots[0] }
func (m *snapshotContractMetadata) SnapshotByID(id int64) *icebergtable.Snapshot {
	for i := range m.snapshots {
		if m.snapshots[i].SnapshotID == id {
			return &m.snapshots[i]
		}
	}
	return nil
}

func TestProcedureSnapshotMetadataFailures(t *testing.T) {
	ctx := context.Background()
	c, raw := newLocalCatalogTable(t)
	fs, err := raw.FS(ctx)
	if err != nil {
		t.Fatal(err)
	}
	parent := int64(1)
	summary := &icebergtable.Summary{Properties: iceberg.Properties{"wap.id": "duplicate"}}
	meta := &snapshotContractMetadata{Metadata: raw.Metadata(), snapshots: []icebergtable.Snapshot{
		{SnapshotID: 1, ParentSnapshotID: &parent, Summary: summary},
		{SnapshotID: 2, Summary: summary},
	}}
	table := icebergtable.New(raw.Identifier(), meta, raw.MetadataLocation(), func(context.Context) (icebergio.IO, error) { return fs, nil }, nil)
	fake := NewIcebergCatalog(&schemaRefreshCatalog{TableCatalog: c.catalog, table: table})
	call := func(ctx context.Context, name string, args ...ProcedureArgument) error {
		_, err := fake.CallProcedure(ctx, ProcedureCall{Name: name, Arguments: args, DefaultNamespace: []string{"db"}})
		return err
	}
	if err := call(ctx, "ancestors_of", ProcedureArgument{Value: "events"}); !IsCode(err, InvalidOperation) {
		t.Fatalf("cyclic ancestry: %v", err)
	}
	if err := call(ctx, "publish_changes", ProcedureArgument{Value: "events"}, ProcedureArgument{Value: "duplicate"}); !IsCode(err, InvalidArgument) {
		t.Fatalf("duplicate WAP ID: %v", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := call(cancelled, "ancestors_of", ProcedureArgument{Value: "events"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled ancestry: %v", err)
	}
}
