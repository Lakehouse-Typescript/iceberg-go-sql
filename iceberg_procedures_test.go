package icebergsql

import (
	"context"
	"reflect"
	"testing"

	icebergcatalog "github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/hadoop"
	icebergtable "github.com/apache/iceberg-go/table"
)

type registeringTestCatalog struct {
	icebergcatalog.TableCatalog
	table    *icebergtable.Table
	ident    icebergtable.Identifier
	location string
}

func (c *registeringTestCatalog) RegisterTable(_ context.Context, ident icebergtable.Identifier, location string) (*icebergtable.Table, error) {
	c.ident, c.location = ident, location
	return c.table, nil
}

func TestIcebergRegistrationUpgradeAndAncestors(t *testing.T) {
	ctx := context.Background()
	cat, err := hadoop.NewCatalog(ctx, "local", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestResource(t, cat)
	s := NewSession()
	if err := s.AttachCatalog("local", NewIcebergCatalog(cat), "db"); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"CREATE NAMESPACE db",
		"CREATE TABLE events (id INT) TBLPROPERTIES ('format-version'='2')",
		"INSERT INTO events VALUES (1)",
		"INSERT INTO events VALUES (2)",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	table, err := cat.LoadTable(ctx, icebergtable.Identifier{"db", "events"})
	if err != nil {
		t.Fatal(err)
	}
	snap := table.Metadata().CurrentSnapshot()
	if snap == nil || snap.ParentSnapshotID == nil {
		t.Fatal("missing snapshot ancestry")
	}
	r, err := s.Query(ctx, "CALL local.system.ancestors_of('events')")
	if err != nil || len(r.Rows) != 2 || r.Rows[0][0] != snap.SnapshotID || r.Rows[1][0] != *snap.ParentSnapshotID {
		t.Fatalf("ancestors: %#v, %v", r, err)
	}
	r, err = s.Query(ctx, "CALL local.system.ancestors_of('events', $1)", *snap.ParentSnapshotID)
	if err != nil || len(r.Rows) != 1 {
		t.Fatalf("ancestor: %#v, %v", r, err)
	}
	r, err = s.Query(ctx, "CALL local.system.upgrade_table('events', 3)")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{int64(2), int64(3)}}) {
		t.Fatalf("upgrade: %#v, %v", r, err)
	}
	table, err = cat.LoadTable(ctx, icebergtable.Identifier{"db", "events"})
	if err != nil || table.Metadata().FormatVersion() != 3 {
		t.Fatalf("upgraded table: %v", err)
	}
	registered := &registeringTestCatalog{TableCatalog: cat, table: table}
	registerSession := NewSession()
	if err := registerSession.AttachCatalog("local", NewIcebergCatalog(registered), "db"); err != nil {
		t.Fatal(err)
	}
	r, err = registerSession.Query(ctx, "CALL local.system.register_table('copy', $1)", table.MetadataLocation())
	if err != nil || !reflect.DeepEqual(registered.ident, icebergtable.Identifier{"db", "copy"}) || registered.location != table.MetadataLocation() || r.Rows[0][0] != snap.SnapshotID {
		t.Fatalf("register: %#v, %v", r, err)
	}
	if _, err := s.Query(ctx, "CALL local.system.upgrade_table('events', 2)"); err == nil {
		t.Fatal("expected downgrade to fail")
	}
}
