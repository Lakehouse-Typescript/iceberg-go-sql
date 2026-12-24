package icebergsql

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

type ddlTestCatalog struct {
	table    Table
	err      error
	created  TableDefinition
	from, to []string
}

func (c *ddlTestCatalog) Load(context.Context, []string) (Table, error) { return c.table, c.err }
func (c *ddlTestCatalog) CreateTable(_ context.Context, _ []string, def TableDefinition) (Table, error) {
	c.created = def
	return c.table, c.err
}
func (c *ddlTestCatalog) DropTable(context.Context, []string, bool) error { return c.err }
func (c *ddlTestCatalog) RenameTable(_ context.Context, from, to []string) error {
	c.from, c.to = from, to
	return c.err
}
func (c *ddlTestCatalog) AlterTable(context.Context, []string, []Alteration, map[string]string) error {
	return c.err
}

type failingSnapshotTable struct {
	*rejectingWriteTable
	err error
}

func (t *failingSnapshotTable) Snapshot(context.Context, *SnapshotSelection) (Table, error) {
	return nil, t.err
}

func TestCreateTableFailurePaths(t *testing.T) {
	boom := errors.New("catalog failure")
	for _, tc := range []struct {
		table Table
		err   error
		want  error
	}{
		{nil, boom, boom},
		{&failingTable{}, nil, nil},
		{&failingSnapshotTable{rejectingWriteTable: &rejectingWriteTable{failingTable: &failingTable{}}, err: boom}, nil, boom},
		{&rejectingWriteTable{failingTable: &failingTable{}, err: boom}, nil, boom},
	} {
		c := &ddlTestCatalog{table: tc.table, err: tc.err}
		s := NewSession()
		if err := s.AttachCatalog("local", c, "db"); err != nil {
			t.Fatal(err)
		}
		_, err := s.Exec(context.Background(), "CREATE TABLE t AS SELECT 1 AS x")
		if err == nil || tc.want != nil && !errors.Is(err, tc.want) {
			t.Errorf("%T: %v", tc.table, err)
		}
	}
}

func TestDDLValidationAndRename(t *testing.T) {
	ctx := context.Background()
	c := &ddlTestCatalog{}
	s := NewSession()
	if err := s.AttachCatalog("local", c, "db"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(ctx, "ALTER TABLE old RENAME TO new"); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(c.from, []string{"db", "old"}) || !reflect.DeepEqual(c.to, []string{"db", "new"}) {
		t.Fatalf("rename: %v to %v", c.from, c.to)
	}
	for _, sql := range []string{
		"CREATE TABLE t (x INT NOT NULL DEFAULT NULL)",
		"CREATE TABLE t (x INT DEFAULT missing)",
		"CREATE TABLE t (x INT DEFAULT 'bad')",
		"CREATE TABLE t (x INT) AS SELECT 1, 2",
		"CREATE TABLE t AS SELECT missing",
		"CREATE TABLE t AS SELECT cast('bad' as int)",
		"ALTER TABLE t ADD COLUMN x INT DEFAULT 'bad'",
		"ALTER TABLE t CREATE TAG release",
	} {
		if _, err := s.Exec(ctx, sql); err == nil {
			t.Errorf("accepted %s", sql)
		}
	}
	if _, _, err := s.catalogFor(nil, true); !IsCode(err, InvalidArgument) {
		t.Fatalf("empty catalog name: %v", err)
	}
}
