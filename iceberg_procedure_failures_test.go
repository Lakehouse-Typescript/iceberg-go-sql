package icebergsql

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/apache/iceberg-go"
	icebergcatalog "github.com/apache/iceberg-go/catalog"
	icebergio "github.com/apache/iceberg-go/io"
	icebergtable "github.com/apache/iceberg-go/table"
)

type failingCommitCatalog struct {
	icebergcatalog.TableCatalog
	cause error
}

func (c *failingCommitCatalog) LoadTable(ctx context.Context, id icebergtable.Identifier) (*icebergtable.Table, error) {
	t, err := c.TableCatalog.LoadTable(ctx, id)
	if err != nil {
		return nil, err
	}
	return icebergtable.New(t.Identifier(), t.Metadata(), t.MetadataLocation(), func(ctx context.Context) (icebergio.IO, error) {
		return t.FS(ctx)
	}, c), nil
}

func (c *failingCommitCatalog) CommitTable(context.Context, icebergtable.Identifier, []icebergtable.Requirement, []icebergtable.Update) (icebergtable.Metadata, string, error) {
	return nil, "", c.cause
}

type failingHistoryCatalog struct {
	icebergcatalog.TableCatalog
	cause error
}

func (c *failingHistoryCatalog) LoadTableWithFullSnapshotHistory(context.Context, icebergtable.Identifier) (*icebergtable.Table, error) {
	return nil, c.cause
}

func TestIcebergProcedureCommitFailures(t *testing.T) {
	ctx := context.Background()
	c, _ := newLocalCatalogTable(t)
	s := NewSession()
	if err := s.AttachCatalog("local", c, "db"); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"ALTER TABLE events SET TBLPROPERTIES ('commit.retry.num-retries' = '0')",
		"INSERT INTO events VALUES (1, 'one')",
		"ALTER TABLE events CREATE TAG first",
		"ALTER TABLE events CREATE BRANCH audit",
		"INSERT INTO events VALUES (2, 'two')",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	for _, cause := range []error{icebergtable.ErrCommitFailed, icebergtable.ErrCommitRejected} {
		failed := NewIcebergCatalog(&failingCommitCatalog{TableCatalog: c.catalog, cause: cause})
		conflict := errors.Is(cause, icebergtable.ErrCommitFailed)
		check := func(name string, err error) {
			t.Helper()
			if !errors.Is(err, cause) || conflict && !IsCode(err, Conflict) {
				t.Errorf("%s with %v: %v", name, cause, err)
			}
		}
		check("reference", failed.AlterReference(ctx, []string{"db", "events"}, ReferenceChange{Action: "create", Kind: "tag", Name: "new"}))
		check("default", failed.AlterTable(ctx, []string{"db", "events"}, []Alteration{{Action: "set-default", Path: []string{"label"}, Default: "default", HasDefault: true}}, nil))
		for _, call := range []ProcedureCall{
			{Name: "upgrade_table", Arguments: []ProcedureArgument{{Value: "events"}, {Value: int64(3)}}},
			{Name: "set_current_snapshot", Arguments: []ProcedureArgument{{Value: "events"}, {Name: "ref", Value: "first"}}},
			{Name: "fast_forward", Arguments: []ProcedureArgument{{Value: "events"}, {Value: "new"}, {Value: "main"}}},
		} {
			call.DefaultNamespace = []string{"db"}
			_, err := failed.CallProcedure(ctx, call)
			check(call.Name, err)
		}
	}
	failed := NewIcebergCatalog(&failingHistoryCatalog{TableCatalog: c.catalog, cause: errors.New("history unavailable")})
	for _, name := range []string{"ancestors_of", "expire_snapshots"} {
		_, err := failed.CallProcedure(ctx, ProcedureCall{Name: name, DefaultNamespace: []string{"db"}, Arguments: []ProcedureArgument{{Value: "events"}}})
		if err == nil {
			t.Errorf("%s accepted unavailable history", name)
		}
	}
}

func TestPublishAndCherryPickBranchSnapshots(t *testing.T) {
	ctx := context.Background()
	c, _ := newLocalCatalogTable(t)
	s := NewSession()
	if err := s.AttachCatalog("local", c, "db"); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"INSERT INTO events VALUES (1, 'one')",
		"ALTER TABLE events CREATE BRANCH audit",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	appendAudit := func(row Row, wap string) int64 {
		t.Helper()
		table, err := c.catalog.LoadTable(ctx, []string{"db", "events"})
		if err != nil {
			t.Fatal(err)
		}
		cols, err := icebergColumns(table.Schema())
		if err != nil {
			t.Fatal(err)
		}
		reader, err := rowsToArrow(ctx, table.Schema(), cols, []Row{row})
		if err != nil {
			t.Fatal(err)
		}
		defer reader.Release()
		tx, err := table.NewTransactionOnBranch("audit")
		if err != nil {
			t.Fatal(err)
		}
		props := iceberg.Properties{}
		if wap != "" {
			props["wap.id"] = wap
		}
		if err := tx.Append(ctx, reader, props); err != nil {
			t.Fatal(err)
		}
		table, err = tx.Commit(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return table.Metadata().SnapshotByName("audit").SnapshotID
	}
	first := appendAudit(Row{int64(2), "two"}, "batch-1")
	result, err := s.Query(ctx, "CALL local.system.publish_changes('events', 'batch-1')")
	if err != nil || result.Rows[0][0] != first || result.Rows[0][1] == nil {
		t.Fatalf("publish source %d: %#v, %v", first, result, err)
	}
	second := appendAudit(Row{int64(3), "three"}, "")
	result, err = s.Query(ctx, "CALL local.system.cherrypick_snapshot('events', $1)", second)
	if err != nil || result.Rows[0][0] != second || result.Rows[0][1] == nil {
		t.Fatalf("cherry-pick: %#v, %v", result, err)
	}
	current := result.Rows[0][1]
	result, err = s.Query(ctx, "SELECT id FROM events ORDER BY id")
	if err != nil || !reflect.DeepEqual(result.Rows, []Row{{int64(1)}, {int64(2)}, {int64(3)}}) {
		t.Fatalf("rows: %#v, %v", result, err)
	}
	if _, err := s.Query(ctx, "CALL local.system.rollback_to_timestamp('events', $1)", TimestampTZ(0)); err == nil {
		t.Fatal("expected missing timestamp ancestor")
	}
	result, err = s.Query(ctx, "CALL local.system.rollback_to_timestamp('events', $1)", TimestampTZ(1<<62))
	if err != nil || result.Rows[0][1] != current {
		t.Fatalf("timestamp rollback: %#v, %v", result, err)
	}
}
