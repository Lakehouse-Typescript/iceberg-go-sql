package icebergsql

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/apache/iceberg-go/catalog/hadoop"
	icebergtable "github.com/apache/iceberg-go/table"
)

func TestIcebergWriteOrder(t *testing.T) {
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
	exec := func(sql string) {
		t.Helper()
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	load := func() *icebergtable.Table {
		t.Helper()
		table, err := cat.LoadTable(ctx, []string{"db", "events"})
		if err != nil {
			t.Fatal(err)
		}
		return table
	}
	exec("CREATE NAMESPACE db")
	exec("CREATE TABLE events (id INT, category STRING)")
	exec("ALTER TABLE events WRITE ORDERED BY category ASC NULLS LAST, bucket(16, id) DESC")
	table := load()
	if got := table.Properties()["write.distribution-mode"]; got != "range" {
		t.Fatalf("distribution: %s", got)
	}
	var fields []icebergtable.SortField
	for _, field := range table.SortOrder().Fields() {
		fields = append(fields, field)
	}
	if len(fields) != 2 || fields[0].Direction != icebergtable.SortASC || fields[0].NullOrder != icebergtable.NullsLast ||
		fields[1].Direction != icebergtable.SortDESC || fields[1].NullOrder != icebergtable.NullsLast ||
		fields[1].Transform.String() != "bucket[16]" {
		t.Fatalf("sort fields: %#v", fields)
	}
	exec("ALTER TABLE events WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY id DESC NULLS FIRST")
	table = load()
	if table.Properties()["write.distribution-mode"] != "hash" {
		t.Fatal("expected hash distribution")
	}
	exec("ALTER TABLE events WRITE LOCALLY ORDERED BY category")
	if load().Properties()["write.distribution-mode"] != "hash" {
		t.Fatal("local ordering changed distribution")
	}
	exec("ALTER TABLE events WRITE UNORDERED DISTRIBUTED BY PARTITION")
	table = load()
	if table.SortOrder().OrderID() != 0 || table.Properties()["write.distribution-mode"] != "hash" {
		t.Fatal("expected unsorted hash distribution")
	}
	exec("ALTER TABLE events WRITE UNORDERED")
	table = load()
	if table.SortOrder().OrderID() != 0 || table.Properties()["write.distribution-mode"] != "none" {
		t.Fatal("expected unsorted distribution")
	}
	exec("INSERT INTO events VALUES (1, 'a')")
	if _, err := s.Exec(ctx, "ALTER TABLE events SET LOCATION ''"); err == nil {
		t.Fatal("expected an invalid location")
	}
}

type cancelOnReadTable struct {
	cancel  context.CancelFunc
	applied bool
}

func (t *cancelOnReadTable) Columns() []Column {
	return []Column{{Name: "x", Type: Type{Kind: IntKind}}}
}

func (t *cancelOnReadTable) Scan(context.Context, ScanRequest) (RowIterator, error) {
	return &cancelOnReadRows{cancel: t.cancel}, nil
}

func (t *cancelOnReadTable) Apply(context.Context, Table, TableChange) error {
	t.applied = true
	return nil
}

type cancelOnReadRows struct {
	cancel context.CancelFunc
	read   bool
}

func (r *cancelOnReadRows) Next() (Row, error) {
	if r.read {
		return nil, io.EOF
	}
	r.read = true
	r.cancel()
	return Row{int64(1)}, nil
}

func (r *cancelOnReadRows) Close() error { return nil }

func TestCancelledMutationsDoNotApply(t *testing.T) {
	for _, tc := range []struct {
		sql, cancelTable string
	}{
		{"INSERT INTO target SELECT x FROM source", "source"},
		{"UPDATE target SET x = 2", "target"},
		{"DELETE FROM target WHERE x = 0", "target"},
		{"MERGE INTO target t USING (SELECT 1 AS x) s ON t.x = s.x WHEN MATCHED THEN DELETE", "target"},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			s := NewSession()
			target := &cancelOnReadTable{cancel: func() {}}
			source := &cancelOnReadTable{cancel: func() {}}
			if tc.cancelTable == "target" {
				target.cancel = cancel
			} else {
				source.cancel = cancel
			}
			if err := s.Register("target", target); err != nil {
				t.Fatal(err)
			}
			if err := s.Register("source", source); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Exec(ctx, tc.sql); !errors.Is(err, context.Canceled) {
				t.Fatalf("expected cancellation, got %v", err)
			}
			if target.applied {
				t.Fatal("cancelled mutation was applied")
			}
		})
	}
}

func TestMergeLateFailures(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
		rows      []Row
		code      ErrorCode
	}{
		{"target key", "MERGE INTO target t USING (SELECT 1 AS x) s ON t.x = s.x WHEN MATCHED THEN DELETE", []Row{{"bad"}}, InvalidCast},
		{"condition", "MERGE INTO target t USING (SELECT 1 AS x) s ON CAST('bad' AS BOOLEAN) WHEN MATCHED THEN DELETE", []Row{{int64(1)}}, InvalidCast},
		{"unmatched update", "MERGE INTO target t USING (SELECT 2 AS x) s ON t.x = s.x WHEN NOT MATCHED BY SOURCE THEN UPDATE SET x = 'bad'", []Row{{int64(1)}}, InvalidCast},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := &rejectingWriteTable{failingTable: &failingTable{rows: tc.rows}}
			s := NewSession()
			if err := s.Register("target", target); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Exec(context.Background(), tc.sql); !IsCode(err, tc.code) {
				t.Fatalf("expected %s, got %v", tc.code, err)
			}
		})
	}
}

func TestMergeAccountsForIndexAndOutput(t *testing.T) {
	cols := []Column{{Name: "x", Type: Type{Kind: IntKind}}}
	for _, tc := range []struct {
		name  string
		rows  []Row
		limit int64
		sql   string
	}{
		{"index", []Row{{int64(1)}}, 100, "MERGE INTO target t USING (SELECT 1 AS x) s ON t.x = s.x WHEN MATCHED THEN DELETE"},
		{"target output", []Row{{int64(1)}}, 150, "MERGE INTO target t USING (SELECT 1 AS x) s ON t.x = s.x WHEN MATCHED THEN UPDATE SET x = 2"},
		{"insert output", nil, 150, "MERGE INTO target t USING (SELECT 1 AS x) s ON t.x = s.x WHEN NOT MATCHED THEN INSERT (x) VALUES (s.x)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := NewSessionWithLimits(Limits{MaxWorkingMemoryBytes: tc.limit, DisableSpill: true})
			if err != nil {
				t.Fatal(err)
			}
			table, err := NewMemoryTable(cols, tc.rows)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.Register("target", table); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Exec(context.Background(), tc.sql); !IsCode(err, LimitExceeded) {
				t.Fatalf("expected memory limit, got %v", err)
			}
		})
	}
}
