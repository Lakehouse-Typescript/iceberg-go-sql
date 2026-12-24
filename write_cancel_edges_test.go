package icebergsql

import (
	"context"
	"errors"
	"io"
	"testing"
)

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
