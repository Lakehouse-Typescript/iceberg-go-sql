package icebergsql

import (
	"context"
	"errors"
	"testing"
)

func TestMutationReadFailures(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("scan failed")
	for _, tc := range []struct {
		sql                  string
		failTarget, failOpen bool
	}{
		{"INSERT INTO target SELECT x FROM source", false, true},
		{"INSERT INTO target SELECT x FROM source", false, false},
		{"UPDATE target SET x = 2", true, true},
		{"UPDATE target SET x = 2", true, false},
		{"DELETE FROM target WHERE x = 1", true, true},
		{"DELETE FROM target WHERE x = 1", true, false},
		{"MERGE INTO target t USING source s ON t.x = s.x WHEN MATCHED THEN DELETE", false, true},
		{"MERGE INTO target t USING source s ON t.x = s.x WHEN MATCHED THEN DELETE", false, false},
		{"MERGE INTO target t USING source s ON t.x = s.x WHEN MATCHED THEN DELETE", true, true},
		{"MERGE INTO target t USING source s ON t.x = s.x WHEN MATCHED THEN DELETE", true, false},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			target := &rejectingWriteTable{failingTable: &failingTable{rows: []Row{{int64(1)}}}}
			source := &failingTable{rows: []Row{{int64(1)}}}
			failed := source
			if tc.failTarget {
				failed = target.failingTable
			}
			if tc.failOpen {
				failed.openErr = boom
			} else {
				failed.nextErr = boom
			}
			s := NewSession()
			if err := s.Register("target", target); err != nil {
				t.Fatal(err)
			}
			if err := s.Register("source", source); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Exec(ctx, tc.sql); !errors.Is(err, boom) {
				t.Fatalf("scan failure: %v", err)
			}
		})
	}
}

func TestMutationMemoryAndEvaluationFailures(t *testing.T) {
	s, err := NewSessionWithLimits(Limits{MaxWorkingMemoryBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	table, err := NewMemoryTable([]Column{{Name: "x", Type: Type{Kind: IntKind}}}, []Row{{int64(1)}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Register("target", table); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"INSERT INTO target VALUES (2)",
		"UPDATE target SET x = 2",
		"DELETE FROM target WHERE x = 2",
		"MERGE INTO target t USING (SELECT 1 AS x) s ON t.x = s.x WHEN MATCHED THEN DELETE",
	} {
		if _, err := s.Exec(context.Background(), sql); !IsCode(err, LimitExceeded) {
			t.Errorf("%s: %v", sql, err)
		}
	}
	s, _ = testSession(t)
	for _, sql := range []string{
		"UPDATE sales SET amount = 'bad' WHERE id = 1",
		"MERGE INTO sales t USING (SELECT 1 AS id) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET amount = 'bad'",
		"MERGE INTO sales t USING (SELECT 99 AS id) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id, dept, amount) VALUES (s.id, 'a', 'bad')",
	} {
		if _, err := s.Exec(context.Background(), sql); !IsCode(err, InvalidCast) {
			t.Errorf("%s: %v", sql, err)
		}
	}
}

func TestMergeJoinKeyCoercionFailure(t *testing.T) {
	target := &rejectingWriteTable{failingTable: &failingTable{rows: []Row{{int64(1)}}}}
	s := NewSession()
	if err := s.Register("target", target); err != nil {
		t.Fatal(err)
	}
	_, err := s.Exec(context.Background(), "MERGE INTO target t USING (SELECT 'bad' AS x) s ON t.x = s.x WHEN MATCHED THEN DELETE")
	if !IsCode(err, InvalidCast) {
		t.Fatalf("join key: %v", err)
	}
}
