package icebergsql

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestExplainFailurePaths(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("storage failed")
	for _, tc := range []struct {
		name  string
		table failingTable
	}{
		{"open", failingTable{openErr: boom}},
		{"read", failingTable{nextErr: boom}},
		{"close", failingTable{closeErr: boom}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := NewSession()
			if err := s.Register("broken", &tc.table); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Explain(ctx, "SELECT x FROM broken", true); !errors.Is(err, boom) {
				t.Fatalf("explain: %v", err)
			}
		})
	}
	s := NewSession()
	for _, sql := range []string{"SELECT (", "CREATE TABLE x (id INT)", "SELECT missing", "SELECT ?"} {
		if _, err := s.Explain(ctx, sql, false); err == nil {
			t.Errorf("explained %s", sql)
		}
	}
	//nolint:staticcheck // Exercise nil context validation.
	if _, err := s.Explain(nil, "SELECT 1", false); !IsCode(err, InvalidArgument) {
		t.Fatalf("nil context: %v", err)
	}
	got := describePlan(&plan{children: []*plan{nil}}, nil)
	if !strings.Contains(got, "Plan") {
		t.Fatalf("unnamed plan: %q", got)
	}
}

func TestExecutionIteratorFailures(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	e := &execution{ctx: ctx}
	transformed := &transformRows{env: e, input: &failingRows{}}
	if _, err := transformed.Next(); !errors.Is(err, context.Canceled) {
		t.Fatalf("transform: %v", err)
	}
	limited := &limitRows{ctx: ctx, skip: 1, remaining: 1, input: &failingRows{}}
	if _, err := limited.Next(); !errors.Is(err, context.Canceled) {
		t.Fatalf("offset: %v", err)
	}
	expanded := &expandRows{input: &failingRows{rows: []Row{{int64(1)}}}, columns: []int{0, 1}, width: 2}
	if _, err := expanded.Next(); !IsCode(err, InvalidOperation) {
		t.Fatalf("row width: %v", err)
	}
	if _, err := expanded.Next(); !isEOF(err) {
		t.Fatalf("end: %v", err)
	}
}

func TestSortReportsInvalidSourceValues(t *testing.T) {
	s := NewSession()
	table := &failingTable{rows: []Row{{int64(1)}, {"bad"}}}
	if err := s.Register("broken", table); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Query(context.Background(), "SELECT x FROM broken ORDER BY x"); !IsCode(err, InvalidCast) {
		t.Fatalf("sort: %v", err)
	}
}

func TestSnapshotSelectionValidation(t *testing.T) {
	ctx := context.Background()
	p, _, err := NewSession().newPlanner(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		kind  string
		value any
		code  ErrorCode
	}{
		{"version", "123", ""},
		{"version", "release", ""},
		{"version", 1.5, InvalidArgument},
		{"timestamp", int64(9223372036854776), Overflow},
		{"timestamp", "invalid", InvalidArgument},
		{"timestamp", nil, InvalidArgument},
	} {
		x := &expression{kind: "literal", value: tc.value, typ: valueType(tc.value)}
		_, err := p.snapshotSelection(&snapshotSelector{kind: tc.kind, value: x}, nil, nil)
		if tc.code == "" && err != nil || tc.code != "" && !IsCode(err, tc.code) {
			t.Errorf("%s %v: %v", tc.kind, tc.value, err)
		}
	}
}

type failingRangeTable struct {
	*failingTable
	cause error
}

func (t *failingRangeTable) SnapshotRange(context.Context, SnapshotRangeSelection) (Table, error) {
	return nil, t.cause
}

func TestSnapshotRangePlanningFailures(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("range unavailable")
	s := NewSession()
	if err := s.Register("items", &failingTable{}); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"WITH items AS (SELECT 1 AS x) SELECT * FROM TABLE_APPENDS(items, 1, 2)",
		"SELECT * FROM TABLE_APPENDS(items, 1.5, 2)",
		"SELECT * FROM TABLE_APPENDS(items, 1, 1.5)",
		"SELECT * FROM TABLE_CHANGES(items, 1, 2, 'bad')",
		"SELECT * FROM TABLE_CHANGES(items, 1, 2, cast('bad' as boolean))",
		"SELECT * FROM TABLE_APPENDS(missing, 1, 2)",
		"SELECT * FROM TABLE_APPENDS(items, 1, 2)",
	} {
		if _, err := s.Query(ctx, sql); err == nil {
			t.Errorf("accepted %s", sql)
		}
	}
	if err := s.Register("ranges", &failingRangeTable{failingTable: &failingTable{}, cause: boom}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Query(ctx, "SELECT * FROM TABLE_CHANGES(ranges, 1, 2, TRUE)"); !errors.Is(err, boom) {
		t.Fatalf("range error: %v", err)
	}
}
