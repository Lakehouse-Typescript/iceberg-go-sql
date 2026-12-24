package icebergsql

import (
	"context"
	"errors"
	"testing"
)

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
