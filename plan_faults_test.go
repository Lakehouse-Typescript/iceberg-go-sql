package icebergsql

import (
	"context"
	"errors"
	"math"
	"testing"
)

func TestQueryResourceFailures(t *testing.T) {
	s, err := NewSessionWithLimits(Limits{MaxWorkingMemoryBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"SELECT x FROM VALUES (1),(2) t(x) ORDER BY x",
		"SELECT DISTINCT x FROM VALUES (1),(2) t(x)",
		"SELECT x, count(*) FROM VALUES (1),(2) t(x) GROUP BY x",
		"SELECT collect_list(x) FROM VALUES (1),(2) t(x)",
		"SELECT sum(x) OVER (ORDER BY x) FROM VALUES (1),(2) t(x)",
		"SELECT x FROM VALUES (1),(2) t(x) UNION SELECT 3",
		"SELECT sequence(1,3)",
	} {
		t.Run(sql, func(t *testing.T) {
			if _, err := s.Query(context.Background(), sql); !IsCode(err, LimitExceeded) {
				t.Fatalf("got %v", err)
			}
		})
	}
}

func TestQueryStorageFailuresInOperators(t *testing.T) {
	boom := errors.New("read failed")
	for _, sql := range []string{
		"SELECT x FROM broken ORDER BY x",
		"SELECT x, count(*) FROM broken GROUP BY x",
		"SELECT sum(x) OVER (ORDER BY x) FROM broken",
		"SELECT (SELECT x FROM broken)",
		"SELECT EXISTS (SELECT x FROM broken)",
		"SELECT 1 IN (SELECT x FROM broken)",
		"SELECT x FROM broken LIMIT 1 OFFSET 2",
	} {
		t.Run(sql, func(t *testing.T) {
			s := NewSession()
			table := &failingTable{rows: []Row{{int64(1)}}, nextErr: boom}
			if err := s.Register("broken", table); err != nil {
				t.Fatal(err)
			}
			// The scalar subquery must read a second row, while EXISTS and IN
			// can finish as soon as a matching row is found.
			if sql == "SELECT EXISTS (SELECT x FROM broken)" || sql == "SELECT 1 IN (SELECT x FROM broken)" {
				table.rows = nil
			}
			if _, err := s.Query(context.Background(), sql); !errors.Is(err, boom) {
				t.Fatalf("got %v", err)
			}
			if table.closed == 0 {
				t.Fatal("iterator was not closed")
			}
		})
	}
}

func TestQueryEvaluationFailuresInOperators(t *testing.T) {
	s := NewSession()
	for _, sql := range []string{
		"VALUES (cast('bad' as int))",
		"SELECT x FROM VALUES (1),(2) t(x) ORDER BY 1 / (x - 1)",
		"SELECT count(*) FROM VALUES (1),(2) t(x) GROUP BY 1 / (x - 1)",
		"SELECT sum(1 / (x - 1)) FROM VALUES (1),(2) t(x)",
		"SELECT sum(x) OVER (ORDER BY 1 / (x - 1)) FROM VALUES (1),(2) t(x)",
		"SELECT sum(x) OVER (PARTITION BY 1 / (x - 1)) FROM VALUES (1),(2) t(x)",
		"SELECT lag(1 / (x - 1)) OVER (ORDER BY x) FROM VALUES (1),(2) t(x)",
		"SELECT x FROM VALUES (1),(2) t(x) LIMIT 1 OFFSET cast('bad' as int)",
	} {
		t.Run(sql, func(t *testing.T) {
			if _, err := s.Query(context.Background(), sql); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
	for _, tc := range []struct {
		v    any
		want int64
		ok   bool
	}{
		{int64(4), 4, true}, {float64(4), 4, true}, {4.5, 0, false},
		{math.Inf(1), 0, false}, {mustDecimal(t, "4.00"), 4, true},
		{mustDecimal(t, "4.01"), 0, false}, {"4", 0, false},
	} {
		got, ok := exactSnapshotID(tc.v)
		if got != tc.want || ok != tc.ok {
			t.Errorf("%v: %d, %t", tc.v, got, ok)
		}
	}
}
