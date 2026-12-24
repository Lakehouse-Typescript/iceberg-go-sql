package icebergsql

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestPlannerFailureMatrix(t *testing.T) {
	ctx := context.Background()
	s := NewSession()
	for _, tc := range []struct {
		sql  string
		code ErrorCode
	}{
		{"SELECT 1 BETWEEN 0 AND TRUE", InvalidArgument},
		{"SELECT 1 IN (TRUE)", InvalidArgument},
		{"SELECT 1 IN (SELECT TRUE)", InvalidArgument},
		{"SELECT 1 IN (SELECT 1, 2)", InvalidArgument},
		{"SELECT CASE WHEN 1 THEN 2 ELSE 3 END", InvalidArgument},
		{"SELECT CASE WHEN TRUE THEN 1 ELSE TRUE END", InvalidArgument},
		{"SELECT NOT 1", InvalidArgument},
		{"SELECT 1 IS TRUE", InvalidArgument},
		{"SELECT TRUE AND 1", InvalidArgument},
		{"SELECT 1 UNION ALL SELECT TRUE", InvalidArgument},
		{"SELECT 'bad' UNION ALL SELECT 1", InvalidCast},
		{"SELECT 1 AS a, 2 AS a ORDER BY a", AmbiguousColumn},
		{"SELECT missing UNION ALL SELECT 1", UnknownColumn},
		{"SELECT 1 UNION ALL SELECT missing", UnknownColumn},
		{"SELECT 1 INTERSECT SELECT missing", UnknownColumn},
		{"SELECT missing INTERSECT SELECT 1", UnknownColumn},
		{"SELECT * AS named FROM VALUES (1) t(x)", InvalidArgument},
		{"SELECT x FROM VALUES (1) t(x) WHERE missing", UnknownColumn},
		{"SELECT x, count(*) FROM VALUES (1) t(x) GROUP BY missing", UnknownColumn},
		{"SELECT x, count(*) FROM VALUES (1) t(x) GROUP BY x HAVING missing", UnknownColumn},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			if _, err := s.Query(ctx, tc.sql); !IsCode(err, tc.code) {
				t.Errorf("got %v, want %s", err, tc.code)
			}
		})
	}
}

func TestPlannerOpenAndMemoryFailures(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("open failed")
	s := NewSession()
	if err := s.Register("broken", &failingTable{openErr: boom}); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"SELECT DISTINCT x FROM broken",
		"SELECT x, count(*) FROM broken GROUP BY x",
		"SELECT x FROM broken INTERSECT SELECT 1",
		"SELECT x FROM broken EXCEPT SELECT 1",
	} {
		if _, err := s.Query(ctx, sql); !errors.Is(err, boom) {
			t.Errorf("%s: %v", sql, err)
		}
	}
	for _, tc := range []struct {
		sql   string
		limit int64
	}{
		{"SELECT row_number() OVER () FROM VALUES (1) t(x)", 100},
		{"SELECT collect_list(x) FROM VALUES (1) t(x)", 250},
		{"SELECT 1 INTERSECT SELECT 1", 1},
		{"SELECT 2 INTERSECT SELECT 1", int64(len(valueKey(Row{int64(1)}))) + 32},
		{"SELECT 2 EXCEPT SELECT 1", int64(len(valueKey(Row{int64(1)}))) + 32},
	} {
		limited, err := NewSessionWithLimits(Limits{MaxWorkingMemoryBytes: tc.limit})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := limited.Query(ctx, tc.sql); !IsCode(err, LimitExceeded) {
			t.Errorf("%s with limit %d: %v", tc.sql, tc.limit, err)
		}
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if err := s.Register("cancelled", &cancelOnReadTable{cancel: cancel}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Query(cancelCtx, "SELECT x, count(*) FROM cancelled GROUP BY x"); !errors.Is(err, context.Canceled) {
		t.Fatalf("group cancellation: %v", err)
	}
}

func TestParserLimitsAndIntervalSigns(t *testing.T) {
	for _, sql := range []string{
		strings.Repeat(" ", (1<<20)+1),
		"SELECT " + strings.Repeat("1,", 50001) + "1",
		"SELECT 1e9999",
		"SELECT 999999999999999999999999999999999999999999999999L",
	} {
		if _, err := parse(sql); err == nil {
			t.Fatal("expected parser limit or literal error")
		}
	}
	for _, tc := range []struct{ input, want string }{
		{"-2", "2"}, {"+2", "-2"}, {"2", "-2"},
	} {
		if got := negateIntervalText(tc.input); got != tc.want {
			t.Errorf("%q: %q, want %q", tc.input, got, tc.want)
		}
	}
}
