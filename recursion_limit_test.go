package icebergsql

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

func TestBindingRecursionLimit(t *testing.T) {
	ctx := context.Background()
	query := func(level, end string) string {
		return "WITH RECURSIVE t(n) MAX RECURSION LEVEL " + level +
			" AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < " + end + ") SELECT n FROM t"
	}
	s := NewSession()
	got, err := s.Query(ctx, query("2", "2"))
	if err != nil || !reflect.DeepEqual(got.Rows, []Row{{int64(1)}, {int64(2)}}) {
		t.Fatalf("got %#v, %v", got, err)
	}
	for _, tc := range []struct {
		level, end string
		limit      int64
		actual     int64
	}{{"0", "1", 0, 1}, {"2", "3", 2, 3}} {
		_, err := s.Query(ctx, query(tc.level, tc.end))
		var limit *LimitError
		if !errors.As(err, &limit) || limit.Limit != tc.limit || limit.Actual != tc.actual {
			t.Fatalf("got %v, want limit %d and actual %d", err, tc.limit, tc.actual)
		}
	}
	got, err = s.Query(ctx, "WITH RECURSIVE t(n) MAX RECURSION LEVEL 0 AS (SELECT 1 WHERE FALSE UNION ALL SELECT n + 1 FROM t) SELECT n FROM t")
	if err != nil || len(got.Rows) != 0 {
		t.Fatalf("empty anchor: %#v, %v", got, err)
	}
	limits := DefaultLimits()
	limits.MaxRecursionLevels = 1
	s, err = NewSessionWithLimits(limits)
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.Query(ctx, query("4", "3"))
	var limit *LimitError
	if !errors.As(err, &limit) || limit.Limit != 1 || limit.Actual != 2 {
		t.Fatalf("session ceiling: %v", err)
	}
	for _, level := range []string{"-1", "1.5", "1e2", "2L", "9223372036854775808"} {
		if _, err := NewSession().Query(ctx, query(level, "2")); err == nil {
			t.Errorf("accepted level %s", level)
		}
	}
}
