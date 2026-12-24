package icebergsql

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

func TestNullInSubquery(t *testing.T) {
	s := NewSession()
	for _, tc := range []struct {
		sql  string
		want Row
	}{
		{"SELECT CAST(NULL AS INT) IN (SELECT 1 WHERE FALSE), CAST(NULL AS INT) NOT IN (SELECT 1 WHERE FALSE)", Row{false, true}},
		{"SELECT CAST(NULL AS INT) IN (SELECT 1), CAST(NULL AS INT) NOT IN (SELECT 1)", Row{nil, nil}},
		{"SELECT 1 IN (SELECT CAST(NULL AS INT)), 1 NOT IN (SELECT CAST(NULL AS INT))", Row{nil, nil}},
		{"SELECT 1 IN (SELECT 1), 1 NOT IN (SELECT 1)", Row{true, false}},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			r, err := s.Query(context.Background(), tc.sql)
			if err != nil || !reflect.DeepEqual(r.Rows, []Row{tc.want}) {
				t.Fatalf("got %#v, %v, want %#v", r, err, tc.want)
			}
		})
	}
}

func TestNullInSubqueryClosesRows(t *testing.T) {
	boom := errors.New("close failed")
	for _, rows := range [][]Row{nil, {{int64(1)}}} {
		table := &failingTable{rows: rows, closeErr: boom}
		s := NewSession()
		if err := s.Register("broken", table); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Query(context.Background(), "SELECT CAST(NULL AS INT) IN (SELECT x FROM broken)"); !errors.Is(err, boom) {
			t.Fatalf("got %v, want close error", err)
		}
		if table.closed != 1 {
			t.Fatalf("closed %d times, want 1", table.closed)
		}
	}
}
