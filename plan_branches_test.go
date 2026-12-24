package icebergsql

import (
	"context"
	"errors"
	"io"
	"math"
	"reflect"
	"testing"
)

func TestSetOperationsAndOrdering(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want []Row
	}{
		{"SELECT DISTINCT x FROM VALUES (2),(1),(2),(NULL),(NULL) t(x) ORDER BY x NULLS LAST", []Row{{int64(1)}, {int64(2)}, {nil}}},
		{"SELECT x FROM VALUES (1),(1),(2),(NULL) t(x) UNION SELECT x FROM VALUES (2),(3),(NULL) t(x) ORDER BY 1 NULLS LAST", []Row{{int64(1)}, {int64(2)}, {int64(3)}, {nil}}},
		{"SELECT x FROM VALUES (1),(1),(2),(NULL) t(x) INTERSECT ALL SELECT x FROM VALUES (1),(1),(1),(NULL) t(x) ORDER BY 1 NULLS LAST", []Row{{int64(1)}, {int64(1)}, {nil}}},
		{"SELECT x FROM VALUES (1),(1),(2),(NULL) t(x) EXCEPT ALL SELECT x FROM VALUES (1),(NULL) t(x) ORDER BY 1", []Row{{int64(1)}, {int64(2)}}},
		{"SELECT x FROM VALUES (1),(1),(2),(NULL) t(x) EXCEPT SELECT x FROM VALUES (2),(NULL) t(x) ORDER BY 1", []Row{{int64(1)}}},
		{"SELECT x FROM VALUES (1),(1),(2),(NULL) t(x) INTERSECT SELECT x FROM VALUES (1),(NULL) t(x) ORDER BY 1 NULLS LAST", []Row{{int64(1)}, {nil}}},
		{"SELECT x AS k, count(*) FROM VALUES (1),(1),(2) t(x) GROUP BY k ORDER BY 1 DESC", []Row{{int64(2), int64(1)}, {int64(1), int64(2)}}},
		{"SELECT x, count(*) FROM VALUES (1),(1),(2) t(x) GROUP BY 1 ORDER BY 1", []Row{{int64(1), int64(2)}, {int64(2), int64(1)}}},
		{"SELECT x FROM VALUES (NULL),(2),(1) t(x) ORDER BY x DESC NULLS FIRST LIMIT 2 OFFSET 1", []Row{{int64(2)}, {int64(1)}}},
	} {
		t.Run(tc.sql, func(t *testing.T) { checkQueryRows(t, tc.sql, tc.want) })
	}
}

func TestPlanningValidation(t *testing.T) {
	s := NewSession()
	for _, sql := range []string{
		"SELECT 1 UNION SELECT 1,2", "SELECT 1 INTERSECT SELECT 1,2",
		"SELECT * FROM VALUES (1),(1,2) t(x)",
		"WITH a(x,y) AS (SELECT 1) SELECT * FROM a",
		"WITH a AS (SELECT 1), a AS (SELECT 2) SELECT * FROM a",
		"SELECT DISTINCT 1 ORDER BY 2",
		"SELECT x FROM VALUES (1) t(x) GROUP BY 2",
		"SELECT * FROM VALUES (1) t(x,y)",
		"SELECT missing.* FROM VALUES (1) t(x)",
		"SELECT 1 WHERE 3", "SELECT 1 HAVING 3",
		"SELECT 1 LIMIT -1", "SELECT 1 OFFSET -1", "SELECT 1 LIMIT NULL",
		"SELECT 1 LIMIT cast('bad' as int)",
	} {
		t.Run(sql, func(t *testing.T) {
			if _, err := s.Query(context.Background(), sql); err == nil {
				t.Fatalf("accepted %s", sql)
			}
		})
	}
}

func TestValueKeyEquality(t *testing.T) {
	for _, tc := range []struct {
		a, b  any
		equal bool
	}{
		{math.Copysign(0, -1), float64(0), true},
		{math.NaN(), math.NaN(), true},
		{mustDecimal(t, "1.20"), mustDecimal(t, "1.2"), true},
		{Interval{Months: 12, Qualifier: "year"}, Interval{Months: 12, Qualifier: "month"}, true},
		{Interval{Microseconds: microsPerDay, Qualifier: "day"}, Interval{Microseconds: microsPerDay, Qualifier: "hour"}, true},
		{[]any{int64(1), "a"}, []any{int64(1), "b"}, false},
		{StructValue{nil, "a"}, StructValue{nil, "a"}, true},
		{MapValue{{"a", int64(1)}}, MapValue{{"a", int64(2)}}, false},
		{Date(1), Time(1), false}, {Timestamp(1), TimestampTZ(1), false},
		{TimestampNS(1), TimestampTZNS(1), false}, {[]byte("a"), "a", false},
		{true, false, false}, {Row{nil}, []any{nil}, false},
	} {
		if got := valueKey(tc.a) == valueKey(tc.b); got != tc.equal {
			t.Errorf("%#v and %#v: equal %v", tc.a, tc.b, got)
		}
	}
}

type failingRows struct {
	rows              []Row
	nextErr, closeErr error
	closed            *int
}

func (r *failingRows) Next() (Row, error) {
	if len(r.rows) > 0 {
		row := r.rows[0]
		r.rows = r.rows[1:]
		return row, nil
	}
	if r.nextErr != nil {
		return nil, r.nextErr
	}
	return nil, io.EOF
}
func (r *failingRows) Close() error {
	if r.closed != nil {
		*r.closed++
	}
	return r.closeErr
}

type failingTable struct {
	rows                       []Row
	openErr, nextErr, closeErr error
	closed                     int
}

func (t *failingTable) Columns() []Column { return []Column{{Name: "x", Type: Type{Kind: IntKind}}} }
func (t *failingTable) Scan(_ context.Context, _ ScanRequest) (RowIterator, error) {
	if t.openErr != nil {
		return nil, t.openErr
	}
	return &failingRows{rows: copyRows(t.rows), nextErr: t.nextErr, closeErr: t.closeErr, closed: &t.closed}, nil
}

func TestPlanPropagatesStorageFailures(t *testing.T) {
	boom := errors.New("storage failed")
	for _, tc := range []struct {
		name, sql string
		table     failingTable
	}{
		{"open", "SELECT x FROM broken", failingTable{openErr: boom}},
		{"distinct read", "SELECT DISTINCT x FROM broken", failingTable{rows: []Row{{int64(1)}}, nextErr: boom}},
		{"sort read", "SELECT x FROM broken ORDER BY x", failingTable{rows: []Row{{int64(1)}}, nextErr: boom}},
		{"set right read", "SELECT 1 INTERSECT SELECT x FROM broken", failingTable{nextErr: boom}},
		{"set right close", "SELECT 1 EXCEPT SELECT x FROM broken", failingTable{closeErr: boom}},
		{"union open", "SELECT 1 UNION ALL SELECT x FROM broken", failingTable{openErr: boom}},
		{"limit skip", "SELECT x FROM broken LIMIT 1 OFFSET 1", failingTable{nextErr: boom}},
		{"close at eof", "SELECT x FROM broken", failingTable{closeErr: boom}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := NewSession()
			if err := s.Register("broken", &tc.table); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Query(context.Background(), tc.sql); !errors.Is(err, boom) {
				t.Fatalf("got %v", err)
			}
			if tc.table.openErr == nil && tc.table.closed == 0 {
				t.Fatal("storage iterator was not closed")
			}
		})
	}
}

func TestStorageProjectionAndFilters(t *testing.T) {
	base, err := NewMemoryTable([]Column{{Name: "id", Type: Type{Kind: IntKind}}, {Name: "label", Type: Type{Kind: StringKind}}}, []Row{{int64(1), "a"}, {int64(2), "b"}})
	if err != nil {
		t.Fatal(err)
	}
	spy := &scanSpy{base: base}
	s := NewSession()
	if err := s.Register("items", spy); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		sql     string
		columns []int
		op      string
		want    []Row
	}{
		{"SELECT label FROM items WHERE id >= 2", []int{0, 1}, ">=", []Row{{"b"}}},
		{"SELECT label FROM items WHERE 1 < id", []int{0, 1}, ">", []Row{{"b"}}},
		{"SELECT label FROM items WHERE id BETWEEN 1 AND 2", []int{0, 1}, "AND", []Row{{"a"}, {"b"}}},
		{"SELECT label FROM items WHERE id IN (1,2)", []int{0, 1}, "OR", []Row{{"a"}, {"b"}}},
		{"SELECT label FROM items WHERE id = 1 AND length(label) > 0", []int{0, 1}, "=", []Row{{"a"}}},
		{"SELECT label FROM items WHERE id = 1 OR length(label) > 0", []int{0, 1}, "", []Row{{"a"}, {"b"}}},
		{"SELECT label FROM items", []int{1}, "", []Row{{"a"}, {"b"}}},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			r, err := s.Query(context.Background(), tc.sql)
			if err != nil || !reflect.DeepEqual(r.Rows, tc.want) {
				t.Fatalf("rows %#v, %v", r, err)
			}
			op := ""
			if spy.request.Filter != nil {
				op = spy.request.Filter.Op
			}
			if !reflect.DeepEqual(spy.request.Columns, tc.columns) || op != tc.op {
				t.Fatalf("scan %#v, want %v %q", spy.request, tc.columns, tc.op)
			}
		})
	}
}

type scanSpy struct {
	base    Table
	request ScanRequest
}

func (s *scanSpy) Columns() []Column { return s.base.Columns() }
func (s *scanSpy) Scan(ctx context.Context, req ScanRequest) (RowIterator, error) {
	s.request = req
	return s.base.Scan(ctx, req)
}
