package icebergsql

import (
	"context"
	"errors"
	"testing"
)

func TestWindowComparisonAndBounds(t *testing.T) {
	integer := Type{Kind: IntKind}
	order := []boundSort{{expr: constantBound(nil, integer)}}
	for _, tc := range []struct {
		a, b Row
		want int
	}{
		{Row{nil}, Row{nil}, 0},
		{Row{nil}, Row{int64(1)}, 1},
		{Row{int64(1)}, Row{nil}, -1},
	} {
		got, err := compareOrder(tc.a, tc.b, order)
		if err != nil || got != tc.want {
			t.Errorf("%v vs %v: %d, %v", tc.a, tc.b, got, err)
		}
	}
	if _, err := compareOrder(Row{"bad"}, Row{int64(1)}, order); !IsCode(err, InvalidCast) {
		t.Fatalf("invalid ordering: %v", err)
	}
	e := &execution{ctx: context.Background()}
	parts := []windowRow{{order: Row{nil}}, {order: Row{Date(0)}}}
	offset := ptrBound(int64(1))
	frame := &boundWindowFrame{unit: "RANGE", start: boundFrame{kind: "PRECEDING", offset: offset}, end: boundFrame{kind: "CURRENT ROW"}}
	w := windowBinding{order: []boundSort{{expr: constantBound(nil, Type{Kind: DateKind})}}, frame: frame}
	start, end, err := windowBounds(e, parts, 0, []int{0, 1}, []int{1, 2}, w)
	if err != nil || start != 0 || end != 1 {
		t.Fatalf("null range: %d %d %v", start, end, err)
	}
	parts[0].order[0] = Date(0)
	parts[1].order[0] = Date(1)
	for _, v := range []any{
		Interval{Qualifier: calendarQualifier, Months: 1},
		Interval{Qualifier: "month", Months: 1},
		int64(1),
	} {
		frame.start.offset = ptrBound(v)
		if _, _, err := windowBounds(e, parts, 0, []int{0, 1}, []int{1, 2}, w); err != nil {
			t.Errorf("date range %v: %v", v, err)
		}
	}
	frame.start.offset = ptrBound(Interval{Qualifier: "day", Microseconds: -1})
	if _, _, err := windowBounds(e, parts, 0, []int{0, 1}, []int{1, 2}, w); !IsCode(err, InvalidArgument) {
		t.Fatalf("negative interval: %v", err)
	}
	checkQueryRows(t, "SELECT count(*) OVER (ORDER BY x ROWS BETWEEN 3 FOLLOWING AND 1 FOLLOWING) FROM VALUES (1),(2),(3),(4),(5) t(x)", []Row{{int64(0)}, {int64(0)}, {int64(0)}, {int64(0)}, {int64(0)}})
}

func TestWindowOperatorErrors(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("window failed")
	s := NewSession()
	if _, err := s.Query(ctx, "SELECT avg(cast('99999999999999999999999999999999999999' AS decimal(38, 0))) OVER ()"); !IsCode(err, Overflow) {
		t.Fatalf("window aggregate overflow: %v", err)
	}
	table := &failingTable{rows: []Row{{int64(1)}, {"bad"}}}
	if err := s.Register("broken", table); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Query(ctx, "SELECT rank() OVER (ORDER BY x) FROM broken"); !IsCode(err, InvalidCast) {
		t.Fatalf("invalid window order: %v", err)
	}
	for _, sql := range []string{
		"SELECT rank() OVER (PARTITION BY missing) FROM broken",
		"SELECT rank() OVER (ORDER BY missing) FROM broken",
		"SELECT sum(missing) OVER (ORDER BY x) FROM broken",
		"SELECT lag(x, 1, cast('bad' as int)) OVER (ORDER BY x) FROM broken",
		"SELECT nth_value(x, cast('bad' as int)) OVER (ORDER BY x) FROM broken",
	} {
		if _, err := s.Query(ctx, sql); err == nil {
			t.Errorf("accepted %s", sql)
		}
	}
	failed := failingBound(boom)
	for _, w := range []windowBinding{
		{name: "LAG", args: []boundExpr{constantBound(int64(1), Type{Kind: IntKind}), constantBound(int64(1), Type{Kind: IntKind}), failed}},
		{name: "NTH_VALUE", args: []boundExpr{constantBound(int64(1), Type{Kind: IntKind}), failed}},
		{name: "FIRST_VALUE", args: []boundExpr{failed}},
	} {
		if err := evaluateWindow(&execution{ctx: ctx}, []Row{{nil}}, 0, w); !errors.Is(err, boom) {
			t.Errorf("%s: %v", w.name, err)
		}
	}
}
