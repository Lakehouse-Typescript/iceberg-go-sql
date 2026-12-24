package icebergsql

import (
	"context"
	"errors"
	"testing"
)

func constantBound(v any, typ Type) boundExpr {
	return boundExpr{typ: typ, eval: func(*execution, Row) (any, error) { return v, nil }}
}

func failingBound(err error) boundExpr {
	return boundExpr{eval: func(*execution, Row) (any, error) { return nil, err }}
}

func TestWindowTemporalAndEmptyFrames(t *testing.T) {
	checkQueryRows(t, "SELECT x, count(*) OVER (ORDER BY x RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW) FROM VALUES (DATE '2024-01-01'), (DATE '2024-01-02'), (DATE '2024-01-04'), (NULL) t(x) ORDER BY x NULLS LAST",
		[]Row{{Date(19723), int64(1)}, {Date(19724), int64(2)}, {Date(19726), int64(1)}, {nil, int64(1)}})
	checkQueryRows(t, "SELECT x, count(*) OVER (ORDER BY x RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM VALUES (DATE '2024-01-01'), (DATE '2024-01-03') t(x) ORDER BY x",
		[]Row{{Date(19723), int64(1)}, {Date(19725), int64(1)}})
	checkQueryRows(t, "SELECT x, count(*) OVER (ORDER BY x ROWS BETWEEN 3 FOLLOWING AND 1 FOLLOWING), count(*) OVER () FROM VALUES (1),(2) t(x) ORDER BY x",
		[]Row{{int64(1), int64(0), int64(2)}, {int64(2), int64(0), int64(2)}})
}

func TestWindowInvalidArguments(t *testing.T) {
	for _, expr := range []string{
		"row_number(1)", "rank(1)", "dense_rank(1)", "percent_rank(1)", "cume_dist(1)",
		"ntile()", "ntile(0)", "ntile(NULL)", "ntile('bad')",
		"lag()", "lead(1, 2, 3, 4)", "lag(1, -1)", "lead(1, NULL)", "lag(1, 'bad')",
		"first_value()", "last_value(1, 2)", "nth_value(1)", "nth_value(1, 0)", "nth_value(1, NULL)",
		"sum(x) OVER (ORDER BY x ROWS BETWEEN -1 PRECEDING AND CURRENT ROW)",
		"sum(x) OVER (ORDER BY x ROWS BETWEEN NULL PRECEDING AND CURRENT ROW)",
		"sum(x) OVER (ORDER BY x RANGE BETWEEN -1 PRECEDING AND CURRENT ROW)",
		"sum(x) OVER (ORDER BY x, x RANGE BETWEEN 1 PRECEDING AND CURRENT ROW)",
	} {
		t.Run(expr, func(t *testing.T) {
			if expr[len(expr)-1] != ')' || len(expr) < 10 || expr[:4] != "sum(" {
				expr += " OVER (ORDER BY x)"
			}
			if _, err := NewSession().Query(context.Background(), "SELECT "+expr+" FROM VALUES (1),(2) t(x)"); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
}

func TestWindowBoundsErrors(t *testing.T) {
	ctx := context.Background()
	e := &execution{ctx: ctx}
	intType := Type{Kind: LongKind}
	one := constantBound(int64(1), intType)
	negative := constantBound(int64(-1), intType)
	null := constantBound(nil, Type{Kind: NullKind})
	bad := constantBound("bad", Type{Kind: StringKind})
	boom := errors.New("offset failed")
	failed := failingBound(boom)
	parts := []windowRow{{order: Row{int64(2)}}, {order: Row{int64(3)}}}
	order := []boundSort{{expr: constantBound(nil, intType)}}
	for _, tc := range []struct {
		name   string
		unit   string
		offset *boundExpr
		order  []boundSort
		part   []windowRow
		want   error
	}{
		{"missing", "ROWS", nil, order, parts, nil},
		{"evaluation", "ROWS", &failed, order, parts, boom},
		{"null", "ROWS", &null, order, parts, nil},
		{"invalid", "ROWS", &bad, order, parts, nil},
		{"negative", "ROWS", &negative, order, parts, nil},
		{"range order", "RANGE", &one, nil, parts, nil},
		{"range negative", "RANGE", &negative, order, parts, nil},
		{"range invalid", "RANGE", &bad, order, parts, nil},
		{"invalid interval", "RANGE", ptrBound(Interval{Months: -1, Qualifier: "month"}), []boundSort{{expr: constantBound(nil, Type{Kind: DateKind})}}, []windowRow{{order: Row{Date(0)}}}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := windowBinding{order: tc.order, frame: &boundWindowFrame{unit: tc.unit, start: boundFrame{kind: "PRECEDING", offset: tc.offset}, end: boundFrame{kind: "CURRENT ROW"}}}
			_, _, err := windowBounds(e, tc.part, 0, []int{0, 1}, []int{1, 2}, w)
			if err == nil || tc.want != nil && !errors.Is(err, tc.want) {
				t.Fatalf("unexpected error %v", err)
			}
		})
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := evaluateWindow(&execution{ctx: cancelled}, []Row{{int64(1)}}, 1, windowBinding{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled window: %v", err)
	}
	for _, w := range []windowBinding{
		{partition: []boundExpr{failed}},
		{order: []boundSort{{expr: failed}}},
		{name: "NTILE", args: []boundExpr{failed}},
		{name: "LAG", args: []boundExpr{one, failed}},
		{name: "NTH_VALUE", args: []boundExpr{one, failed}},
		{name: "FIRST_VALUE", args: []boundExpr{failed}},
		{name: "SUM", agg: &aggregateSpec{name: "SUM", args: []boundExpr{failed}, typ: intType}},
	} {
		if err := evaluateWindow(e, []Row{{int64(1), nil}}, 1, w); !errors.Is(err, boom) {
			t.Errorf("%s: %v", w.name, err)
		}
	}
}

func ptrBound(v any) *boundExpr {
	b := constantBound(v, valueType(v))
	return &b
}
