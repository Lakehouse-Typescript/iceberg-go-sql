package icebergsql

import (
	"context"
	"errors"
	"math"
	"testing"
)

func TestAggregateValidation(t *testing.T) {
	for _, expr := range []string{
		"count()", "count(DISTINCT *)", "sum(*)", "count_if(1)",
		"sum()", "sum('x')", "avg(1, 2)", "min()", "first(1, 2, 3)",
		"min_by(1)", "collect_list()", "bool_and(1)", "bit_and('x')",
		"corr(1)", "var_pop('x')", "count(*) FILTER (WHERE 1)",
		"sum(missing)", "grouping()", "grouping(1, 2)", "grouping_id(2)",
	} {
		t.Run(expr, func(t *testing.T) {
			if _, err := NewSession().Query(context.Background(), "SELECT "+expr+" FROM VALUES (1) t(x) GROUP BY x"); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
	checkQueryRows(t, "SELECT skewness(x), kurtosis(x), mean(x), count(*) FILTER (WHERE x > 2) FROM VALUES (1),(2),(3),(4),(NULL) t(x)",
		[]Row{{0.0, -1.36, 2.5, int64(2)}})
	checkQueryRows(t, "SELECT skewness(x), kurtosis(x) FROM VALUES (1),(1),(NULL) t(x)", []Row{{nil, nil}})
	checkQueryRows(t, "SELECT regr_r2(y,x), regr_intercept(y,x) FROM VALUES (3,1),(3,2),(3,3) t(x,y)", []Row{{nil, nil}})
	checkQueryRows(t, "SELECT regr_r2(y,x) FROM VALUES (1,3),(2,3),(3,3) t(x,y)", []Row{{1.0}})
}

func TestAggregateStateErrors(t *testing.T) {
	e := &execution{ctx: context.Background()}
	boom := errors.New("evaluation failed")
	fail := failingBound(boom)
	for _, spec := range []*aggregateSpec{
		{name: "COUNT", filter: &fail},
		{name: "COUNT", args: []boundExpr{fail}},
	} {
		if err := spec.state().add(e, nil); !errors.Is(err, boom) {
			t.Errorf("%s: %v", spec.name, err)
		}
	}
	for _, tc := range []struct {
		name   string
		typ    Type
		values []any
	}{
		{"BOOL_AND", Type{Kind: BooleanKind}, []any{"bad"}},
		{"SUM", Type{Kind: LongKind}, []any{"bad"}},
		{"AVG", Type{Kind: DecimalKind, Precision: 10, Scale: 2}, []any{"bad"}},
		{"AVG", Type{Kind: DoubleKind}, []any{"bad"}},
		{"BIT_AND", Type{Kind: LongKind}, []any{"bad"}},
		{"CORR", Type{Kind: DoubleKind}, []any{"bad", int64(1)}},
		{"CORR", Type{Kind: DoubleKind}, []any{int64(1), "bad"}},
		{"MIN", Type{Kind: LongKind}, []any{int64(1), "bad"}},
		{"MIN_BY", Type{Kind: LongKind}, []any{int64(1), "bad"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := &aggregateSpec{name: tc.name, typ: tc.typ}
			for _, v := range tc.values {
				spec.args = append(spec.args, constantBound(v, valueType(v)))
			}
			state := spec.state()
			err := state.add(e, nil)
			if err == nil && (tc.name == "MIN" || tc.name == "MIN_BY") {
				if tc.name == "MIN" {
					spec.args[0] = constantBound("bad", Type{Kind: StringKind})
				} else {
					spec.args[1] = constantBound(int64(1), Type{Kind: LongKind})
				}
				err = state.add(e, nil)
			}
			if err == nil {
				t.Fatal("expected an error")
			}
		})
	}
}

func TestGroupingSetLimits(t *testing.T) {
	columns := make([]*expression, 13)
	for i := range columns {
		columns[i] = &expression{kind: "column", path: []string{"x"}}
	}
	if _, err := groupingSets([]*expression{{kind: "call", name: "CUBE", args: columns}}, nil); err == nil {
		t.Fatal("expected cube limit")
	}
	cube := &expression{kind: "call", name: "CUBE", args: columns[:7]}
	if _, err := groupingSets([]*expression{cube, cube}, nil); err == nil {
		t.Fatal("expected grouping set limit")
	}
}

func TestAggregateOverflowAndInvalidIntervals(t *testing.T) {
	e := &execution{ctx: context.Background()}
	for _, tc := range []struct {
		name   string
		typ    Type
		values []any
	}{
		{"SUM", Type{Kind: LongKind}, []any{int64(math.MaxInt64), int64(1)}},
		{"SUM", Type{Kind: IntervalKind, Interval: "month"}, []any{Interval{Months: math.MaxInt64, Qualifier: "month"}, Interval{Months: 1, Qualifier: "month"}}},
		{"AVG", Type{Kind: IntervalKind, Interval: "month"}, []any{"bad"}},
	} {
		spec := &aggregateSpec{name: tc.name, typ: tc.typ, args: []boundExpr{slot(0, tc.typ)}}
		state := spec.state()
		var err error
		for _, v := range tc.values {
			if err = state.add(e, Row{v}); err != nil {
				break
			}
		}
		if err == nil {
			t.Errorf("%s accepted %v", tc.name, tc.values)
		}
	}
}
