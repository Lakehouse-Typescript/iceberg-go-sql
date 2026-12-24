package icebergsql

import (
	"context"
	"math"
	"testing"
)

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
