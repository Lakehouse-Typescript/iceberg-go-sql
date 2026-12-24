package icebergsql

import (
	"context"
	"errors"
	"math"
	"reflect"
	"testing"
	"time"
)

func TestSparkSequenceBoundaries(t *testing.T) {
	e := &execution{ctx: context.Background()}
	for _, tc := range []struct {
		typ      Type
		values   []any
		temporal bool
		want     []any
	}{
		{Type{Kind: LongKind}, []any{int64(5), int64(1), int64(-2)}, false, []any{int64(5), int64(3), int64(1)}},
		{Type{Kind: LongKind}, []any{int64(1), int64(6), int64(2)}, false, []any{int64(1), int64(3), int64(5)}},
		{Type{Kind: DateKind}, []any{Date(0), Date(2)}, true, []any{Date(0), Date(1), Date(2)}},
		{Type{Kind: DateKind}, []any{Date(2), Date(0)}, true, []any{Date(2), Date(1), Date(0)}},
	} {
		got, err := sequenceValues(e, tc.typ, tc.values, tc.temporal)
		if err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%v: got %#v, %v, want %#v", tc.values, got, err, tc.want)
		}
	}
	for _, tc := range []struct {
		typ      Type
		values   []any
		temporal bool
	}{
		{Type{Kind: LongKind}, []any{"bad", int64(2)}, false},
		{Type{Kind: LongKind}, []any{int64(1), "bad"}, false},
		{Type{Kind: LongKind}, []any{int64(1), int64(3), int64(0)}, false},
		{Type{Kind: LongKind}, []any{int64(1), int64(3), int64(-1)}, false},
		{Type{Kind: DateKind}, []any{Date(0), Date(2), Interval{Qualifier: "invalid"}}, true},
	} {
		if _, err := sequenceValues(e, tc.typ, tc.values, tc.temporal); err == nil {
			t.Errorf("accepted %v", tc.values)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := sequenceValues(&execution{ctx: ctx}, Type{Kind: LongKind}, []any{int64(1), int64(2000)}, false); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled sequence: %v", err)
	}
	limited := &execution{ctx: context.Background(), budget: &queryBudget{limits: Limits{MaxWorkingMemoryBytes: 10}}}
	if _, err := sequenceValues(limited, Type{Kind: LongKind}, []any{int64(1), int64(3)}, false); !IsCode(err, LimitExceeded) {
		t.Fatalf("sequence memory limit: %v", err)
	}
}

func TestSparkDateValidation(t *testing.T) {
	for _, values := range [][]any{
		{"bad", int64(1), int64(1)}, {int64(2024), "bad", int64(1)},
		{int64(2024), int64(1), "bad"}, {int64(0), int64(1), int64(1)},
		{int64(2023), int64(2), int64(29)},
	} {
		if _, err := sparkDateExtra("MAKE_DATE", values); err == nil {
			t.Errorf("accepted date %v", values)
		}
	}
	if _, err := dateFromTime(time.Unix((int64(math.MaxInt32)+1)*86400, 0)); !IsCode(err, Overflow) {
		t.Fatalf("date overflow: %v", err)
	}
	for _, tc := range []struct {
		name   string
		values []any
		want   any
	}{
		{"NEXT_DAY", []any{Date(0), "M"}, nil},
		{"NEXT_DAY", []any{Date(0), "unknown"}, nil},
		{"NEXT_DAY", []any{Date(0), "Thursday"}, Date(7)},
		{"MONTHS_BETWEEN", []any{Date(31), Date(0), false}, 1.0},
	} {
		got, err := sparkDateExtra(tc.name, tc.values)
		if err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s %v: got %#v, %v, want %#v", tc.name, tc.values, got, err, tc.want)
		}
	}
}

func TestSparkExtraBindingErrors(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []boundExpr
	}{
		{"ISNAN", nil}, {"ISNAN", []boundExpr{constantBound("x", Type{Kind: StringKind})}},
		{"PMOD", nil}, {"ARRAY_REMOVE", []boundExpr{constantBound(int64(1), Type{Kind: LongKind}), constantBound(int64(1), Type{Kind: LongKind})}},
		{"SEQUENCE", []boundExpr{constantBound("a", Type{Kind: StringKind}), constantBound("z", Type{Kind: StringKind})}},
		{"SEQUENCE", []boundExpr{constantBound(Date(0), Type{Kind: DateKind}), constantBound(Date(1), Type{Kind: DateKind}), constantBound(int64(1), Type{Kind: LongKind})}},
		{"ASCII", nil}, {"LOCATE", nil}, {"DATEADD", nil}, {"MAKE_DATE", nil}, {"DATE_FORMAT", nil},
		{"UNKNOWN", nil},
	} {
		if _, err := bindSparkExtra(tc.name, tc.args); err == nil {
			t.Errorf("%s: expected binding error", tc.name)
		}
	}
}
