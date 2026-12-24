package icebergsql

import (
	"context"
	"math"
	"reflect"
	"testing"
)

func TestCalendarSequenceAndOverflow(t *testing.T) {
	date := func(s string) Date {
		t.Helper()
		d, err := ParseDate(s)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	e := &execution{ctx: context.Background()}
	start, stop := date("2024-01-31"), date("2024-04-30")
	got, err := sequenceValues(e, Type{Kind: DateKind}, []any{start, stop, Interval{Months: 1, Qualifier: calendarQualifier}}, true)
	want := []any{start, date("2024-02-29"), date("2024-03-31"), stop}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("calendar sequence: %#v, %v; want %#v", got, err, want)
	}
	for _, step := range []Interval{
		{Months: -1, Qualifier: calendarQualifier},
		{Qualifier: calendarQualifier},
		{Months: math.MaxInt32, Qualifier: "month"},
	} {
		if _, err := sequenceValues(e, Type{Kind: DateKind}, []any{start, stop, step}, true); err == nil && step.Months <= 0 {
			t.Errorf("accepted step %#v", step)
		}
	}
}

func TestSparkExtraEvaluationErrors(t *testing.T) {
	e := &execution{ctx: context.Background(), budget: &queryBudget{limits: Limits{MaxStringBytes: 3}}}
	for _, tc := range []struct {
		name string
		args []boundExpr
		code ErrorCode
	}{
		{"ISNAN", []boundExpr{constantBound("bad", Type{Kind: DoubleKind})}, InvalidCast},
		{"ASCII", []boundExpr{constantBound(StructValue{}, Type{Kind: StructKind})}, InvalidCast},
		{"CHR", []boundExpr{constantBound("bad", Type{Kind: IntKind})}, InvalidCast},
		{"LOCATE", []boundExpr{constantBound("a", Type{Kind: StringKind}), constantBound("abc", Type{Kind: StringKind}), constantBound("bad", Type{Kind: IntKind})}, InvalidCast},
		{"DATE_FORMAT", []boundExpr{constantBound("bad", Type{Kind: StringKind}), constantBound("yyyy", Type{Kind: StringKind})}, InvalidCast},
		{"DATE_FORMAT", []boundExpr{constantBound(Date(0), Type{Kind: DateKind}), constantBound("QQ", Type{Kind: StringKind})}, InvalidArgument},
		{"DATE_FORMAT", []boundExpr{constantBound(Date(0), Type{Kind: DateKind}), constantBound("yyyy", Type{Kind: StringKind})}, LimitExceeded},
		{"TO_DATE", []boundExpr{constantBound("bad", Type{Kind: StringKind}), constantBound("yyyy-MM-dd", Type{Kind: StringKind})}, InvalidCast},
		{"TO_TIMESTAMP", []boundExpr{constantBound("2024", Type{Kind: StringKind}), constantBound("SSS", Type{Kind: StringKind})}, InvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, err := bindSparkExtra(tc.name, tc.args)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := b.eval(e, nil); !IsCode(err, tc.code) {
				t.Fatalf("got %v, want %s", err, tc.code)
			}
		})
	}
	for _, tc := range []struct {
		name string
		args []any
	}{
		{"ADD_MONTHS", []any{Date(0), "bad"}},
		{"NEXT_DAY", []any{Date(0), StructValue{}}},
		{"MONTHS_BETWEEN", []any{Date(0), "bad"}},
		{"UNKNOWN", []any{Date(0)}},
	} {
		if _, err := sparkDateExtra(tc.name, tc.args); err == nil {
			t.Errorf("%s accepted %#v", tc.name, tc.args)
		}
	}
}
