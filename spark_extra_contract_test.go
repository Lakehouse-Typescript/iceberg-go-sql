package icebergsql

import (
	"context"
	"math"
	"reflect"
	"testing"
)

func TestSparkExtraTypeAndValueErrors(t *testing.T) {
	e := &execution{ctx: context.Background()}
	integer := Type{Kind: LongKind}
	boolean := Type{Kind: BooleanKind}
	array := Type{Kind: ArrayKind, Element: &integer}
	interval := Type{Kind: IntervalKind, Interval: "day"}
	bound := func(v any, typ Type) boundExpr { return constantBound(v, typ) }
	for _, tc := range []struct {
		name string
		args []boundExpr
		code ErrorCode
	}{
		{"PMOD", []boundExpr{bound(true, boolean), bound(int64(1), integer)}, InvalidArgument},
		{"ARRAY_REMOVE", []boundExpr{bound([]any{int64(1)}, array), bound(true, boolean)}, InvalidArgument},
		{"ARRAY_REMOVE", []boundExpr{bound("not an array", array), bound(int64(1), integer)}, InvalidArgument},
		{"ARRAY_REMOVE", []boundExpr{bound([]any{"bad"}, array), bound(int64(1), integer)}, InvalidCast},
		{"SEQUENCE", []boundExpr{bound(true, boolean), bound(int64(1), integer)}, InvalidArgument},
		{"DATE_FORMAT", []boundExpr{bound("bad", Type{Kind: DateKind}), bound("yyyy", Type{Kind: StringKind})}, InvalidCast},
		{"TO_DATE", []boundExpr{bound(StructValue{}, Type{Kind: StructKind}), bound("yyyy", Type{Kind: StringKind})}, InvalidCast},
		{"DATE_FORMAT", []boundExpr{bound(Date(0), Type{Kind: DateKind}), bound(StructValue{}, Type{Kind: StructKind})}, InvalidCast},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, err := bindSparkExtra(tc.name, tc.args)
			if err == nil {
				_, err = b.eval(e, nil)
			}
			if !IsCode(err, tc.code) {
				t.Fatalf("got %v, want %s", err, tc.code)
			}
		})
	}
	b, err := bindSparkExtra("TRY_DIVIDE", []boundExpr{
		bound(Interval{Microseconds: microsPerDay, Qualifier: "day"}, interval),
		bound(int64(0), integer),
	})
	if err != nil {
		t.Fatal(err)
	}
	if v, err := b.eval(e, nil); v != nil || err != nil {
		t.Fatalf("interval try divide by zero: %#v, %v", v, err)
	}
	b, err = bindSparkExtra("ARRAY_REMOVE", []boundExpr{bound(nil, Type{Kind: NullKind}), bound(int64(1), integer)})
	if err != nil {
		t.Fatal(err)
	}
	if v, err := b.eval(e, nil); v != nil || err != nil {
		t.Fatalf("null array: %#v, %v", v, err)
	}
}

func TestSparkLocateAndSequenceProgress(t *testing.T) {
	e := &execution{ctx: context.Background()}
	str := Type{Kind: StringKind}
	integer := Type{Kind: LongKind}
	for _, tc := range []struct {
		needle, input string
		start, want   int64
	}{
		{"a", "abc", 0, 0}, {"a", "abc", 4, 0}, {"z", "abc", 1, 0},
		{"", "abc", 2, 1}, {"é", "aéé", 3, 3},
	} {
		b, err := bindSparkExtra("LOCATE", []boundExpr{
			constantBound(tc.needle, str), constantBound(tc.input, str), constantBound(tc.start, integer),
		})
		if err != nil {
			t.Fatal(err)
		}
		got, err := b.eval(e, nil)
		if err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%q in %q from %d: %#v, %v", tc.needle, tc.input, tc.start, got, err)
		}
	}
	for _, tc := range []struct {
		typ    Type
		values []any
		code   ErrorCode
	}{
		{integer, []any{int64(1), "bad"}, InvalidCast},
		{integer, []any{int64(1), int64(3), "bad"}, InvalidCast},
		{Type{Kind: DoubleKind}, []any{1e20, 2e20, 1.0}, InvalidArgument},
		{integer, []any{int64(math.MaxInt64 - 1), int64(math.MaxInt64), int64(2)}, Overflow},
	} {
		if _, err := sequenceValues(e, tc.typ, tc.values, false); !IsCode(err, tc.code) {
			t.Errorf("sequence %v: got %v, want %s", tc.values, err, tc.code)
		}
	}
	if _, err := sparkDateExtra("MONTHS_BETWEEN", []any{Date(0), "bad"}); err == nil {
		t.Fatal("expected invalid second date")
	}
	if _, err := sparkDateExtra("ADD_MONTHS", []any{Date(0), "bad"}); err == nil {
		t.Fatal("expected invalid month count")
	}
	if _, err := sparkDateExtra("MONTHS_BETWEEN", []any{Date(2), Date(0)}); err != nil {
		t.Fatal(err)
	}
}
