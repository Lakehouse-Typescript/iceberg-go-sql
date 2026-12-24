package icebergsql

import (
	"math"
	"testing"
)

func TestIntervalTypeAndValueEdges(t *testing.T) {
	null := Type{Kind: NullKind}
	date := Type{Kind: DateKind}
	integer := Type{Kind: LongKind}
	ts := Type{Kind: TimestampNSKind}
	invalid := Type{Kind: IntervalKind, Interval: "invalid"}
	day := Type{Kind: IntervalKind, Interval: "day"}
	cal := Type{Kind: IntervalKind, Interval: calendarQualifier}
	for _, tc := range []struct {
		op   string
		a, b Type
		want Kind
		bad  bool
	}{
		{"+", null, day, IntervalKind, false},
		{"*", null, cal, IntervalKind, false},
		{"*", null, invalid, "", true},
		{"/", null, day, "", true},
		{"+", null, date, DateKind, false},
		{"-", null, date, IntervalKind, false},
		{"-", null, ts, IntervalKind, false},
		{"*", integer, invalid, "", true},
		{"+", date, invalid, "", true},
		{"+", integer, date, DateKind, false},
		{"+", day, date, DateKind, false},
		{"-", ts, date, IntervalKind, false},
	} {
		got, handled, err := intervalArithmeticType(tc.op, tc.a, tc.b)
		if !handled || (err != nil) != tc.bad || !tc.bad && got.Kind != tc.want {
			t.Errorf("%s %s %s: %s, %v, %v", tc.a, tc.op, tc.b, got, handled, err)
		}
	}
	for _, tc := range []struct {
		op   string
		a, b any
		typ  Type
		bad  bool
	}{
		{"+", int64(2), Date(0), date, false},
		{"+", Date(0), "bad", date, true},
		{"+", Date(math.MaxInt32), int64(1), date, true},
		{"-", "bad", Timestamp(0), Type{Kind: IntervalKind, Interval: "day to second"}, true},
		{"-", Timestamp(0), "bad", Type{Kind: IntervalKind, Interval: "day to second"}, true},
		{"+", Interval{Qualifier: "day", Microseconds: microsPerDay}, Date(0), date, false},
		{"+", "bad", int64(1), date, true},
	} {
		if _, err := intervalArithmetic(tc.op, tc.a, tc.b, tc.typ); (err != nil) != tc.bad {
			t.Errorf("%v %s %v: %v", tc.a, tc.op, tc.b, err)
		}
	}
	for _, tc := range []struct {
		value any
		typ   Type
	}{
		{TimestampNS(0), Type{Kind: TimestampNSKind}},
		{TimestampTZNS(0), Type{Kind: TimestampTZNSKind}},
	} {
		got, err := addTemporalInterval(tc.value, Interval{Qualifier: "second", Microseconds: 1}, false, tc.typ)
		if err != nil || valueType(got).Kind != tc.typ.Kind {
			t.Errorf("%s: %T %v", tc.typ, got, err)
		}
	}
}
