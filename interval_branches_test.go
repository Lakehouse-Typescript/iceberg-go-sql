package icebergsql

import (
	"math"
	"math/big"
	"reflect"
	"testing"
)

func TestIntervalParsingBoundaries(t *testing.T) {
	for _, tc := range []struct{ text, qualifier string }{
		{"", "day"}, {"1", "invalid"}, {"1", "year to day"},
		{"1", "day to second"}, {"1 24:00:00", "day to second"},
		{"1:60", "hour to minute"}, {"1:+2", "hour to minute"},
		{"1-12", "year to month"}, {"999999999999999999999", "year"},
	} {
		if _, err := parseQualifiedInterval(tc.text, tc.qualifier, 1); err == nil {
			t.Errorf("accepted %q %s", tc.text, tc.qualifier)
		}
	}
	for _, parts := range [][]string{nil, {"1"}, {"bad", "day"}, {"1", "day", "1", "month"}, {"1", "fortnight"}} {
		if _, err := intervalFromUnits(parts); err == nil {
			t.Errorf("accepted %v", parts)
		}
	}
	if _, err := checkedInterval(big.NewInt(1), "invalid"); err == nil {
		t.Fatal("accepted invalid qualifier")
	}
	if _, err := checkedInterval(new(big.Int).SetUint64(math.MaxUint64), "day"); !IsCode(err, Overflow) {
		t.Fatalf("interval overflow: %v", err)
	}
}

func TestIntervalArithmeticBoundaries(t *testing.T) {
	day := Interval{Microseconds: microsPerDay, Qualifier: "day"}
	month := Interval{Months: 1, Qualifier: "month"}
	calendar := Interval{Months: 1, Days: 2, Microseconds: 3, Qualifier: calendarQualifier}
	for _, tc := range []struct {
		a, b Interval
	}{
		{day, month}, {day, calendar}, {calendar, day}, {day, Interval{Qualifier: "invalid"}},
	} {
		if _, err := intervalBinary("+", tc.a, tc.b, Type{Kind: IntervalKind, Interval: "day"}); err == nil {
			t.Errorf("accepted %v + %v", tc.a, tc.b)
		}
	}
	if _, err := castInterval(day, "month"); !IsCode(err, InvalidCast) {
		t.Fatalf("cast: %v", err)
	}
	if _, err := negateInterval(Interval{Qualifier: "invalid"}); err == nil {
		t.Fatal("accepted invalid interval")
	}
	for _, tc := range []struct {
		value  Interval
		factor any
		divide bool
	}{
		{day, "bad", false}, {day, int64(0), true}, {Interval{Qualifier: "invalid"}, int64(2), false},
	} {
		if _, err := scaleInterval(tc.value, tc.factor, tc.divide); err == nil {
			t.Errorf("accepted %v %v", tc.value, tc.factor)
		}
	}
	for _, tc := range []struct {
		value    any
		interval Interval
		typ      Type
	}{
		{1, day, Type{Kind: DateKind}},
		{Date(0), Interval{Qualifier: "invalid"}, Type{Kind: DateKind}},
		{Date(0), calendar, Type{Kind: DateKind}},
		{Date(math.MaxInt32), day, Type{Kind: DateKind}},
		{TimestampNS(math.MaxInt64), Interval{Microseconds: 1, Qualifier: "second"}, Type{Kind: TimestampNSKind}},
		{Date(0), day, Type{Kind: StringKind}},
	} {
		if _, err := addTemporalInterval(tc.value, tc.interval, false, tc.typ); err == nil {
			t.Errorf("accepted %v + %v as %s", tc.value, tc.interval, tc.typ)
		}
	}
	for _, tc := range []struct {
		field string
		value Interval
		want  any
	}{
		{"YEAR", calendar, int64(0)}, {"MONTH", calendar, int64(1)},
		{"DAY", calendar, int64(2)}, {"HOUR", calendar, int64(0)},
		{"MINUTE", calendar, int64(0)}, {"SECOND", calendar, mustDecimal(t, "0.000003")},
		{"YEAR", Interval{Months: 13, Qualifier: "year to month"}, int64(1)},
		{"MONTH", Interval{Months: 13, Qualifier: "year to month"}, int64(1)},
		{"DAY", day, int64(1)},
		{"HOUR", Interval{Microseconds: 25 * microsPerHour, Qualifier: "day to hour"}, int64(1)},
		{"MINUTE", Interval{Microseconds: 61 * microsPerMinute, Qualifier: "hour to minute"}, int64(1)},
		{"SECOND", Interval{Microseconds: 61 * microsPerSecond, Qualifier: "minute to second"}, mustDecimal(t, "1.000000")},
	} {
		got, err := intervalFieldValue(tc.field, tc.value)
		if err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s from %v: %#v %v, want %#v", tc.field, tc.value, got, err, tc.want)
		}
	}
	for _, tc := range []struct {
		field string
		value Interval
	}{
		{"YEAR", day}, {"invalid", calendar}, {"DAY", Interval{Qualifier: "invalid"}},
		{"DAY", Interval{Days: math.MaxInt32 + 1, Qualifier: calendarQualifier}},
	} {
		if _, err := intervalFieldValue(tc.field, tc.value); err == nil {
			t.Errorf("accepted %s from %v", tc.field, tc.value)
		}
	}
}
