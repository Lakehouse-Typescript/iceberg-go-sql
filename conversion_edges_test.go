package icebergsql

import (
	"math"
	"reflect"
	"testing"
)

func TestTimestampPrecisionConversions(t *testing.T) {
	inputs := []any{Date(-1), Timestamp(-1234), TimestampTZ(-1234), TimestampNS(-1234001), TimestampTZNS(-1234001)}
	want := [][]any{
		{Timestamp(-microsPerDay), TimestampTZ(-microsPerDay), TimestampNS(-microsPerDay * 1000), TimestampTZNS(-microsPerDay * 1000)},
		{Timestamp(-1234), TimestampTZ(-1234), TimestampNS(-1234000), TimestampTZNS(-1234000)},
		{Timestamp(-1234), TimestampTZ(-1234), TimestampNS(-1234000), TimestampTZNS(-1234000)},
		{Timestamp(-1235), TimestampTZ(-1235), TimestampNS(-1234001), TimestampTZNS(-1234001)},
		{Timestamp(-1235), TimestampTZ(-1235), TimestampNS(-1234001), TimestampTZNS(-1234001)},
	}
	for i, input := range inputs {
		for j, kind := range []Kind{TimestampKind, TimestampTZKind, TimestampNSKind, TimestampTZNSKind} {
			got, err := castValue(input, Type{Kind: kind})
			if err != nil || !reflect.DeepEqual(got, want[i][j]) {
				t.Errorf("%T to %s: %#v, %v; want %#v", input, kind, got, err, want[i][j])
			}
		}
	}
	for _, kind := range []Kind{TimestampNSKind, TimestampTZNSKind} {
		for _, input := range []any{Timestamp(math.MaxInt64), TimestampTZ(math.MinInt64)} {
			if _, err := castValue(input, Type{Kind: kind}); !IsCode(err, Overflow) {
				t.Errorf("%T to %s: %v", input, kind, err)
			}
		}
	}
}

func TestIntervalAndNestedOrderingBoundaries(t *testing.T) {
	calendar := Type{Kind: IntervalKind, Interval: calendarQualifier}
	for _, tc := range []struct {
		a, b any
		want int
	}{
		{Interval{Months: 1, Qualifier: calendarQualifier}, Interval{Months: 2, Qualifier: calendarQualifier}, -1},
		{Interval{Days: 1, Qualifier: calendarQualifier}, Interval{Days: 2, Qualifier: calendarQualifier}, -1},
		{Interval{Microseconds: 1, Qualifier: calendarQualifier}, Interval{Microseconds: 2, Qualifier: calendarQualifier}, -1},
	} {
		got, err := compareValues(tc.a, tc.b, calendar)
		if err != nil || got != tc.want {
			t.Errorf("%v vs %v: %d, %v", tc.a, tc.b, got, err)
		}
	}
	integer := Type{Kind: IntKind}
	text := Type{Kind: StringKind}
	array := Type{Kind: ArrayKind, Element: &integer}
	record := Type{Kind: StructKind, Fields: []Column{{Type: integer}, {Type: text}}}
	for _, tc := range []struct {
		a, b any
		typ  Type
		want int
	}{
		{[]any{nil}, []any{nil}, array, 0},
		{[]any{int64(1)}, []any{int64(1), int64(2)}, array, -1},
		{StructValue{nil, "x"}, StructValue{nil, "x"}, record, 0},
		{StructValue{nil, "x"}, StructValue{int64(1), "x"}, record, -1},
		{StructValue{int64(1), nil}, StructValue{int64(1), "x"}, record, -1},
		{StructValue{int64(2), "x"}, StructValue{int64(1), "x"}, record, 1},
	} {
		got, err := compareValues(tc.a, tc.b, tc.typ)
		if err != nil || got != tc.want {
			t.Errorf("%#v vs %#v: %d, %v", tc.a, tc.b, got, err)
		}
	}
	mapType := Type{Kind: MapKind, Key: &text, Value: &integer}
	if _, err := compareValues(MapValue{{"a", int64(1)}}, MapValue{{"a", int64(2)}}, mapType); !IsCode(err, Unsupported) {
		t.Fatalf("map ordering: %v", err)
	}
	interval := Type{Kind: IntervalKind, Interval: "day to second"}
	got, err := castValue("INTERVAL '1 02:03:04' day to second", interval)
	if err != nil || testType[Interval](t, got).Microseconds != microsPerDay+2*microsPerHour+3*microsPerMinute+4*microsPerSecond {
		t.Fatalf("interval cast: %#v, %v", got, err)
	}
	for _, input := range []string{"INTERVAL '1' month", "INTERVAL '1"} {
		if _, err := castValue(input, interval); !IsCode(err, InvalidCast) {
			t.Errorf("%q: %v", input, err)
		}
	}
	if _, err := commonType(Type{Kind: StringKind}, Type{Kind: BooleanKind}); err != nil {
		t.Fatal(err)
	}
	if _, err := commonType(Type{Kind: StringKind}, Type{Kind: VariantKind}); !IsCode(err, InvalidArgument) {
		t.Fatalf("incompatible types: %v", err)
	}
}
