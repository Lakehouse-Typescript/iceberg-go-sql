package icebergsql

import (
	"math"
	"reflect"
	"strings"
	"testing"
)

func TestCastValueRepresentations(t *testing.T) {
	integer := Type{Kind: IntKind}
	text := Type{Kind: StringKind}
	array := Type{Kind: ArrayKind, Element: &integer}
	record := Type{Kind: StructKind, Fields: []Column{{Name: "n", Type: integer}, {Name: "s", Type: text}}}
	mapping := Type{Kind: MapKind, Key: &text, Value: &integer}
	decimal := Type{Kind: DecimalKind, Precision: 5, Scale: 2}
	cases := []struct {
		name   string
		input  any
		target Type
		want   any
		code   ErrorCode
	}{
		{"null", nil, integer, nil, ""},
		{"true text", " YES ", Type{Kind: BooleanKind}, true, ""},
		{"false text", "f", Type{Kind: BooleanKind}, false, ""},
		{"integer boolean", int64(-2), Type{Kind: BooleanKind}, true, ""},
		{"float boolean", float64(0), Type{Kind: BooleanKind}, false, ""},
		{"bad boolean", "maybe", Type{Kind: BooleanKind}, nil, InvalidCast},
		{"true integer", true, integer, int64(1), ""},
		{"false integer", false, integer, int64(0), ""},
		{"truncate float", -3.9, integer, int64(-3), ""},
		{"decimal integer", mustDecimal(t, "-12.8"), integer, int64(-12), ""},
		{"integer text", " 42 ", integer, int64(42), ""},
		{"integer syntax", "4.2", integer, nil, InvalidCast},
		{"integer range", "9223372036854775808", Type{Kind: LongKind}, nil, Overflow},
		{"integer narrowing", int64(math.MaxInt32) + 1, integer, nil, Overflow},
		{"float nan integer", math.NaN(), integer, nil, Overflow},
		{"float infinity integer", math.Inf(1), integer, nil, Overflow},
		{"decimal overflow integer", mustDecimal(t, "99999999999999999999"), Type{Kind: LongKind}, nil, Overflow},
		{"integer float", int64(4), Type{Kind: DoubleKind}, float64(4), ""},
		{"boolean float", true, Type{Kind: DoubleKind}, float64(1), ""},
		{"decimal float", mustDecimal(t, "1.25"), Type{Kind: DoubleKind}, float64(1.25), ""},
		{"text float", "2.5", Type{Kind: FloatKind}, float64(2.5), ""},
		{"bad float", "x", Type{Kind: DoubleKind}, nil, InvalidCast},
		{"rounded decimal", "-12.345", decimal, mustDecimal(t, "-12.35"), ""},
		{"integer decimal", int64(12), decimal, mustDecimal(t, "12.00"), ""},
		{"float decimal", 1.25, decimal, mustDecimal(t, "1.25"), ""},
		{"decimal precision", "1000", decimal, nil, Overflow},
		{"decimal invalid type", true, decimal, nil, InvalidCast},
		{"decimal nan", math.NaN(), decimal, nil, InvalidCast},
		{"decimal invalid precision", int64(1), Type{Kind: DecimalKind, Precision: 0}, nil, InvalidCast},
		{"decimal invalid scale", int64(1), Type{Kind: DecimalKind, Precision: 2, Scale: 3}, nil, InvalidCast},
		{"text from number", int64(42), text, "42", ""},
		{"binary text", "abc", Type{Kind: BinaryKind, Length: 3}, []byte("abc"), ""},
		{"binary length", "abc", Type{Kind: BinaryKind, Length: 2}, nil, InvalidCast},
		{"date text", "1969-12-31", Type{Kind: DateKind}, Date(-1), ""},
		{"negative timestamp date", Timestamp(-1), Type{Kind: DateKind}, Date(-1), ""},
		{"negative zoned date", TimestampTZ(-1), Type{Kind: DateKind}, Date(-1), ""},
		{"timestamp from date", Date(1), Type{Kind: TimestampKind}, Timestamp(microsPerDay), ""},
		{"timestamp to zone", Timestamp(42), Type{Kind: TimestampTZKind}, TimestampTZ(42), ""},
		{"nanosecond to microsecond", TimestampNS(-1), Type{Kind: TimestampKind}, Timestamp(-1), ""},
		{"nanosecond zone", "1970-01-01T00:00:00.000000123Z", Type{Kind: TimestampTZNSKind}, TimestampTZNS(123), ""},
		{"nanosecond wall", "1970-01-01 00:00:00.000000123", Type{Kind: TimestampNSKind}, TimestampNS(123), ""},
		{"nanosecond overflow", "2300-01-01", Type{Kind: TimestampNSKind}, nil, Overflow},
		{"nanosecond invalid", "bad", Type{Kind: TimestampTZNSKind}, nil, InvalidCast},
		{"nanosecond conversion overflow", Timestamp(math.MaxInt64), Type{Kind: TimestampNSKind}, nil, Overflow},
		{"time text", "12:34:56.000123", Type{Kind: TimeKind}, Time(12*microsPerHour + 34*microsPerMinute + 56*microsPerSecond + 123), ""},
		{"bad time", "25:00:00", Type{Kind: TimeKind}, nil, InvalidCast},
		{"uuid", "ABCDEF01-2345-6789-ABCD-EF0123456789", Type{Kind: UUIDKind}, "abcdef01-2345-6789-abcd-ef0123456789", ""},
		{"uuid separator", "abcdef01_2345-6789-abcd-ef0123456789", Type{Kind: UUIDKind}, nil, InvalidCast},
		{"uuid digit", "abcdef01-2345-6789-abcd-ef012345678z", Type{Kind: UUIDKind}, nil, InvalidCast},
		{"uuid length", "short", Type{Kind: UUIDKind}, nil, InvalidCast},
		{"array", []any{"1", nil, int64(2)}, array, []any{int64(1), nil, int64(2)}, ""},
		{"array element error", []any{"bad"}, array, nil, InvalidCast},
		{"struct", StructValue{"3", int64(4)}, record, StructValue{int64(3), "4"}, ""},
		{"struct field error", StructValue{"bad", "x"}, record, nil, InvalidCast},
		{"map", MapValue{{"a", "1"}}, mapping, MapValue{{"a", int64(1)}}, ""},
		{"map null key", MapValue{{nil, 1}}, mapping, nil, InvalidArgument},
		{"map value error", MapValue{{"a", "bad"}}, mapping, nil, InvalidCast},
		{"wrong representation", struct{}{}, integer, nil, InvalidCast},
		{"null target", int64(1), Type{Kind: NullKind}, nil, InvalidCast},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := castValue(tc.input, tc.target)
			if tc.code != "" {
				if !IsCode(err, tc.code) {
					t.Fatalf("cast %v to %s got %v, want %s", tc.input, tc.target, err, tc.code)
				}
				return
			}
			if err != nil || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("cast %v to %s got %#v, %v, want %#v", tc.input, tc.target, got, err, tc.want)
			}
		})
	}
}

func TestCommonTypesAndOrdering(t *testing.T) {
	integer, long := Type{Kind: IntKind}, Type{Kind: LongKind}
	text, double := Type{Kind: StringKind}, Type{Kind: DoubleKind}
	dec := Type{Kind: DecimalKind, Precision: 8, Scale: 3}
	array := func(e Type) Type { return Type{Kind: ArrayKind, Element: &e} }
	for _, tc := range []struct {
		a, b Type
		want string
	}{
		{Type{Kind: NullKind}, integer, "int"},
		{integer, Type{Kind: NullKind}, "int"},
		{integer, long, "bigint"},
		{integer, dec, "decimal(13,3)"},
		{dec, double, "double"},
		{integer, Type{Kind: FloatKind}, "float"},
		{text, integer, "bigint"},
		{double, text, "double"},
		{Type{Kind: DateKind}, Type{Kind: TimestampKind}, "timestamp_ntz"},
		{Type{Kind: TimestampKind}, Type{Kind: TimestampTZKind}, "timestamp"},
		{Type{Kind: BinaryKind, Length: 2}, Type{Kind: BinaryKind, Length: 3}, "binary"},
		{array(integer), array(long), "array<bigint>"},
	} {
		t.Run(tc.a.String()+"+"+tc.b.String(), func(t *testing.T) {
			got, err := commonType(tc.a, tc.b)
			if err != nil || got.String() != tc.want {
				t.Fatalf("got %s, %v; want %s", got, err, tc.want)
			}
		})
	}
	if _, err := commonType(Type{Kind: BooleanKind}, long); !IsCode(err, InvalidArgument) {
		t.Fatalf("incompatible types: %v", err)
	}
	for _, tc := range []struct {
		a, b any
		typ  Type
		want int
	}{
		{false, true, Type{Kind: BooleanKind}, -1},
		{true, false, Type{Kind: BooleanKind}, 1},
		{math.NaN(), math.NaN(), double, 0},
		{math.NaN(), 1.0, double, 1},
		{1.0, math.NaN(), double, -1},
		{1.0, 2.0, double, -1},
		{2.0, 1.0, double, 1},
		{mustDecimal(t, "1.20"), mustDecimal(t, "1.2"), dec, 0},
		{[]byte("b"), []byte("a"), Type{Kind: BinaryKind}, 1},
		{Date(1), Date(2), Type{Kind: DateKind}, -1},
		{Time(2), Time(1), Type{Kind: TimeKind}, 1},
		{Timestamp(1), Timestamp(1), Type{Kind: TimestampKind}, 0},
		{TimestampTZ(1), TimestampTZ(2), Type{Kind: TimestampTZKind}, -1},
		{TimestampNS(1), TimestampNS(2), Type{Kind: TimestampNSKind}, -1},
		{TimestampTZNS(2), TimestampTZNS(1), Type{Kind: TimestampTZNSKind}, 1},
		{[]any{nil, int64(1)}, []any{int64(0)}, array(integer), -1},
		{[]any{int64(1)}, []any{nil}, array(integer), 1},
		{[]any{nil}, []any{nil, int64(1)}, array(integer), -1},
		{[]any{int64(1)}, []any{int64(2)}, array(integer), -1},
		{StructValue{nil}, StructValue{int64(1)}, Type{Kind: StructKind, Fields: []Column{{Type: integer}}}, -1},
		{Interval{Months: 1, Qualifier: "month"}, Interval{Months: 2, Qualifier: "month"}, Type{Kind: IntervalKind, Interval: "month"}, -1},
		{Interval{Days: 1, Qualifier: calendarQualifier}, Interval{Days: 2, Qualifier: calendarQualifier}, Type{Kind: IntervalKind, Interval: calendarQualifier}, -1},
	} {
		got, err := compareValues(tc.a, tc.b, tc.typ)
		if err != nil || got != tc.want {
			t.Errorf("compare %#v and %#v as %s got %d, %v; want %d", tc.a, tc.b, tc.typ, got, err, tc.want)
		}
	}
	if _, err := compareValues(nil, int64(1), integer); !IsCode(err, InvalidArgument) {
		t.Fatalf("null ordering: %v", err)
	}
	if _, err := compareValues("bad", int64(1), integer); !IsCode(err, InvalidCast) {
		t.Fatalf("invalid ordering: %v", err)
	}
	if _, err := ParseDecimal(strings.Repeat("9", 39)); !IsCode(err, Overflow) {
		t.Fatalf("decimal precision: %v", err)
	}
}
