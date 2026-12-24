package icebergsql

import (
	"bytes"
	"context"
	"math"
	"math/big"
	"testing"
)

func TestHashValueRepresentations(t *testing.T) {
	variant, err := ParseVariant("{\"a\": 1}")
	if err != nil {
		t.Fatal(err)
	}
	for _, wide := range []bool{false, true} {
		for _, tc := range []struct {
			name string
			v    any
			typ  Type
		}{
			{"bool", true, Type{Kind: BooleanKind}},
			{"float", 1.25, Type{Kind: FloatKind}},
			{"double", 1.25, Type{Kind: DoubleKind}},
			{"date", Date(-1), Type{Kind: DateKind}},
			{"time", Time(123), Type{Kind: TimeKind}},
			{"timestamp", Timestamp(123), Type{Kind: TimestampKind}},
			{"timestamp tz", TimestampTZ(123), Type{Kind: TimestampTZKind}},
			{"timestamp ns", TimestampNS(1234), Type{Kind: TimestampNSKind}},
			{"timestamp tz ns", TimestampTZNS(1234), Type{Kind: TimestampTZNSKind}},
			{"decimal", mustDecimal(t, "-1234567890123456789.12"), Type{Kind: DecimalKind, Precision: 21, Scale: 2}},
			{"calendar", Interval{Months: 2, Days: -3, Microseconds: 4, Qualifier: calendarQualifier}, Type{Kind: IntervalKind, Interval: calendarQualifier}},
			{"year month", Interval{Months: 12, Qualifier: "year"}, Type{Kind: IntervalKind, Interval: "year"}},
			{"day time", Interval{Microseconds: microsPerDay, Qualifier: "day"}, Type{Kind: IntervalKind, Interval: "day"}},
			{"variant", variant, Type{Kind: VariantKind}},
			{"array", []any{int64(1), nil, int64(2)}, Type{Kind: ArrayKind, Element: &Type{Kind: IntKind}}},
			{"struct", StructValue{int64(1), "a"}, Type{Kind: StructKind, Fields: []Column{{Type: Type{Kind: IntKind}}, {Type: Type{Kind: StringKind}}}}},
			{"map", MapValue{{"a", int64(1)}, {"b", int64(2)}}, Type{Kind: MapKind, Key: &Type{Kind: StringKind}, Value: &Type{Kind: IntKind}}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				got, err := sparkHashValue(tc.v, tc.typ, 42, wide, 0)
				if err != nil {
					t.Fatal(err)
				}
				again, err := sparkHashValue(tc.v, tc.typ, 42, wide, 0)
				if err != nil || got != again {
					t.Fatalf("unstable hash: %d, %d, %v", got, again, err)
				}
			})
		}
		for _, kind := range []Kind{FloatKind, DoubleKind} {
			typ := Type{Kind: kind}
			hash := func(v float64) uint64 {
				t.Helper()
				h, err := sparkHashValue(v, typ, 42, wide, 0)
				if err != nil {
					t.Fatal(err)
				}
				return h
			}
			if hash(math.Copysign(0, -1)) != hash(0) || hash(math.NaN()) != hash(math.Float64frombits(0x7ff0000000000001)) {
				t.Errorf("%s did not canonicalize floating-point values", kind)
			}
		}
		for _, v := range []any{struct{}{}, []any{struct{}{}}, StructValue{struct{}{}}, MapValue{{struct{}{}, int64(1)}}, MapValue{{"a", struct{}{}}}} {
			if _, err := sparkHashValue(v, Type{}, 42, wide, 0); !IsCode(err, InvalidArgument) {
				t.Errorf("unsupported %T: %v", v, err)
			}
		}
		if _, err := sparkHashValue(int64(1), Type{}, 42, wide, maxJSONDepth+1); !IsCode(err, InvalidArgument) {
			t.Errorf("depth: %v", err)
		}
	}
	for n, want := range map[int64][]byte{0: {0}, 127: {127}, 128: {0, 128}, -1: {255}, -128: {128}, -129: {255, 127}, -256: {255, 0}} {
		if got := signedBigEndian(big.NewInt(n)); !bytes.Equal(got, want) {
			t.Errorf("%d: %x, want %x", n, got, want)
		}
	}
}

func TestHashDigestOptions(t *testing.T) {
	s := NewSession()
	r, err := s.Query(context.Background(), "SELECT sha2(cast('abc' as binary), 224), sha2('abc', 384), sha2('abc', 512), sha2('abc', 128), crc32(cast('abc' as binary))")
	if err != nil || len(r.Rows) != 1 {
		t.Fatalf("digests: %#v, %v", r, err)
	}
	row := r.Rows[0]
	for i, length := range []int{56, 96, 128} {
		if s, ok := row[i].(string); !ok || len(s) != length {
			t.Errorf("digest %d: %#v", i, row[i])
		}
	}
	if row[3] != nil || row[4] != int64(891568578) {
		t.Fatalf("digests: %#v", row)
	}
}
