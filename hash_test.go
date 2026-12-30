package icebergsql

import (
	"bytes"
	"context"
	"encoding/json"
	"math"
	"math/big"
	"os"
	"reflect"
	"testing"
)

func TestSparkHashFunctions(t *testing.T) {
	s := NewSession()
	cases := []struct {
		sql  string
		want Row
	}{
		{"SELECT hash(TIMESTAMP '2020-01-01 00:00:00'), hash(CAST(1.25 AS DECIMAL(19,2))), hash(array(1.25D)), hash(named_struct('a',1.25D)), hash(1.25F), hash(array(1D)), hash(named_struct('a',1D)), hash(array(1.25F))",
			Row{int64(-1486022740), int64(-1153375511), int64(1919146617), int64(1919146617), int64(1410698154), int64(-460888942), int64(-460888942), int64(1410698154)}},
		{"SELECT hash('abc'), hash('abcd'), hash('é'), hash(1), hash(1L), hash(NULL), hash(1, 'abc'), xxhash64('abc'), xxhash64(1), xxhash64(1L), xxhash64(NULL)",
			Row{int64(1322437556), int64(-396302900), int64(2119106806), int64(-559580957), int64(-1712319331), int64(42), int64(-1267584506), int64(1423657621850124518), int64(-6698625589789238999), int64(-7001672635703045582), int64(42)}},
		{"SELECT md5('abc'), sha1('abc'), sha2('abc',256), sha2('abc',128), crc32('abc'), md5(NULL)",
			Row{"900150983cd24fb0d6963f7d28e17f72", "a9993e364706816aba3e25717850c26c9cd0d89d", "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", nil, int64(891568578), nil}},
	}
	for _, tc := range cases {
		t.Run(tc.sql, func(t *testing.T) {
			r, err := s.Query(context.Background(), tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(r.Rows, []Row{tc.want}) {
				t.Fatalf("got %#v, want %#v", r.Rows, tc.want)
			}
		})
	}
	for _, sql := range []string{"SELECT hash()", "SELECT md5(1)", "SELECT sha2('x','bad')"} {
		if _, err := s.Query(context.Background(), sql); !IsCode(err, InvalidArgument) {
			t.Errorf("%s: %v", sql, err)
		}
	}
}

func TestSparkHashReference(t *testing.T) {
	data, err := os.ReadFile("testdata/spark-4.0.1-hashes.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Expr     string `json:"expr"`
		Hash     int64  `json:"hash"`
		XXHash64 int64  `json:"xxhash64"`
	}
	if err := json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	s := NewSession()
	for _, tc := range cases {
		t.Run(tc.Expr, func(t *testing.T) {
			r, err := s.Query(context.Background(), "SELECT hash("+tc.Expr+"), xxhash64("+tc.Expr+")")
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(r.Rows, []Row{{tc.Hash, tc.XXHash64}}) {
				t.Fatalf("got %#v, want %d and %d", r.Rows, tc.Hash, tc.XXHash64)
			}
		})
	}
}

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
