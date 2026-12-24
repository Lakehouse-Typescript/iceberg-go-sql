package icebergsql

import (
	"context"
	"testing"
)

func TestScalarArgumentFailures(t *testing.T) {
	s := NewSession()
	for _, expr := range []string{
		"if(cast('bad' as boolean), 1, 2)",
		"if(true, cast('bad' as int), 2)",
		"nvl2(cast('bad' as int), 1, 2)",
		"nvl2(NULL, 1, cast('bad' as int))",
		"nanvl(cast('bad' as double), 1D)",
		"nanvl(cast('NaN' as double), cast('bad' as double))",
		"nullifzero(cast('bad' as int))",
		"nullif(cast('bad' as int), 1)",
		"greatest(1, cast('bad' as int))",
		"array(cast('bad' as int))",
		"struct(cast('bad' as int))",
		"map(cast('bad' as int), 1)",
		"map('a', cast('bad' as int))",
		"concat_ws(cast(cast('bad' as int) as string), 'x')",
		"concat('a', cast(cast('bad' as int) as string))",
		"substring('abc', cast('bad' as int))",
		"substring('abc', 1, cast('bad' as int))",
		"split('a,b', ',', cast('bad' as int))",
		"regexp_replace('abc', 'a', 'x', cast('bad' as int))",
		"floor(1.25, cast('bad' as int))",
		"date_part('year', cast('bad' as date))",
	} {
		t.Run(expr, func(t *testing.T) {
			if _, err := s.Query(context.Background(), "SELECT "+expr); !IsCode(err, InvalidCast) {
				t.Fatalf("got %v", err)
			}
		})
	}
}

func TestScalarLimitsAndConversions(t *testing.T) {
	s, err := NewSessionWithLimits(Limits{MaxStringBytes: 5, MaxWorkingMemoryBytes: 64})
	if err != nil {
		t.Fatal(err)
	}
	for _, expr := range []string{
		"concat('abc', 'def')", "'abc' || 'def'", "replace('aaa', 'a', 'xx')",
		"regexp_replace('aaa', 'a', 'xx')", "repeat('ab', 3)",
		"lpad('a', 10, 'b')", "translate('abcdef', 'x', 'y')",
		"concat(array(1,2,3), array(4,5,6))",
	} {
		t.Run(expr, func(t *testing.T) {
			if _, err := s.Query(context.Background(), "SELECT "+expr); !IsCode(err, LimitExceeded) {
				t.Fatalf("got %v", err)
			}
		})
	}
	for _, expr := range []string{
		"concat(cast('ab' as binary), cast('cd' as binary))",
		"typeof(1.25)", "round(1.25, 1 + 0)", "floor(2.1F, 1)",
		"date_part('second', timestamp_ntz'2024-01-01 01:02:03.123456')",
	} {
		if _, err := NewSession().Query(context.Background(), "SELECT "+expr); err != nil {
			t.Errorf("%s: %v", expr, err)
		}
	}
}

func TestNumericScalarErrors(t *testing.T) {
	for _, tc := range []struct {
		name   string
		values []any
		typ    Type
	}{
		{"ABS", []any{"bad"}, Type{Kind: LongKind}},
		{"SIGN", []any{"bad"}, Type{Kind: LongKind}},
		{"ROUND", []any{int64(1), "bad"}, Type{Kind: LongKind}},
		{"ROUND", []any{"bad"}, Type{Kind: LongKind}},
		{"SQRT", []any{"bad"}, Type{Kind: DoubleKind}},
		{"POWER", []any{int64(1), "bad"}, Type{Kind: DoubleKind}},
		{"unknown", []any{int64(1)}, Type{Kind: DoubleKind}},
	} {
		if _, err := numericScalar(tc.name, tc.values, tc.typ); err == nil {
			t.Errorf("%s %v: expected error", tc.name, tc.values)
		}
	}
}
