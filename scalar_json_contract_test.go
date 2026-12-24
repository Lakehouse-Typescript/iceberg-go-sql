package icebergsql

import (
	"context"
	"math"
	"reflect"
	"testing"
)

func TestJSONFunctionArgumentContracts(t *testing.T) {
	s := NewSession()
	for _, expr := range []string{
		"get_json_object()", "get_json_object('{}')", "get_json_object(1, '$')",
		"from_json('{}')", "from_json('{}', NULL)", "from_json('{}', 1)",
		"variant_get()", "variant_get(1, '$')",
		"variant_get(parse_json('{}'), 1)", "variant_get(parse_json('{}'), '$', NULL)",
		"variant_get(parse_json('{}'), '$', 1)", "try_variant_get(parse_json('{}'))",
		"to_json()", "to_json(1)", "parse_json()", "parse_json(1)",
	} {
		t.Run(expr, func(t *testing.T) {
			if _, err := s.Query(context.Background(), "SELECT "+expr); !IsCode(err, InvalidArgument) {
				t.Fatalf("expected invalid argument, got %v", err)
			}
		})
	}
	r, err := s.Query(context.Background(), "SELECT get_json_object('{\"a\":[1,2]}', '$.a'), from_json('{\"x\":\"bad\"}', 'x INT'), to_json(array(1, 2))")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{"[1,2]", nil, "[1,2]"}}) {
		t.Fatalf("JSON results: %#v, %v", r, err)
	}
}

func TestScalarFunctionBoundaryContracts(t *testing.T) {
	ctx := context.Background()
	s := NewSession()
	for _, expr := range []string{
		"current_catalog(1)", "current_database(1)", "current_schema(1)",
		"nanvl(true, array(1))", "named_struct(1, 'a')", "element_at(1, 1)",
		"array_contains(1, 1)", "round(1.25, 1 + id)",
	} {
		t.Run(expr, func(t *testing.T) {
			if _, err := s.Query(ctx, "SELECT "+expr+" FROM (VALUES (1)) t(id)"); !IsCode(err, InvalidArgument) {
				t.Fatalf("expected invalid argument, got %v", err)
			}
		})
	}
	r, err := s.Query(ctx, "SELECT coalesce(NULL, NULL), struct(id), to_timestamp('2024-01-01 00:00:00'), bround(2.5, 0), bround(-2.5, 0) FROM (VALUES (1)) t(id)")
	if err != nil || len(r.Rows) != 1 || r.Rows[0][0] != nil || !reflect.DeepEqual(r.Rows[0][1], StructValue{int64(1)}) {
		t.Fatalf("scalar results: %#v, %v", r, err)
	}
	limited, err := NewSessionWithLimits(Limits{MaxStringBytes: 5})
	if err != nil {
		t.Fatal(err)
	}
	for _, expr := range []string{
		"concat(cast('abc' as binary), cast('def' as binary))",
		"regexp_replace('aaaa', 'a', 'xx', 2)",
		"to_json(array('ab'))",
	} {
		if _, err := limited.Query(ctx, "SELECT "+expr); !IsCode(err, LimitExceeded) {
			t.Errorf("%s: expected limit, got %v", expr, err)
		}
	}
}

func TestValueNormalizationAndDecimalBoundaries(t *testing.T) {
	for _, tc := range []struct {
		text string
		code ErrorCode
	}{
		{"", InvalidCast}, {".", InvalidCast}, {"1.2.3", InvalidCast},
		{"0." + "123456789012345678901234567890123456789", Overflow},
		{"123456789012345678901234567890123456789", Overflow},
	} {
		if _, err := ParseDecimal(tc.text); !IsCode(err, tc.code) {
			t.Errorf("%q: %v", tc.text, err)
		}
	}
	for _, v := range []any{uint(math.MaxUint64), uint64(math.MaxUint64)} {
		if _, err := normalizeValue(v); !IsCode(err, Overflow) {
			t.Errorf("%T: %v", v, err)
		}
	}
	if _, err := normalizeValue(Variant{}); !IsCode(err, InvalidArgument) {
		t.Errorf("empty variant: %v", err)
	}
	if valueType(Variant{}).Kind != VariantKind || valueString([]byte("abc")) != "abc" {
		t.Fatal("variant or binary type conversion failed")
	}
}
