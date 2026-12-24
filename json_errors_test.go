package icebergsql

import (
	"context"
	"encoding/json"
	"math"
	"strings"
	"testing"
)

func TestJSONSchemaParsingErrors(t *testing.T) {
	for _, input := range []string{
		strings.Repeat("x", (1<<16)+1), "'unterminated", "int trailing", "array<", "decimal(0,0)",
	} {
		if _, err := parseSQLType(input); err == nil {
			t.Errorf("accepted type %q", input[:min(len(input), 40)])
		}
	}
	for _, input := range []string{
		strings.Repeat("x", (1<<16)+1), "", "x INT, x STRING", "x NOT", "STRUCT<",
	} {
		if _, err := parseJSONSchema(input); err == nil {
			t.Errorf("accepted schema %q", input[:min(len(input), 40)])
		}
	}
	for _, input := range []string{"array<int>", "map<string,int>", "struct<x:int>"} {
		if _, err := parseJSONSchema(input); err != nil {
			t.Errorf("%s: %v", input, err)
		}
	}
}

func TestJSONNestedErrorsAndLimits(t *testing.T) {
	integer := Type{Kind: IntKind}
	text := Type{Kind: StringKind}
	arrayType := Type{Kind: ArrayKind, Element: &integer}
	mapType := Type{Kind: MapKind, Key: &integer, Value: &integer}
	recordType := Type{Kind: StructKind, Fields: []Column{{Name: "x", Type: integer}}}
	for _, tc := range []struct {
		value any
		typ   Type
	}{
		{json.Number("1e9999"), integer},
		{[]any{"bad"}, arrayType},
		{jsonObject{{name: "bad", value: json.Number("1")}}, mapType},
		{jsonObject{{name: "1", value: "bad"}}, mapType},
		{jsonObject{{name: "x", value: "bad"}}, recordType},
	} {
		if _, err := jsonToSQL(tc.value, tc.typ); err == nil {
			t.Errorf("accepted %#v as %s", tc.value, tc.typ)
		}
	}
	for _, tc := range []struct {
		value any
		typ   Type
	}{
		{StructValue{int64(1), int64(2)}, recordType},
		{MapValue{{"a", int64(1)}}, Type{Kind: MapKind, Key: &text}},
		{[]any{math.NaN()}, Type{Kind: ArrayKind, Element: &Type{Kind: DoubleKind}}},
		{StructValue{math.NaN()}, Type{Kind: StructKind, Fields: []Column{{Name: "x", Type: Type{Kind: DoubleKind}}}}},
		{MapValue{{"a", math.NaN()}}, Type{Kind: MapKind, Key: &text, Value: &Type{Kind: DoubleKind}}},
	} {
		if _, err := sqlJSON(tc.value, tc.typ); err == nil {
			t.Errorf("serialized invalid %#v as %s", tc.value, tc.typ)
		}
	}
	s, err := NewSessionWithLimits(Limits{MaxStringBytes: 4})
	if err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"SELECT parse_json('[1,2,3]')",
		"SELECT get_json_object('{\"x\":\"large\"}', '$.x')",
		"SELECT to_json(array('long', 'value'))",
	} {
		if _, err := s.Query(context.Background(), sql); !IsCode(err, LimitExceeded) {
			t.Errorf("%s: %v", sql, err)
		}
	}
}

func TestJSONTypeLiteralValidation(t *testing.T) {
	s := NewSession()
	for _, sql := range []string{
		"SELECT from_json('{}', concat('x', ' INT'))",
		"SELECT variant_get(parse_json('{}'), '$', concat('in', 't'))",
		"SELECT from_json('{}', 'x INT, x INT')",
		"SELECT variant_get(parse_json('{}'), '$', 'not_a_type')",
	} {
		if _, err := s.Query(context.Background(), sql); err == nil {
			t.Errorf("accepted %s", sql)
		}
	}
}
