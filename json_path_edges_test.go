package icebergsql

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestJSONPathEscapesAndLimits(t *testing.T) {
	for _, path := range []string{
		"", "a", "$.", "$.*", "$[", "$[x]", "$[999999999999999999999999]",
		"$['abc\\", "$['\\u1", "$['\\uZZZZ']", "$['unterminated", "$..a",
		"$" + strings.Repeat(".x", maxJSONDepth+1),
	} {
		if _, err := parseJSONPath(path, false); !IsCode(err, InvalidArgument) {
			t.Errorf("%q: %v", path, err)
		}
	}
	steps, err := parseJSONPath("$['\\b\\f\\n\\r\\t\\u0041\\\\']", false)
	if err != nil || len(steps) != 1 || steps[0].field != "\b\f\n\r\tA\\" {
		t.Fatalf("escaped field: %#v, %v", steps, err)
	}
	if _, err := parseJSONPath("$[*]", false); err == nil {
		t.Fatal("wildcard accepted")
	}
	if _, err := parseJSONPath("$[*]", true); err != nil {
		t.Fatal(err)
	}
	if got := documentJSON(true); got != "true" {
		t.Fatal(got)
	}
	if got := documentJSON(struct{}{}); got != "null" {
		t.Fatal(got)
	}
	if _, err := decodeJSON(strings.Repeat("[", maxJSONDepth+2) + strings.Repeat("]", maxJSONDepth+2)); err == nil {
		t.Fatal("accepted excessive nesting")
	}
	for _, input := range []string{"{", "[1", "{\"x\":", "null true", "]"} {
		if _, err := decodeJSON(input); err == nil {
			t.Errorf("accepted %q", input)
		}
	}
}

func TestJSONConversionEdges(t *testing.T) {
	for _, tc := range []struct {
		v   any
		typ Type
	}{
		{"wrong", Type{Kind: StructKind}},
		{"wrong", Type{Kind: ArrayKind}},
		{"wrong", Type{Kind: MapKind}},
		{"not base64!", Type{Kind: BinaryKind}},
		{json.Number("1e9999"), Type{Kind: DoubleKind}},
	} {
		if _, err := jsonToSQL(tc.v, tc.typ); err == nil {
			t.Errorf("accepted %#v as %s", tc.v, tc.typ)
		}
	}
	if _, err := jsonToSQL(jsonObject{{name: "a", value: json.Number("1")}}, Type{Kind: VariantKind}); err != nil {
		t.Fatal(err)
	}
	if _, err := jsonToSQL(json.Number("1e2"), Type{Kind: DoubleKind}); err != nil {
		t.Fatal(err)
	}
	if _, err := sqlJSON(TimestampNS(0), Type{Kind: TimestampNSKind}); err != nil {
		t.Fatal(err)
	}
}
