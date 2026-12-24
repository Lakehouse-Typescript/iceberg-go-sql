package icebergsql

import (
	"context"
	"encoding/json"
	"math"
	"reflect"
	"strings"
	"testing"
)

func TestJSONPaths(t *testing.T) {
	doc, err := decodeJSON("{\"items\":[{\"x\":1},{\"x\":2}],\"a.b\":\"quoted\",\"null\":null}")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		path     string
		wildcard bool
		want     string
		found    bool
	}{
		{"$", false, "{\"items\":[{\"x\":1},{\"x\":2}],\"a.b\":\"quoted\",\"null\":null}", true},
		{"$.items[1].x", false, "2", true},
		{"$.items[*].x", true, "[1,2]", true},
		{"$['a.b']", false, "\"quoted\"", true},
		{"$[\"a\\u002eb\"]", false, "\"quoted\"", true},
		{"$.null", false, "null", true},
		{"$.missing", false, "null", false},
		{"$.items[4]", false, "null", false},
		{"$.items[*].missing", true, "null", false},
	} {
		t.Run(tc.path, func(t *testing.T) {
			path, err := parseJSONPath(tc.path, tc.wildcard)
			if err != nil {
				t.Fatal(err)
			}
			v, found := jsonObjectAtPath(doc, path)
			if found != tc.found || documentJSON(v) != tc.want {
				t.Fatalf("got %s, %v; want %s, %v", documentJSON(v), found, tc.want, tc.found)
			}
		})
	}
	for _, path := range []string{"", "a", "$.", "$.*", "$[", "$[-1]", "$[x]", "$[999999999999999999999999]", "$['open]", "$['\\uZZZZ']", "$[*]x", "$[*]", "$." + strings.Repeat("x", 1) + "[]", "$" + strings.Repeat(".x", maxJSONDepth+1)} {
		if _, err := parseJSONPath(path, false); !IsCode(err, InvalidArgument) {
			t.Errorf("%q: %v", path, err)
		}
	}
	escaped, err := parseJSONPath("$['a\\n\\t\\r\\b\\f\\'']", false)
	if err != nil || len(escaped) != 1 || escaped[0].field != "a\n\t\r\b\f'" {
		t.Fatalf("escaped: %#v %v", escaped, err)
	}
	for _, input := range []string{"", "{", "[1,", "{\"a\":}", "1 2", strings.Repeat("[", maxJSONDepth+2) + strings.Repeat("]", maxJSONDepth+2)} {
		if _, err := decodeJSON(input); err == nil {
			t.Errorf("accepted invalid JSON %q", input)
		}
	}
	dup, err := decodeJSON("{\"x\":1,\"x\":2}")
	if err != nil || documentJSON(dup) != "{\"x\":2}" {
		t.Fatalf("duplicate field: %s %v", documentJSON(dup), err)
	}
}

func TestJSONValueConversions(t *testing.T) {
	integer, text := Type{Kind: IntKind}, Type{Kind: StringKind}
	arrayType := Type{Kind: ArrayKind, Element: &integer}
	mapType := Type{Kind: MapKind, Key: &text, Value: &integer}
	recordType := Type{Kind: StructKind, Fields: []Column{{Name: "x", Type: integer}, {Name: "s", Type: text}}}
	for _, tc := range []struct {
		input string
		typ   Type
		want  any
		json  string
	}{
		{"42", integer, int64(42), "42"},
		{"[1,null,3]", arrayType, []any{int64(1), nil, int64(3)}, "[1,null,3]"},
		{"{\"a\":1,\"b\":null}", mapType, MapValue{{"a", int64(1)}, {"b", nil}}, "{\"a\":1,\"b\":null}"},
		{"{\"x\":2,\"s\":\"hello\"}", recordType, StructValue{int64(2), "hello"}, "{\"x\":2,\"s\":\"hello\"}"},
		{"{\"x\":2}", recordType, StructValue{int64(2), nil}, "{\"x\":2}"},
		{"\"aGVsbG8=\"", Type{Kind: BinaryKind}, []byte("hello"), "\"aGVsbG8=\""},
		{"1.25", Type{Kind: DecimalKind, Precision: 4, Scale: 2}, mustDecimal(t, "1.25"), "1.25"},
	} {
		t.Run(tc.input, func(t *testing.T) {
			doc, err := decodeJSON(tc.input)
			if err != nil {
				t.Fatal(err)
			}
			v, err := jsonToSQL(doc, tc.typ)
			if err != nil || !reflect.DeepEqual(v, tc.want) {
				t.Fatalf("got %#v, %v; want %#v", v, err, tc.want)
			}
			encoded, err := sqlJSON(v, tc.typ)
			if err != nil || encoded != tc.json {
				t.Fatalf("encoded %q, %v; want %q", encoded, err, tc.json)
			}
		})
	}
	for _, tc := range []struct {
		value any
		typ   Type
	}{
		{json.Number("bad"), integer},
		{"not an object", recordType},
		{"not an array", arrayType},
		{"not a map", mapType},
		{"not base64!", Type{Kind: BinaryKind}},
	} {
		if _, err := jsonToSQL(tc.value, tc.typ); !IsCode(err, InvalidCast) {
			t.Errorf("%#v as %s: %v", tc.value, tc.typ, err)
		}
	}
	if _, err := sqlJSON(math.NaN(), Type{Kind: DoubleKind}); err == nil {
		t.Fatal("serialized NaN")
	}
	if _, err := sqlJSON([]any{1}, Type{Kind: ArrayKind}); !IsCode(err, InvalidArgument) {
		t.Fatalf("missing element type: %v", err)
	}
}

func TestJSONFunctionValidation(t *testing.T) {
	s := NewSession()
	for _, tc := range []struct {
		sql  string
		code ErrorCode
	}{
		{"SELECT parse_json(1)", InvalidArgument},
		{"SELECT get_json_object('{}', 1)", InvalidArgument},
		{"SELECT from_json('{}', 1)", InvalidArgument},
		{"SELECT variant_get(1, '$')", InvalidArgument},
		{"SELECT variant_get(parse_json('{}'), 1)", InvalidArgument},
		{"SELECT variant_get(parse_json('{}'), 'bad')", InvalidArgument},
		{"SELECT to_json(1)", InvalidArgument},
		{"SELECT parse_json()", InvalidArgument},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			if _, err := s.Query(context.Background(), tc.sql); !IsCode(err, tc.code) {
				t.Fatalf("got %v, want %s", err, tc.code)
			}
		})
	}
	checkQueryRows(t, "SELECT get_json_object('bad', '$.x'), get_json_object('{}','bad'), get_json_object('{\"a\":null}','$.a'), from_json('[]','x INT'), try_variant_get(parse_json('\"x\"'),'$','int')", []Row{{nil, nil, nil, nil, nil}})
}
