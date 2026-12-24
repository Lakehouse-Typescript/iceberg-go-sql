package icebergsql

import (
	"context"
	"reflect"
	"testing"
)

func TestScalarFunctionResults(t *testing.T) {
	s := NewSession()
	for _, tc := range []struct {
		name string
		expr string
		want any
	}{
		{"coalesce", "coalesce(NULL, 2, 3)", int64(2)},
		{"if true", "if(TRUE, 1, 2)", int64(1)},
		{"if null", "if(NULL, 1, 2)", int64(2)},
		{"nvl2 present", "nvl2(1, 'yes', 'no')", "yes"},
		{"nvl2 absent", "nvl2(NULL, 'yes', 'no')", "no"},
		{"nanvl", "nanvl(cast('NaN' as double), 3D)", float64(3)},
		{"nanvl finite", "nanvl(2D, 3D)", float64(2)},
		{"nullifzero", "nullifzero(0)", nil},
		{"nullifzero nonzero", "nullifzero(2)", int64(2)},
		{"zeroifnull", "zeroifnull(NULL)", int64(0)},
		{"zeroifnull present", "zeroifnull(5)", int64(5)},
		{"nullif equal", "nullif(3, 3)", nil},
		{"nullif null right", "nullif(3, NULL)", int64(3)},
		{"nullif different", "nullif(3, 4)", int64(3)},
		{"greatest", "greatest(NULL, 2, 1, 4, 3)", int64(4)},
		{"least", "least(NULL, 2, 1, 4, 3)", int64(1)},
		{"all null", "greatest(NULL, NULL)", nil},
		{"type", "typeof(1)", "int"},
		{"array", "array(1, NULL, 3)", []any{int64(1), nil, int64(3)}},
		{"struct", "struct(1, 'a')", StructValue{int64(1), "a"}},
		{"named struct", "named_struct('x', 1, 'y', 'a')", StructValue{int64(1), "a"}},
		{"map", "map('a', 1, 'b', 2)", MapValue{{"a", int64(1)}, {"b", int64(2)}}},
		{"array length", "array_length(array(1, 2), 1)", int64(2)},
		{"other dimension", "array_length(array(1), 2)", nil},
		{"empty dimension", "array_length(array(), 1)", nil},
		{"map size", "size(map('a', 1))", int64(1)},
		{"array size", "cardinality(array(1, 2))", int64(2)},
		{"array last", "element_at(array(1, 2, 3), -1)", int64(3)},
		{"array first", "element_at(array(1, 2), 1)", int64(1)},
		{"array out of range", "try_element_at(array(1), 2)", nil},
		{"map lookup", "element_at(map('a', 1, 'b', 2), 'b')", int64(2)},
		{"map missing", "element_at(map('a', 1), 'z')", nil},
		{"contains found", "array_contains(array(1, NULL, 2), 2)", true},
		{"contains unknown", "array_contains(array(1, NULL), 2)", nil},
		{"contains absent", "array_contains(array(1, 2), 3)", false},
		{"lower", "lower('ÉCOLE')", "école"},
		{"upper", "upper('école')", "ÉCOLE"},
		{"trim", "trim('  a  ')", "a"},
		{"ltrim", "ltrim('  a  ')", "a  "},
		{"rtrim", "rtrim('  a  ')", "  a"},
		{"reverse text", "reverse('aé')", "éa"},
		{"reverse array", "reverse(array(1, 2))", []any{int64(2), int64(1)}},
		{"length", "length('aé')", int64(2)},
		{"octets", "octet_length('aé')", int64(3)},
		{"binary length", "length(cast('abc' as binary))", int64(3)},
		{"concat", "concat('a', 'b')", "ab"},
		{"concat null", "concat('a', NULL)", nil},
		{"concat separator", "concat_ws('-', 'a', array('b', NULL, 'c'), NULL)", "a-b-c"},
		{"concat arrays", "concat(array(1), array(2, 3))", []any{int64(1), int64(2), int64(3)}},
		{"concat bytes", "concat(cast('a' as binary), cast('b' as binary))", []byte("ab")},
		{"substring", "substring('aébc', 2, 2)", "éb"},
		{"substring negative", "substring('abcd', -2)", "cd"},
		{"substring empty", "substring('abcd', 2, 0)", ""},
		{"prefix", "startswith('abc', 'a')", true},
		{"suffix", "endswith('abc', 'c')", true},
		{"contains text", "contains('abc', 'z')", false},
		{"instr", "instr('aébc', 'b')", int64(3)},
		{"instr absent", "instr('abc', 'z')", int64(0)},
		{"replace", "replace('aba', 'a', 'xx')", "xxbxx"},
		{"replace delete", "replace('aba', 'a')", "b"},
		{"split", "split('a,b,c', ',', 2)", []any{"a", "b,c"}},
		{"regex replace", "regexp_replace('a1b2', '([0-9])', '[$1]')", "a[1]b[2]"},
		{"regex position", "regexp_replace('a1b2', '[0-9]', 'X', 3)", "a1bX"},
		{"regex count", "regexp_count('a1b2', '[0-9]')", int64(2)},
		{"regex index", "regexp_instr('aé1', '[0-9]')", int64(3)},
		{"regex substring", "regexp_substr('a12b', '[0-9]+')", "12"},
		{"regex missing", "regexp_substr('abc', '[0-9]+')", nil},
		{"regex extract", "regexp_extract('a12b', '([0-9]+)', 1)", "12"},
		{"regex all", "regexp_extract_all('a1b2', '([0-9])', 1)", []any{"1", "2"}},
		{"regex match", "regexp_like('abc', '^a')", true},
		{"repeat", "repeat('ab', 3)", "ababab"},
		{"left", "left('aébc', 2)", "aé"},
		{"right", "right('aébc', 2)", "bc"},
		{"lpad", "lpad('a', 4, 'xy')", "xyxa"},
		{"rpad", "rpad('a', 4, 'xy')", "axyx"},
		{"split part", "split_part('a:b:c', ':', -1)", "c"},
		{"substring index", "substring_index('a:b:c', ':', -2)", "b:c"},
		{"translate", "translate('abcba', 'ab', 'X')", "XcX"},
		{"initcap", "initcap('hELLO wORLD')", "Hello World"},
		{"abs", "abs(-3)", int64(3)},
		{"sign", "sign(-2)", int64(-1)},
		{"sqrt", "sqrt(9)", float64(3)},
		{"power", "power(2, 3)", float64(8)},
		{"round", "round(2.5D)", float64(3)},
		{"banker rounding", "bround(2.5D)", float64(2)},
		{"floor", "floor(-2.5D)", int64(-3)},
		{"ceil", "ceil(-2.5D)", int64(-2)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := s.Query(context.Background(), "SELECT "+tc.expr)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(r.Rows, []Row{{tc.want}}) {
				t.Fatalf("%s got %#v, want %#v", tc.expr, r.Rows, tc.want)
			}
		})
	}
}

func TestScalarFunctionErrors(t *testing.T) {
	s := NewSession()
	for _, tc := range []struct {
		expr string
		code ErrorCode
	}{
		{"typeof()", InvalidArgument},
		{"if(TRUE, 1)", InvalidArgument},
		{"if(1, 2, 3)", InvalidArgument},
		{"nanvl(1, 2)", InvalidArgument},
		{"nullifzero('a')", InvalidArgument},
		{"greatest(1)", InvalidArgument},
		{"named_struct('x', 1, 'y')", InvalidArgument},
		{"named_struct(1, 2)", InvalidArgument},
		{"map('x')", InvalidArgument},
		{"map(NULL, 1)", InvalidArgument},
		{"map('a', 1, 'a', 2)", InvalidArgument},
		{"array_length(1, 1)", InvalidArgument},
		{"size(1)", InvalidArgument},
		{"element_at(array(1), 0)", InvalidArgument},
		{"element_at(array(1), 3)", InvalidArgument},
		{"array_contains(1, 2)", InvalidArgument},
		{"regexp_like('a', '[')", InvalidArgument},
		{"regexp_replace('a', 'a', 'b', 0)", InvalidArgument},
		{"split_part('a', ':', 0)", InvalidArgument},
		{"round(1, id)", UnknownColumn},
		{"abs('x')", InvalidArgument},
		{"unknown_function(1)", Unsupported},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			_, err := s.Query(context.Background(), "SELECT "+tc.expr)
			if !IsCode(err, tc.code) {
				t.Fatalf("got %v, want %s", err, tc.code)
			}
		})
	}
}
