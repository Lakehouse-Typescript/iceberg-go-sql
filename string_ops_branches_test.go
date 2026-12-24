package icebergsql

import (
	"context"
	"reflect"
	"regexp"
	"testing"
)

func TestCheckedRegexReplacement(t *testing.T) {
	re := regexp.MustCompile("(?P<word>[a-z]+)([0-9]+)?")
	for _, replacement := range []string{"$0", "$1-$2", "${word}:$2", "$$/$word", "$", "${", "${word", "$!", "$missing", "x${1}y"} {
		t.Run(replacement, func(t *testing.T) {
			source := "abc12 def"
			got, err := checkedRegexReplace(&execution{}, re, source, replacement)
			want := re.ReplaceAllString(source, replacement)
			if err != nil || got != want {
				t.Fatalf("got %q, %v, want %q", got, err, want)
			}
		})
	}
	e := &execution{budget: &queryBudget{limits: Limits{MaxStringBytes: 3}}}
	for _, tc := range []struct{ source, replacement string }{{"1234a", "x"}, {"a", "long"}, {"a", "$0$0$0$0"}} {
		if _, err := checkedRegexReplace(e, re, tc.source, tc.replacement); !IsCode(err, LimitExceeded) {
			t.Errorf("%q %q: %v", tc.source, tc.replacement, err)
		}
	}
	if _, err := checkedJoin(e, []string{"a", "b"}, "--"); !IsCode(err, LimitExceeded) {
		t.Fatalf("join limit: %v", err)
	}
}

func TestExtraStringOperations(t *testing.T) {
	e := &execution{ctx: context.Background()}
	for _, tc := range []struct {
		name string
		args []any
		want any
	}{
		{"REPEAT", []any{"x", int64(-1)}, ""},
		{"LEFT", []any{"éabc", int64(2)}, "éa"},
		{"RIGHT", []any{"éabc", int64(2)}, "bc"},
		{"LEFT", []any{"abc", int64(8)}, "abc"},
		{"LPAD", []any{"abc", int64(6), ""}, "abc"},
		{"RPAD", []any{"é", int64(4), "xy"}, "éxyx"},
		{"SPLIT_PART", []any{"a,b,c", ",", int64(-2)}, "b"},
		{"SPLIT_PART", []any{"abc", "", int64(2)}, ""},
		{"SPLIT_PART", []any{"abc", "", int64(-1)}, "abc"},
		{"SPLIT_PART", []any{"a,b", ",", int64(9)}, ""},
		{"SUBSTRING_INDEX", []any{"a,b,c", ",", int64(2)}, "a,b"},
		{"SUBSTRING_INDEX", []any{"a,b,c", ",", int64(-2)}, "b,c"},
		{"SUBSTRING_INDEX", []any{"a,b", ",", int64(3)}, "a,b"},
		{"SUBSTRING_INDEX", []any{"a,b", ",", int64(0)}, ""},
		{"TRANSLATE", []any{"abcaba", "aab", "XY"}, "XcXX"},
		{"INITCAP", []any{"hELLO  wORLD"}, "Hello  World"},
		{"REGEXP_SUBSTR", []any{"abc", "[0-9]+"}, nil},
		{"REGEXP_INSTR", []any{"é12", "[0-9]+"}, int64(2)},
		{"REGEXP_INSTR", []any{"abc", "[0-9]+"}, int64(0)},
		{"REGEXP_EXTRACT", []any{"abc", "(a)(z)?", int64(2)}, ""},
		{"REGEXP_EXTRACT", []any{"abc", "([0-9]+)", int64(1)}, ""},
		{"REGEXP_EXTRACT_ALL", []any{"ab ac", "a(.)", int64(1)}, []any{"b", "c"}},
		{"REGEXP_EXTRACT_ALL", []any{"a ab", "a(b)?", int64(1)}, []any{"", "b"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := extraStringScalar(e, tc.name, tc.args)
			if err != nil || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %#v, %v, want %#v", got, err, tc.want)
			}
		})
	}
	for _, tc := range []struct {
		name string
		args []any
	}{
		{"REPEAT", []any{"abc", "bad"}},
		{"LPAD", []any{"a", "bad"}},
		{"SPLIT_PART", []any{"a,b", ",", int64(0)}},
		{"REGEXP", []any{"abc", "["}},
		{"REGEXP_EXTRACT", []any{"abc", "(a)", int64(2)}},
		{"REGEXP_EXTRACT_ALL", []any{"abc", "(a)", int64(2)}},
		{"UNKNOWN", []any{"abc"}},
	} {
		if _, err := extraStringScalar(e, tc.name, tc.args); err == nil {
			t.Errorf("%s %v: expected error", tc.name, tc.args)
		}
	}
	limited := &execution{budget: &queryBudget{limits: Limits{MaxStringBytes: 3, MaxWorkingMemoryBytes: 10}}}
	for _, tc := range []struct {
		name string
		args []any
	}{
		{"REPEAT", []any{"ab", int64(3)}}, {"LPAD", []any{"a", int64(5), "xy"}},
		{"TRANSLATE", []any{"abcd", "a", "b"}},
		{"REGEXP_EXTRACT_ALL", []any{"abcd", ".", int64(0)}},
	} {
		if _, err := extraStringScalar(limited, tc.name, tc.args); !IsCode(err, LimitExceeded) {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
}
