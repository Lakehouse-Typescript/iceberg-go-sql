package icebergsql

import (
	"context"
	"regexp"
	"testing"
)

func TestStringGrowthLimits(t *testing.T) {
	e := &execution{ctx: context.Background(), budget: &queryBudget{limits: Limits{MaxStringBytes: 1}}}
	if _, err := checkedJoin(e, []string{"a", ""}, "--"); !IsCode(err, LimitExceeded) {
		t.Fatalf("join separator: %v", err)
	}
	for _, tc := range []struct{ source, replacement string }{
		{"XXa", ""}, {"a", "xx$1"}, {"a", "a$$"}, {"a", "a$!"},
		{"a", "x$1"}, {"aZZ", ""},
	} {
		if _, err := checkedRegexReplace(e, regexp.MustCompile("(a)"), tc.source, tc.replacement); !IsCode(err, LimitExceeded) {
			t.Errorf("%q to %q: %v", tc.source, tc.replacement, err)
		}
	}
}

func TestStringScalarConversionFailures(t *testing.T) {
	e := &execution{ctx: context.Background()}
	for _, tc := range []struct {
		name string
		args []any
	}{
		{"REPEAT", []any{StructValue{}, int64(1)}},
		{"REPEAT", []any{"a", "bad"}},
		{"LPAD", []any{"a", int64(3), StructValue{}}},
		{"SPLIT_PART", []any{"a,b", StructValue{}, int64(1)}},
		{"SUBSTRING_INDEX", []any{"a,b", ",", "bad"}},
		{"TRANSLATE", []any{"abc", StructValue{}, "x"}},
		{"TRANSLATE", []any{"abc", "a", StructValue{}}},
		{"REGEXP_COUNT", []any{"abc", StructValue{}}},
		{"REGEXP_EXTRACT", []any{"abc", "a", "bad"}},
	} {
		if _, err := extraStringScalar(e, tc.name, tc.args); err == nil {
			t.Errorf("%s accepted %#v", tc.name, tc.args)
		}
	}
	for _, tc := range []struct {
		name string
		args []any
		want string
	}{
		{"SPLIT_PART", []any{"abc", "", int64(1)}, "abc"},
		{"SPLIT_PART", []any{"abc", "", int64(2)}, ""},
		{"SUBSTRING_INDEX", []any{"a,b", ",", int64(3)}, "a,b"},
	} {
		got, err := extraStringScalar(e, tc.name, tc.args)
		if err != nil || got != tc.want {
			t.Errorf("%s: %#v, %v", tc.name, got, err)
		}
	}
}
