package icebergsql

import (
	"context"
	"testing"
)

func TestScalarImplicitCasts(t *testing.T) {
	s := NewSession()
	for _, expr := range []string{
		"coalesce(NULL, 'bad', 1)", "if(TRUE, 'bad', 1)",
		"nvl2(1, 'bad', 2)", "nanvl('bad', 1D)", "nullif(1, 'bad')",
		"greatest('bad', 1)", "least(1, 'bad')", "array('bad', 1)",
		"map('bad', 1, 1, 2)", "map(1, 'bad', 2, 1)",
		"array_contains(array(1), 'bad')", "element_at(map(1, 'a'), 'bad')",
		"concat(array('bad'), array(1))", "pmod('bad', 1)",
		"sequence('bad', 1)", "array_remove(array(1), 'bad')",
		"chr('bad')", "locate('a', 'abc', 'bad')",
		"substring('abc', 'bad')", "substring('abc', 1, 'bad')",
		"split('a,b', ',', 'bad')", "regexp_replace('abc', 'a', 'b', 'bad')",
	} {
		t.Run(expr, func(t *testing.T) {
			if _, err := s.Query(context.Background(), "SELECT "+expr); !IsCode(err, InvalidCast) {
				t.Fatalf("got %v", err)
			}
		})
	}
}

func TestScalarTypeAndArgumentErrors(t *testing.T) {
	s := NewSession()
	for _, expr := range []string{
		"coalesce(TRUE, array(1))", "if(1, 2, 3)", "if(TRUE, TRUE, array(1))",
		"nvl2(1, TRUE, array(1))", "nanvl(TRUE, FALSE)",
		"nullif(TRUE, array(1))", "greatest(TRUE, array(1))",
		"array(TRUE, array(1))", "map(TRUE, 1, array(1), 2)",
		"map(1, TRUE, 2, array(1))", "array_length(1, 1)",
		"element_at(1, 1)", "array_contains(array(TRUE), array(1))",
		"lower(1)", "concat(array(1), array(TRUE))", "concat(array(1), 'x')",
		"substring(1, 1)", "replace('abc', 'a', 1)",
		"regexp_replace('abc', 'a', 1)", "regexp_replace('abc', '[', 'x')",
		"regexp_replace('abc', 'a', 'x', 0)", "split('abc', '[')",
		"date_format('bad', 'yyyy')", "ascii(array(1))",
		"locate(array(1), 'abc')", "locate('a', array(1))",
	} {
		t.Run(expr, func(t *testing.T) {
			if _, err := s.Query(context.Background(), "SELECT "+expr); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
}

func TestScalarBindingRequiresContext(t *testing.T) {
	p := &planner{ctx: context.Background()}
	for _, x := range []*expression{
		{kind: "call", name: "CURRENT_CATALOG"},
		{kind: "call", name: "SUM"},
		{kind: "call", name: "ABS", window: &windowSpec{}},
	} {
		if _, err := p.bindScalar(x, bindContext{}); !IsCode(err, InvalidOperation) {
			t.Errorf("%s: %v", x.name, err)
		}
	}
}
