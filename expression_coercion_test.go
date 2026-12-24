package icebergsql

import (
	"context"
	"testing"
)

func TestImplicitComparisonCastErrors(t *testing.T) {
	s := NewSession()
	for _, expr := range []string{
		"1 = 'bad'", "'bad' = 1",
		"1 BETWEEN 'bad' AND 3", "1 BETWEEN 0 AND 'bad'",
		"1 BETWEEN 'bad' AND NULL", "1 BETWEEN NULL AND 'bad'",
		"1 IN ('bad')", "1 IN (SELECT 'bad')",
		"CASE 1 WHEN 'bad' THEN 2 ELSE 3 END",
		"map(1, 'one')['bad']", "'bad' + 1", "1 + 'bad'",
	} {
		t.Run(expr, func(t *testing.T) {
			if _, err := s.Query(context.Background(), "SELECT "+expr); !IsCode(err, InvalidCast) {
				t.Fatalf("got %v", err)
			}
		})
	}
}

func TestQualifiedColumnResolution(t *testing.T) {
	integer := Type{Kind: IntKind}
	columns := &scope{fields: []field{
		{Column: Column{Name: "id", Type: integer}, qualifier: []string{"db", "first"}, aliases: [][]string{{"a"}}},
		{Column: Column{Name: "id", Type: integer}, qualifier: []string{"db", "second"}, aliases: [][]string{{"b"}}},
	}}
	for _, tc := range []struct {
		path []string
		want int64
	}{
		{[]string{"a", "id"}, 1},
		{[]string{"DB", "second", "id"}, 2},
	} {
		expr, err := resolveColumn(columns, tc.path)
		if err != nil {
			t.Fatal(err)
		}
		got, err := expr.eval(&execution{}, Row{int64(1), int64(2)})
		if err != nil || got != tc.want {
			t.Errorf("%v: %v, %v", tc.path, got, err)
		}
	}
	columns.fields[1].aliases = [][]string{{"a"}}
	if _, err := resolveColumn(columns, []string{"a", "id"}); !IsCode(err, AmbiguousColumn) {
		t.Fatalf("ambiguous alias: %v", err)
	}
	if (field{}).hasQualifier(nil) || samePath([]string{"a"}, []string{"a", "b"}) {
		t.Fatal("matched an empty or unequal qualifier")
	}
}

func TestExpressionBindingFailures(t *testing.T) {
	p := &planner{ctx: context.Background()}
	for _, x := range []*expression{nil, {kind: "unknown"}, {kind: "star"}} {
		if _, err := p.bindExpression(x, bindContext{}); err == nil {
			t.Errorf("bound %#v", x)
		}
	}
	if _, err := bindBinary("UNKNOWN", []boundExpr{
		constantBound(int64(1), Type{Kind: IntKind}),
		constantBound(int64(2), Type{Kind: IntKind}),
	}); !IsCode(err, Unsupported) {
		t.Fatalf("unknown operator: %v", err)
	}
	for _, typ := range []Type{{Kind: ArrayKind}, {Kind: MapKind}, {Kind: IntKind}} {
		_, err := bindIndex([]boundExpr{constantBound(nil, typ), constantBound(int64(0), Type{Kind: IntKind})})
		if err == nil {
			t.Errorf("accepted index on %s", typ)
		}
	}
}
