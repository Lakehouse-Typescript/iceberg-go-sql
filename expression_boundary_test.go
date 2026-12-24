package icebergsql

import (
	"context"
	"errors"
	"testing"
)

func TestBoundExpressionErrors(t *testing.T) {
	e := &execution{ctx: context.Background()}
	boom := errors.New("expression failed")
	failed := failingBound(boom)
	integer := Type{Kind: LongKind}
	boolean := Type{Kind: BooleanKind}
	text := Type{Kind: StringKind}
	one := constantBound(int64(1), integer)
	truth := constantBound(true, boolean)
	badText := constantBound("bad", text)
	for _, tc := range []struct {
		name string
		args []boundExpr
	}{
		{"AND", []boundExpr{one, truth}},
		{"OR", []boundExpr{truth, one}},
		{"=", []boundExpr{one, constantBound(true, boolean)}},
		{"LIKE", []boundExpr{one, badText}},
	} {
		if _, err := bindBinary(tc.name, tc.args); err == nil {
			t.Errorf("%s accepted incompatible types", tc.name)
		}
	}
	for _, tc := range []struct {
		name string
		args []boundExpr
	}{
		{"AND", []boundExpr{boundExpr{typ: boolean, eval: failed.eval}, truth}},
		{"OR", []boundExpr{constantBound(false, boolean), boundExpr{typ: boolean, eval: failed.eval}}},
		{"=", []boundExpr{boundExpr{typ: integer, eval: failed.eval}, one}},
		{"=", []boundExpr{one, boundExpr{typ: integer, eval: failed.eval}}},
		{"||", []boundExpr{boundExpr{typ: text, eval: failed.eval}, badText}},
	} {
		b, err := bindBinary(tc.name, tc.args)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := b.eval(e, nil); !errors.Is(err, boom) {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
	for _, tc := range []struct {
		name string
		args []boundExpr
	}{
		{"searched", []boundExpr{one, one, one}},
		{"searched", []boundExpr{truth, one, truth}},
		{"simple", []boundExpr{one, constantBound(true, boolean), one, one}},
	} {
		b, err := bindCase(&expression{name: tc.name}, tc.args)
		if err == nil {
			_, err = b.eval(e, nil)
		}
		if err == nil {
			t.Errorf("%s accepted incompatible types", tc.name)
		}
	}
	for _, args := range [][]boundExpr{
		{boundExpr{typ: boolean, eval: failed.eval}, one, one},
		{truth, boundExpr{typ: integer, eval: failed.eval}, one},
		{constantBound(false, boolean), one, boundExpr{typ: integer, eval: failed.eval}},
	} {
		b, err := bindCase(&expression{name: "searched"}, args)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := b.eval(e, nil); !errors.Is(err, boom) {
			t.Errorf("case: %v", err)
		}
	}
}

func TestGroupingKeyLimits(t *testing.T) {
	ctx := context.Background()
	keys := make([]*expression, 64)
	for i := range keys {
		keys[i] = &expression{kind: "literal", value: int64(i), typ: Type{Kind: IntKind}}
	}
	p, _, err := NewSession().newPlanner(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := p.groupPlan(constantPlan(nil, nil), keys, nil, nil, bindContext{scope: &scope{}}); !IsCode(err, InvalidArgument) {
		t.Fatalf("grouping key limit: %v", err)
	}
}
