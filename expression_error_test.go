package icebergsql

import (
	"context"
	"errors"
	"math"
	"reflect"
	"testing"
)

func TestBoundExpressionFailures(t *testing.T) {
	e := &execution{ctx: context.Background()}
	boom := errors.New("expression failed")
	fail := failingBound(boom)
	fail.typ = Type{Kind: BooleanKind}
	num := constantBound(int64(1), Type{Kind: LongKind})
	str := constantBound("x", Type{Kind: StringKind})
	truth := constantBound(true, Type{Kind: BooleanKind})
	failNum := failingBound(boom)
	failNum.typ = num.typ
	failStr := failingBound(boom)
	failStr.typ = str.typ
	for _, tc := range []struct {
		op   string
		args []boundExpr
	}{
		{"AND", []boundExpr{fail, truth}}, {"OR", []boundExpr{truth, fail}},
		{"AND", []boundExpr{truth, fail}}, {"=", []boundExpr{failNum, num}},
		{"=", []boundExpr{num, failNum}}, {"||", []boundExpr{str, failStr}},
		{"+", []boundExpr{num, failNum}},
	} {
		if tc.op == "OR" {
			tc.args[0] = constantBound(false, Type{Kind: BooleanKind})
		}
		x, err := bindBinary(tc.op, tc.args)
		if err == nil {
			_, err = x.eval(e, nil)
		}
		if !errors.Is(err, boom) {
			t.Errorf("%s: %v", tc.op, err)
		}
	}
	for _, args := range [][]boundExpr{
		{fail, num, num},
		{truth, failNum, num},
		{constantBound(false, Type{Kind: BooleanKind}), num, failNum},
	} {
		x, err := bindCase(&expression{name: "searched"}, args)
		if err == nil {
			_, err = x.eval(e, nil)
		}
		if !errors.Is(err, boom) {
			t.Errorf("case: %v", err)
		}
	}
	x, err := bindCase(&expression{name: "simple"}, []boundExpr{fail, num, num, num})
	if err == nil {
		_, err = x.eval(e, nil)
	}
	if !errors.Is(err, boom) {
		t.Errorf("simple case: %v", err)
	}
}

func TestNumericBinaryBoundaries(t *testing.T) {
	decimal := Type{Kind: DecimalKind, Precision: 3, Scale: 1}
	for _, tc := range []struct {
		op   string
		a, b any
		typ  Type
		code ErrorCode
	}{
		{"+", "bad", int64(1), decimal, InvalidCast},
		{"+", int64(1), "bad", decimal, InvalidCast},
		{"/", int64(1), int64(0), decimal, DivisionByZero},
		{"%", int64(1), int64(0), decimal, DivisionByZero},
		{"+", int64(99), int64(1), decimal, Overflow},
		{"+", "bad", int64(1), Type{Kind: LongKind}, InvalidCast},
		{"+", int64(1), "bad", Type{Kind: LongKind}, InvalidCast},
		{"+", int64(math.MaxInt64), int64(1), Type{Kind: LongKind}, Overflow},
		{"/", "bad", float64(1), Type{Kind: DoubleKind}, InvalidCast},
		{"/", float64(1), "bad", Type{Kind: DoubleKind}, InvalidCast},
	} {
		if _, err := numericBinary(tc.op, tc.a, tc.b, tc.typ); !IsCode(err, tc.code) {
			t.Errorf("%v %s %v as %s: %v", tc.a, tc.op, tc.b, tc.typ, err)
		}
	}
	if v, err := numericBinary("+", nil, nil, Type{Kind: NullKind}); v != nil || err != nil {
		t.Fatalf("null arithmetic: %v %v", v, err)
	}
	for _, op := range []string{"+", "-", "*", "/", "%"} {
		got, err := numericBinary(op, mustDecimal(t, "2.5"), mustDecimal(t, "1.5"), Type{Kind: DecimalKind, Precision: 10, Scale: 3})
		if err != nil || got == nil {
			t.Errorf("%s: %v %v", op, got, err)
		}
	}
}

func TestExpressionKeysAndNestedTypes(t *testing.T) {
	a := &expression{kind: "cast", typ: Type{Kind: IntKind}, distinct: true,
		args:   []*expression{{kind: "column", path: []string{"T", "X"}}},
		filter: &expression{kind: "literal", typ: Type{Kind: BooleanKind}, value: true}}
	b := &expression{kind: "cast", typ: Type{Kind: IntKind}, distinct: true,
		args:   []*expression{{kind: "column", path: []string{"t", "x"}}},
		filter: &expression{kind: "literal", typ: Type{Kind: BooleanKind}, value: true}}
	if expressionKey(a) != expressionKey(b) || expressionKey(nil) != "" {
		t.Fatal("equivalent expressions have different keys")
	}
	i := Type{Kind: IntKind}
	arr := Type{Kind: ArrayKind, Element: &i}
	record := Type{Kind: StructKind, Fields: []Column{{Name: "x", Type: i}}}
	m := Type{Kind: MapKind, Key: &i, Value: &i}
	for _, tc := range []struct {
		value any
		typ   Type
	}{
		{[]any{"bad"}, arr}, {StructValue{"bad"}, record},
		{MapValue{{"bad", int64(1)}}, m}, {MapValue{{int64(1), "bad"}}, m},
		{MapValue{{nil, int64(1)}}, m},
	} {
		if _, err := castValue(tc.value, tc.typ); err == nil {
			t.Errorf("accepted %#v as %s", tc.value, tc.typ)
		}
	}
	for _, pair := range [][2]any{{[]any{nil, int64(1)}, []any{nil, int64(2)}}, {[]any{nil}, []any{int64(1)}}, {[]any{int64(1)}, []any{nil}}} {
		c, err := compareValues(pair[0], pair[1], arr)
		if err != nil || c >= 0 && reflect.DeepEqual(pair[0], []any{nil, int64(1)}) {
			t.Errorf("compare %v: %d %v", pair, c, err)
		}
	}
}
