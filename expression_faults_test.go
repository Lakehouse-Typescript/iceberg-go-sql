package icebergsql

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

func TestNestedColumnValues(t *testing.T) {
	integer := Type{Kind: IntKind}
	record := Type{Kind: StructKind, Fields: []Column{{Name: "id", Type: integer}}}
	s := &scope{fields: []field{{Column: Column{Name: "record", Type: record}}}}
	expr, err := resolveColumn(s, []string{"record", "id"})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		row  Row
		want any
		code ErrorCode
	}{
		{Row{StructValue{int64(3)}}, int64(3), ""},
		{Row{[]any{int64(4)}}, int64(4), ""},
		{Row{nil}, nil, ""},
		{Row{StructValue{}}, nil, InvalidArgument},
		{Row{[]any{}}, nil, InvalidArgument},
		{Row{"bad"}, nil, InvalidArgument},
		{Row{}, nil, InvalidOperation},
	} {
		got, err := expr.eval(&execution{}, tc.row)
		if tc.code != "" {
			if !IsCode(err, tc.code) {
				t.Errorf("%#v: %v", tc.row, err)
			}
		} else if err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%#v: %#v, %v", tc.row, got, err)
		}
	}
	s.fields[0].Type.Fields = append(s.fields[0].Type.Fields, Column{Name: "ID", Type: integer})
	if _, err := resolveColumn(s, []string{"record", "id"}); !IsCode(err, AmbiguousColumn) {
		t.Fatalf("duplicate nested field: %v", err)
	}
}

func TestBoundExpressionFailurePropagation(t *testing.T) {
	boom := errors.New("expression failed")
	boolean, integer, text := Type{Kind: BooleanKind}, Type{Kind: IntKind}, Type{Kind: StringKind}
	fault := func(typ Type) boundExpr {
		return boundExpr{typ: typ, eval: func(*execution, Row) (any, error) { return nil, boom }}
	}
	c := constantBound
	e := &execution{ctx: context.Background()}
	for _, tc := range []struct {
		op   string
		args []boundExpr
	}{
		{"AND", []boundExpr{fault(boolean), c(true, boolean)}},
		{"AND", []boundExpr{c(true, boolean), fault(boolean)}},
		{"OR", []boundExpr{c(false, boolean), fault(boolean)}},
		{"=", []boundExpr{fault(integer), c(int64(1), integer)}},
		{"=", []boundExpr{c(int64(1), integer), fault(integer)}},
		{"||", []boundExpr{c("a", text), fault(text)}},
	} {
		b, err := bindBinary(tc.op, tc.args)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := b.eval(e, nil); !errors.Is(err, boom) {
			t.Errorf("%s: %v", tc.op, err)
		}
	}
	for _, tc := range []struct {
		name string
		args []boundExpr
	}{
		{"searched", []boundExpr{fault(boolean), c(int64(1), integer), c(int64(2), integer)}},
		{"searched", []boundExpr{c(true, boolean), fault(integer), c(int64(2), integer)}},
		{"searched", []boundExpr{c(false, boolean), c(int64(1), integer), fault(integer)}},
		{"simple", []boundExpr{fault(integer), c(int64(1), integer), c(int64(2), integer), c(int64(3), integer)}},
		{"simple", []boundExpr{c(int64(1), integer), fault(integer), c(int64(2), integer), c(int64(3), integer)}},
		{"simple", []boundExpr{c(int64(1), integer), c("bad", text), c(int64(2), integer), c(int64(3), integer)}},
	} {
		b, err := bindCase(&expression{name: tc.name}, tc.args)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := b.eval(e, nil); err == nil {
			t.Errorf("%s: missing error", tc.name)
		}
	}
	arr := Type{Kind: ArrayKind, Element: &integer}
	for _, args := range [][]boundExpr{
		{c([]any{int64(1)}, arr), fault(integer)},
		{c([]any{int64(1)}, arr), c("bad", integer)},
		{c("bad", arr), c(int64(0), integer)},
	} {
		b, err := bindIndex(args)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := b.eval(e, nil); err == nil {
			t.Errorf("index accepted %#v", args)
		}
	}
}

func TestArithmeticAndBooleanBoundaries(t *testing.T) {
	s := NewSession()
	for _, sql := range []string{
		"SELECT NULL + NULL, NULL + 1, 1 + NULL",
		"SELECT 0 BETWEEN 1 AND NULL, 2 BETWEEN NULL AND 1, 2 BETWEEN NULL AND 3",
		"SELECT NOT 'false', 'true' AND 'false', 'false' OR 'true'",
		"SELECT CAST(2 AS FLOAT) + CAST(3 AS FLOAT), CAST(2 AS FLOAT) * CAST(3 AS FLOAT)",
		"SELECT CAST(2 AS DECIMAL(3,1)) + CAST(3 AS BIGINT)",
		"SELECT 1 IS DISTINCT FROM NULL, NULL IS NOT DISTINCT FROM NULL",
	} {
		if _, err := s.Query(context.Background(), sql); err != nil {
			t.Errorf("%s: %v", sql, err)
		}
	}
	for _, sql := range []string{
		"SELECT -'x'", "SELECT NOT 'bad'", "SELECT TRUE + 1",
		"SELECT 1 || 2", "SELECT 'bad' AND TRUE",
	} {
		if _, err := s.Query(context.Background(), sql); err == nil {
			t.Errorf("accepted %s", sql)
		}
	}
}
