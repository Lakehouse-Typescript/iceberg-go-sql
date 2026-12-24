package icebergsql

import (
	"reflect"
	"testing"
)

func TestStoragePredicatePushdown(t *testing.T) {
	fields := fieldsOf([]Column{
		{Name: "id", Type: Type{Kind: IntKind}},
		{Name: "name", Type: Type{Kind: StringKind}},
		{Name: "items", Type: Type{Kind: ArrayKind, Element: &Type{Kind: IntKind}}},
		{Name: "bytes", Type: Type{Kind: BinaryKind}},
	}, []string{"t"})
	for _, tc := range []struct {
		where  string
		params []any
		want   *Predicate
	}{
		{"1 <= id", nil, &Predicate{Op: ">=", Column: 0, Value: int64(1)}},
		{"1 > id", nil, &Predicate{Op: "<", Column: 0, Value: int64(1)}},
		{"1 >= id", nil, &Predicate{Op: "<=", Column: 0, Value: int64(1)}},
		{"id != $1", []any{int64(2)}, &Predicate{Op: "<>", Column: 0, Value: int64(2)}},
		{"id = 1 AND length(name) > 0", nil, &Predicate{Op: "=", Column: 0, Value: int64(1)}},
		{"length(name) > 0 AND id = 1", nil, &Predicate{Op: "=", Column: 0, Value: int64(1)}},
		{"id = 1 OR length(name) > 0", nil, nil},
		{"id = 'bad'", nil, nil}, {"id = NULL", nil, nil},
		{"id = $1", nil, nil}, {"items = array(1)", nil, nil},
		{"bytes = 'a'", nil, nil}, {"id + 1 = 2", nil, nil},
		{"id = name", nil, nil}, {"missing = 1", nil, nil},
	} {
		t.Run(tc.where, func(t *testing.T) {
			stmt, err := parse("SELECT 1 WHERE " + tc.where)
			if err != nil {
				t.Fatal(err)
			}
			where := testType[*selectCore](t, testType[*query](t, stmt).body).where
			if got := scanPredicate(where, fields, tc.params); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %#v, want %#v", got, tc.want)
			}
		})
	}
	if _, ok := localColumn(fields, nil); ok {
		t.Fatal("empty column matched")
	}
	if _, ok := localColumn(append(fields, fields[0]), []string{"id"}); ok {
		t.Fatal("ambiguous column matched")
	}
	if _, ok := scanConstant(nil, nil); ok {
		t.Fatal("missing constant matched")
	}
}

func TestStoragePredicatePreservesColumnCoercion(t *testing.T) {
	fields := fieldsOf([]Column{
		{Name: "code", Type: Type{Kind: StringKind}},
		{Name: "id", Type: Type{Kind: LongKind}},
		{Name: "amount", Type: Type{Kind: DecimalKind, Precision: 10, Scale: 2}},
	}, nil)
	for _, where := range []string{"code = 1", "id = 9007199254740992.0D", "amount = 1"} {
		stmt, err := parse("SELECT 1 WHERE " + where)
		if err != nil {
			t.Fatal(err)
		}
		p := scanPredicate(testType[*selectCore](t, testType[*query](t, stmt).body).where, fields, nil)
		if p != nil {
			t.Errorf("%s: unexpected storage predicate %#v", where, p)
		}
	}
}
