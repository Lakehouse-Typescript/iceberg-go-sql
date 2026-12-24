package icebergsql

import (
	"context"
	"reflect"
	"testing"
)

func TestInsertDefaultValues(t *testing.T) {
	ctx := context.Background()
	cols := []Column{
		{Name: "id", Type: Type{Kind: IntKind}, HasDefault: true, Default: int64(7)},
		{Name: "label", Type: Type{Kind: StringKind}, Nullable: true, HasDefault: true, Default: "default"},
	}
	table, err := NewMemoryTable(cols, nil)
	if err != nil {
		t.Fatal(err)
	}
	s := NewSession()
	if err := s.Register("items", table); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"INSERT INTO items DEFAULT VALUES",
		"INSERT INTO items (id) DEFAULT VALUES",
		"INSERT INTO items VALUES (DEFAULT, DEFAULT)",
		"INSERT INTO items (id, label) SELECT 8, 'eight'",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	got, err := s.Query(ctx, "SELECT id, label FROM items ORDER BY id")
	if err != nil || !reflect.DeepEqual(got.Rows, []Row{{int64(7), "default"}, {int64(7), "default"}, {int64(7), "default"}, {int64(8), "eight"}}) {
		t.Fatalf("defaults: %#v, %v", got, err)
	}
	for _, sql := range []string{
		"INSERT INTO items (missing) DEFAULT VALUES",
		"INSERT INTO items VALUES (DEFAULT), (DEFAULT, DEFAULT)",
		"INSERT INTO items (id, label) SELECT 1",
		"INSERT INTO items SELECT missing",
	} {
		if _, err := s.Exec(ctx, sql); err == nil {
			t.Errorf("accepted %s", sql)
		}
	}
}

func TestConstantDefaultBoundaries(t *testing.T) {
	p, e, err := NewSession().newPlanner(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, x := range []*expression{
		nil,
		{kind: "column", path: []string{"x"}},
		{kind: "binary", name: "+", args: []*expression{{kind: "literal", value: int64(1), typ: Type{Kind: IntKind}}, {kind: "column", path: []string{"x"}}}},
	} {
		if _, err := p.constantDefault(x, e); !IsCode(err, InvalidArgument) {
			t.Errorf("%#v: %v", x, err)
		}
	}
}
