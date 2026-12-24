package icebergsql

import (
	"context"
	"reflect"
	"testing"

	"github.com/apache/iceberg-go/catalog/hadoop"
)

func TestFilteredIcebergMutationsPreserveOtherFilesAndNulls(t *testing.T) {
	ctx := context.Background()
	cat, err := hadoop.NewCatalog(ctx, "local", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestResource(t, cat)
	s := NewSession()
	if err := s.AttachCatalog("local", NewIcebergCatalog(cat)); err != nil {
		t.Fatal(err)
	}
	exec := func(sql string, count int64) {
		t.Helper()
		r, err := s.Exec(ctx, sql)
		if err != nil || (count >= 0 && r.RowsAffected != count) {
			t.Fatalf("%s: %#v, %v", sql, r, err)
		}
	}
	query := func(sql string) []Row {
		t.Helper()
		r, err := s.Query(ctx, sql)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		return r.Rows
	}
	exec("CREATE NAMESPACE db", -1)
	exec("CREATE TABLE db.events (id BIGINT, label STRING) USING ICEBERG", -1)
	exec("INSERT INTO db.events VALUES (1, 'one'), (2, 'two'), (NULL, 'null')", 3)
	first := query("SELECT file_path FROM db.events.files")
	exec("INSERT INTO db.events VALUES (100, 'hundred'), (101, 'next')", 2)
	second := query("SELECT file_path FROM db.events.files")
	if len(first) != 1 || len(second) != 2 {
		t.Fatalf("expected two data files, got %#v then %#v", first, second)
	}
	var untouched any
	for _, file := range second {
		if file[0] != first[0][0] {
			untouched = file[0]
		}
	}
	if untouched == nil {
		t.Fatal("missing second data file")
	}
	exec("DELETE FROM db.events WHERE id <> 2 AND id < 10", 1)
	exec("UPDATE db.events SET id = id + 1 WHERE id = 2", 1)
	if got := query("SELECT id, label FROM db.events ORDER BY id NULLS FIRST"); !reflect.DeepEqual(got, []Row{{nil, "null"}, {int64(3), "two"}, {int64(100), "hundred"}, {int64(101), "next"}}) {
		t.Fatalf("rows after filtered writes: %#v", got)
	}
	files := query("SELECT file_path FROM db.events.files")
	found := false
	for _, file := range files {
		found = found || file[0] == untouched
	}
	if !found {
		t.Fatalf("unrelated file was rewritten: %#v", files)
	}
	exec("DELETE FROM db.events WHERE id IS NULL", 1)
	exec("UPDATE db.events SET label = 'changed' WHERE id = 100 AND length(label) > 0", 1)
	if got := query("SELECT id, label FROM db.events ORDER BY id"); !reflect.DeepEqual(got, []Row{{int64(3), "two"}, {int64(100), "changed"}, {int64(101), "next"}}) {
		t.Fatalf("rows after fallback: %#v", got)
	}
	if r, err := s.Exec(ctx, "UPDATE db.events SET label = 'parameter' WHERE id >= $1 AND id < $2", int64(100), int64(101)); err != nil || r.RowsAffected != 1 {
		t.Fatalf("parameterized update: %#v, %v", r, err)
	}
	exec("INSERT INTO db.events VALUES (NULL, 'null again')", 1)
	exec("UPDATE db.events SET label = 'either' WHERE id = 3 OR id IS NULL", 2)
	if r, err := s.Exec(ctx, "DELETE FROM db.events WHERE id <=> $1", int64(101)); err != nil || r.RowsAffected != 1 {
		t.Fatalf("null-safe comparison: %#v, %v", r, err)
	}
	if got := query("SELECT id, label FROM db.events ORDER BY id NULLS FIRST"); !reflect.DeepEqual(got, []Row{{nil, "either"}, {int64(3), "either"}, {int64(100), "parameter"}}) {
		t.Fatalf("rows after combined predicates: %#v", got)
	}
	if r, err := s.Exec(ctx, "UPDATE db.events SET label = 'range' WHERE id BETWEEN $1 AND $2", int64(3), int64(100)); err != nil || r.RowsAffected != 2 {
		t.Fatalf("range update: %#v, %v", r, err)
	}
	exec("DELETE FROM db.events WHERE id IN (3, 100, 200)", 2)
	if got := query("SELECT id, label FROM db.events"); !reflect.DeepEqual(got, []Row{{nil, "either"}}) {
		t.Fatalf("rows after range and list predicates: %#v", got)
	}
	exec("INSERT INTO db.events VALUES (5, 'é'), (6, 'O''Brien'), (7, NULL), (8, 'keep')", 4)
	exec("INSERT INTO db.events VALUES (9, 'untouched')", 1)
	exec("UPDATE db.events SET label = 'matched' WHERE label IN ('é', 'O''Brien')", 2)
	exec("DELETE FROM db.events WHERE label <> 'matched' AND id >= 7", 2)
	if got := query("SELECT id, label FROM db.events ORDER BY id NULLS FIRST"); !reflect.DeepEqual(got, []Row{{nil, "either"}, {int64(5), "matched"}, {int64(6), "matched"}, {int64(7), nil}}) {
		t.Fatalf("rows after string predicates: %#v", got)
	}
	exec("DELETE FROM db.events WHERE label IS NULL", 1)
}

func TestFilteredMutationPlansNestedVariants(t *testing.T) {
	stmt, err := parse("SELECT 1 WHERE id = 1")
	if err != nil {
		t.Fatal(err)
	}
	fields := fieldsOf([]Column{
		{Name: "id", Type: Type{Kind: LongKind}},
		{Name: "items", Type: Type{Kind: ArrayKind, Element: &Type{Kind: VariantKind}}},
	}, nil)
	input := &plan{fields: fields, scan: &scanNode{}}
	where := testType[*selectCore](t, testType[*query](t, stmt).body).where
	if got := (&planner{}).filteredMutation(&IcebergTable{}, input, where); got == nil || input.scan.filter != got {
		t.Fatal("nested variants should allow file pruning")
	}
}

func TestExactMutationPredicates(t *testing.T) {
	fields := fieldsOf([]Column{
		{Name: "id", Type: Type{Kind: IntKind}},
		{Name: "label", Type: Type{Kind: StringKind}},
		{Name: "nested.name", Type: Type{Kind: LongKind}},
	}, nil)
	for _, tc := range []struct {
		where string
		args  []any
		exact bool
	}{
		{"id = 1", nil, true}, {"1 < id", nil, true}, {"id <=> $1", []any{int64(2)}, true},
		{"id IS NULL OR id IS NOT NULL", nil, true}, {"id BETWEEN 1 AND 3", nil, true},
		{"id IN (1, 2, 3)", nil, true}, {"id IN (1)", nil, true},
		{"id = 1 AND length(label) > 0", nil, false}, {"id = 1 OR label = 'a'", nil, true},
		{"label = 'é'", nil, true}, {"'a' <> label", nil, true},
		{"label IN ('a', 'é')", nil, true}, {"label IS NULL", nil, true},
		{"label < 'b'", nil, false}, {"label = 1", nil, false}, {"id = '1'", nil, false},
		{"id IN (1, NULL)", nil, false}, {"id NOT IN (1, 2)", nil, false},
		{"id = 2147483648", nil, false}, {"id = '1'", nil, false},
	} {
		t.Run(tc.where, func(t *testing.T) {
			stmt, err := parse("SELECT 1 WHERE " + tc.where)
			if err != nil {
				t.Fatal(err)
			}
			where := testType[*selectCore](t, testType[*query](t, stmt).body).where
			p := exactMutationPredicate(where, fields, tc.args)
			got := icebergMutationFilter(p, columnsOf(fields)) != nil
			if got != tc.exact {
				t.Fatalf("exact filter = %t, want %t", got, tc.exact)
			}
		})
	}
	if icebergMutationFilter(&Predicate{Op: "=", Column: 2, Value: int64(1)}, columnsOf(fields)) != nil {
		t.Fatal("dotted names should use the full rewrite path")
	}
}

func TestMutationFilterRejectsIncompletePredicates(t *testing.T) {
	columns := []Column{{Name: "id", Type: Type{Kind: LongKind}}, {Name: "flag", Type: Type{Kind: BooleanKind}}}
	for _, p := range []*Predicate{
		{Op: "AND", Children: []*Predicate{{Op: "=", Column: 0, Value: int64(1)}}},
		{Op: "OR", Children: []*Predicate{{Op: "=", Column: 0, Value: int64(1)}, nil}},
		{Op: "=", Column: -1, Value: int64(1)},
		{Op: "=", Column: 1, Value: true},
		{Op: "invalid", Column: 0, Value: int64(1)},
	} {
		if got := icebergMutationFilter(p, columns); got != nil {
			t.Errorf("%#v: unexpected filter %v", p, got)
		}
	}
	table, err := NewMemoryTable(columns[:1], nil)
	if err != nil {
		t.Fatal(err)
	}
	err = applyMutation(context.Background(), table, table, &Predicate{Op: "=", Column: 0, Value: int64(1)}, nil)
	if !IsCode(err, InvalidOperation) {
		t.Fatalf("non-Iceberg filtered mutation: %v", err)
	}
}
