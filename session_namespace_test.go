package icebergsql

import (
	"context"
	"reflect"
	"testing"

	"github.com/apache/iceberg-go/catalog/hadoop"
)

func TestUseCatalogAndNamespace(t *testing.T) {
	ctx := context.Background()
	cat, err := hadoop.NewCatalog(ctx, "local", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestResource(t, cat)
	s := NewSession()
	if err := s.AttachCatalog("local", NewIcebergCatalog(cat), "first"); err != nil {
		t.Fatal(err)
	}
	if err := s.AttachCatalog("second", NewIcebergCatalog(cat), "second"); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"CREATE NAMESPACE first", "CREATE NAMESPACE second",
		"CREATE TABLE first.events (id INT)", "CREATE TABLE second.events (id INT)",
		"INSERT INTO first.events VALUES (1)", "INSERT INTO second.events VALUES (2)",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	check := func(sql string, want Row) {
		t.Helper()
		r, err := s.Query(ctx, sql)
		if err != nil || !reflect.DeepEqual(r.Rows, []Row{want}) {
			t.Fatalf("%s: %#v, %v", sql, r, err)
		}
	}
	check("SELECT current_catalog, current_database(), current_schema, id FROM events", Row{"local", "first", "first", int64(1)})
	// A statement retains its original name resolution when the session changes.
	p, e, err := s.newPlanner(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(ctx, "USE NAMESPACE second"); err != nil {
		t.Fatal(err)
	}
	stmt, err := parse("SELECT id FROM events")
	if err != nil {
		t.Fatal(err)
	}
	plan, err := p.planQuery(testType[*query](t, stmt), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	iter, err := plan.run(e)
	if err != nil {
		t.Fatal(err)
	}
	row, err := iter.Next()
	closeTestResource(t, iter)
	if err != nil || !reflect.DeepEqual(row, Row{int64(1)}) {
		t.Fatalf("original namespace: %#v, %v", row, err)
	}
	check("SELECT current_catalog(), current_database, id FROM events", Row{"local", "second", int64(2)})
	if _, err := s.Exec(ctx, "USE CATALOG second"); err != nil {
		t.Fatal(err)
	}
	check("SELECT current_catalog(), current_database(), id FROM events", Row{"second", "second", int64(2)})
	if _, err := s.Exec(ctx, "USE SCHEMA local.first"); err != nil {
		t.Fatal(err)
	}
	check("SELECT current_catalog(), current_database(), id FROM events", Row{"local", "first", int64(1)})
	for _, sql := range []string{"USE missing", "USE CATALOG missing"} {
		if _, err := s.Exec(ctx, sql); !IsCode(err, NotFound) {
			t.Errorf("%s: %v", sql, err)
		}
	}
}
