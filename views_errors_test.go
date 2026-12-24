package icebergsql

import (
	"context"
	"testing"
)

func TestTemporaryViewDDLFailures(t *testing.T) {
	ctx := context.Background()
	s, _ := testSession(t)
	if _, err := s.Exec(ctx, "CREATE TEMP VIEW v AS SELECT 1 AS x"); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		sql  string
		code ErrorCode
	}{
		{"CREATE TEMP VIEW sales AS SELECT 1 AS x", AlreadyExists},
		{"CREATE TEMP VIEW v AS SELECT 1 AS x", AlreadyExists},
		{"CREATE TEMP VIEW wrong (x, y) AS SELECT 1", InvalidArgument},
		{"CREATE TEMP VIEW duplicate AS SELECT 1 AS x, 2 AS x", InvalidArgument},
		{"DROP VIEW session.missing", NotFound},
		{"ALTER VIEW v SET TBLPROPERTIES ('owner' = 'me')", Unsupported},
	} {
		if _, err := s.Exec(ctx, tc.sql); !IsCode(err, tc.code) {
			t.Errorf("%s: %v, want %s", tc.sql, err, tc.code)
		}
	}
	if _, err := s.Exec(ctx, "DROP VIEW IF EXISTS session.missing"); err != nil {
		t.Fatal(err)
	}
	v, err := NewView(ViewDefinition{SQL: "SELECT 'bad'", Columns: []Column{{Name: "x", Type: Type{Kind: IntKind}}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Register("typed", v); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Query(ctx, "SELECT x FROM typed"); !IsCode(err, InvalidCast) {
		t.Fatalf("view cast: %v", err)
	}
}

func TestViewRelationResolution(t *testing.T) {
	c, _ := newLocalCatalogTable(t)
	s := NewSession()
	if err := s.AttachCatalog("local", c, "db"); err != nil {
		t.Fatal(err)
	}
	p := &planner{names: s, viewCatalog: "local", viewNamespace: []string{"db"}}
	for _, tc := range []struct {
		name []string
		want int
	}{
		{[]string{"events"}, 3},
		{[]string{"db", "events"}, 3},
		{[]string{"local", "db", "events"}, 3},
	} {
		got, err := p.viewRelationName(tc.name)
		if err != nil || len(got) != tc.want {
			t.Errorf("%v: %v, %v", tc.name, got, err)
		}
	}
	p.viewCatalog = "missing"
	if _, err := p.viewRelationName([]string{"events"}); !IsCode(err, InvalidOperation) {
		t.Fatalf("missing catalog: %v", err)
	}
}
