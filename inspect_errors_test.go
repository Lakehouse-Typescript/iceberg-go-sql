package icebergsql

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

type listingTestCatalog struct {
	fail string
	err  error
}

func (c *listingTestCatalog) Load(context.Context, []string) (Table, error) { return nil, c.err }
func (c *listingTestCatalog) ListNamespaces(context.Context, []string) ([][]string, error) {
	if c.fail == "namespaces" {
		return nil, c.err
	}
	return [][]string{{"z"}, {}, {"db"}}, nil
}
func (c *listingTestCatalog) ListTables(context.Context, []string) ([][]string, error) {
	if c.fail == "tables" {
		return nil, c.err
	}
	return [][]string{{"db", "z"}, {}, {"db", "a"}}, nil
}
func (c *listingTestCatalog) ListViews(context.Context, []string) ([][]string, error) {
	if c.fail == "views" {
		return nil, c.err
	}
	return [][]string{{"db", "v"}, {"db", "a"}, {}}, nil
}

func TestInspectListingsAndFailures(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("listing failed")
	c := &listingTestCatalog{err: boom}
	s := NewSession()
	if err := s.AttachCatalog("local", c, "db"); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		sql  string
		rows []Row
	}{
		{"SHOW NAMESPACES IN local", []Row{{"db"}, {"z"}}},
		{"SHOW TABLES", []Row{{"db", "a", false}, {"db", "v", false}, {"db", "z", false}}},
		{"SHOW VIEWS LIKE 'v*'", []Row{{"db", "v", false}}},
		{"SHOW TABLES LIKE 'a*'", []Row{{"db", "a", false}}},
	} {
		r, err := s.Query(ctx, tc.sql)
		if err != nil || !reflect.DeepEqual(r.Rows, tc.rows) {
			t.Errorf("%s: %#v, %v", tc.sql, r, err)
		}
	}
	for _, tc := range []struct{ fail, sql string }{
		{"namespaces", "SHOW NAMESPACES"}, {"tables", "SHOW TABLES"}, {"views", "SHOW VIEWS"},
	} {
		c.fail = tc.fail
		if _, err := s.Query(ctx, tc.sql); !errors.Is(err, boom) {
			t.Errorf("%s: %v", tc.sql, err)
		}
	}
	if _, err := s.Query(ctx, "SHOW TABLES LIKE '['"); !IsCode(err, InvalidArgument) {
		t.Fatalf("invalid pattern: %v", err)
	}
	table, err := NewMemoryTable([]Column{{Name: "x", Type: Type{Kind: IntKind}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Register("memory", table); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Query(ctx, "SHOW TBLPROPERTIES memory"); !IsCode(err, Unsupported) {
		t.Fatalf("memory properties: %v", err)
	}
}

func TestInspectUnsupportedCatalogs(t *testing.T) {
	ctx := context.Background()
	s := NewSession()
	if err := s.AttachCatalog("local", &ddlTestCatalog{}, "db"); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{"SHOW NAMESPACES", "SHOW TABLES"} {
		if _, err := s.Query(ctx, sql); !IsCode(err, Unsupported) {
			t.Errorf("%s: %v", sql, err)
		}
	}
}
