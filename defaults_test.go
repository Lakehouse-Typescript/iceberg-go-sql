package icebergsql

import (
	"context"
	"reflect"
	"testing"

	"github.com/apache/iceberg-go/catalog/hadoop"
)

func TestIcebergColumnDefaults(t *testing.T) {
	ctx := context.Background()
	cat, err := hadoop.NewCatalog(ctx, "local", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestResource(t, cat)
	s := NewSession()
	if err := s.AttachCatalog("local", NewIcebergCatalog(cat), "db"); err != nil {
		t.Fatal(err)
	}
	exec := func(sql string) {
		t.Helper()
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	exec("CREATE NAMESPACE db")
	exec("CREATE TABLE defaults (id INT NOT NULL, name STRING DEFAULT 'first', score DECIMAL(12,2) DEFAULT 1.25) USING ICEBERG TBLPROPERTIES ('format-version'='3')")
	exec("INSERT INTO defaults (id) VALUES (1)")
	exec("ALTER TABLE defaults ADD COLUMN count BIGINT DEFAULT (2 + 3)")
	exec("INSERT INTO defaults (id) VALUES (2)")
	exec("ALTER TABLE defaults ALTER COLUMN name SET DEFAULT 'second'")
	exec("INSERT INTO defaults (id) VALUES (3)")
	exec("ALTER TABLE defaults ALTER COLUMN name DROP DEFAULT")
	exec("INSERT INTO defaults (id) VALUES (4)")
	r, err := s.Query(ctx, "SELECT id, name, cast(score as string), count FROM defaults ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	want := []Row{
		{int64(1), "first", "1.25", int64(5)},
		{int64(2), "first", "1.25", int64(5)},
		{int64(3), "second", "1.25", int64(5)},
		{int64(4), nil, "1.25", int64(5)},
	}
	if !reflect.DeepEqual(r.Rows, want) {
		t.Fatalf("got %#v, want %#v", r.Rows, want)
	}
	for _, sql := range []string{
		"CREATE TABLE invalid (id INT NOT NULL DEFAULT NULL) TBLPROPERTIES ('format-version'='3')",
		"ALTER TABLE defaults ALTER COLUMN name SET DEFAULT id",
	} {
		if _, err := s.Exec(ctx, sql); err == nil {
			t.Errorf("%s: expected error", sql)
		}
	}
}

func TestIcebergTemporalColumnDefaults(t *testing.T) {
	ctx := context.Background()
	cat, err := hadoop.NewCatalog(ctx, "local", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestResource(t, cat)
	s := NewSession()
	if err := s.AttachCatalog("local", NewIcebergCatalog(cat), "db"); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"CREATE NAMESPACE db",
		"CREATE TABLE temporal (id INT, d DATE DEFAULT DATE '2024-02-29', ts TIMESTAMP DEFAULT TIMESTAMP '2024-02-29 12:34:56.123456', b BINARY DEFAULT CAST('abc' AS BINARY)) TBLPROPERTIES ('format-version'='3')",
		"INSERT INTO temporal (id) VALUES (1)",
		"ALTER TABLE temporal ADD COLUMN later DATE DEFAULT DATE '2025-01-02'",
		"ALTER TABLE temporal ALTER COLUMN d SET DEFAULT DATE '2025-02-03'",
		"INSERT INTO temporal (id, d) VALUES (2, DEFAULT)",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	r, err := s.Query(ctx, "SELECT cast(d as string), cast(ts as string), b, cast(later as string) FROM temporal ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Rows) != 2 || r.Rows[0][0] != "2024-02-29" || r.Rows[1][0] != "2025-02-03" ||
		r.Rows[0][3] != "2025-01-02" || !reflect.DeepEqual(r.Rows[0][2], []byte("abc")) {
		t.Fatalf("unexpected defaults: %#v", r.Rows)
	}
}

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
