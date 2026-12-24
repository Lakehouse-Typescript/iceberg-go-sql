package icebergsql

import (
	"context"
	"reflect"
	"testing"

	"github.com/apache/iceberg-go/catalog/hadoop"
)

func TestIcebergFixedBinary(t *testing.T) {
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
		"CREATE TABLE bytes (id INT, value FIXED(4))",
		"INSERT INTO bytes VALUES (1, 'abcd')",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	r, err := s.Query(ctx, "SELECT value FROM bytes")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{[]byte("abcd")}}) {
		t.Fatalf("fixed value: %#v, %v", r, err)
	}
	r, err = s.Query(ctx, "DESCRIBE TABLE bytes")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{"id", "int", nil}, {"value", "fixed(4)", nil}}) {
		t.Fatalf("fixed schema: %#v, %v", r, err)
	}
	if _, err := s.Exec(ctx, "INSERT INTO bytes VALUES (2, 'abc')"); !IsCode(err, InvalidCast) {
		t.Fatalf("fixed length: %v", err)
	}
	if _, err := s.Exec(ctx, "CREATE TABLE invalid (value FIXED(0))"); err == nil {
		t.Fatal("expected an invalid fixed length")
	}
}
