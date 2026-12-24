package icebergsql

import (
	"context"
	"reflect"
	"testing"

	"github.com/apache/iceberg-go/catalog/hadoop"
)

func TestScanPreservesCoercedComparisons(t *testing.T) {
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
		"CREATE TABLE events (id BIGINT, code STRING) USING ICEBERG",
		"INSERT INTO events VALUES (9007199254740992, '01')",
		"INSERT INTO events VALUES (9007199254740993, '1')",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	want := []Row{{int64(9007199254740992)}, {int64(9007199254740993)}}
	for _, sql := range []string{
		"SELECT id FROM events WHERE code = 1 ORDER BY id",
		"SELECT id FROM events WHERE id = 9007199254740992.0D ORDER BY id",
	} {
		r, err := s.Query(ctx, sql)
		if err != nil || !reflect.DeepEqual(r.Rows, want) {
			t.Fatalf("%s: %#v, %v", sql, r, err)
		}
	}
	r, err := s.Exec(ctx, "UPDATE events SET code = 'updated' WHERE code = 1")
	if err != nil || r.RowsAffected != 2 {
		t.Fatalf("coerced update: %#v, %v", r, err)
	}
}
