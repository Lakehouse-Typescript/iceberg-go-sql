package icebergsql

import (
	"context"
	"reflect"
	"testing"

	"github.com/apache/iceberg-go/catalog/hadoop"
)

func TestIcebergPartitionOverwriteModes(t *testing.T) {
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
	rows := func() []Row {
		t.Helper()
		r, err := s.Query(ctx, "SELECT id, region FROM events ORDER BY id")
		if err != nil {
			t.Fatal(err)
		}
		return r.Rows
	}
	exec("CREATE NAMESPACE db")
	exec("CREATE TABLE events (id INT, region STRING) USING ICEBERG PARTITIONED BY (region)")
	exec("INSERT INTO events VALUES (1, 'a'), (2, 'b'), (3, 'a')")
	if err := s.SetPartitionOverwriteMode(DynamicPartitionOverwrite); err != nil {
		t.Fatal(err)
	}
	if err := s.SetPartitionOverwriteMode("unknown"); !IsCode(err, InvalidArgument) {
		t.Fatalf("invalid mode: %v", err)
	}
	exec("INSERT OVERWRITE events SELECT 4, 'a' WHERE FALSE")
	exec("INSERT OVERWRITE events VALUES (4, 'a')")
	if got, want := rows(), []Row{{int64(2), "b"}, {int64(4), "a"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("dynamic overwrite: got %#v, want %#v", got, want)
	}
	if err := s.SetPartitionOverwriteMode(StaticPartitionOverwrite); err != nil {
		t.Fatal(err)
	}
	exec("INSERT OVERWRITE events VALUES (5, 'c')")
	if got, want := rows(), []Row{{int64(5), "c"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("static overwrite: got %#v, want %#v", got, want)
	}
}

func TestMemoryDynamicOverwrite(t *testing.T) {
	s, _ := testSession(t)
	if err := s.SetPartitionOverwriteMode(DynamicPartitionOverwrite); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := s.Exec(ctx, "INSERT OVERWRITE sales SELECT 6, 'D', 1 WHERE FALSE"); err != nil {
		t.Fatal(err)
	}
	r, err := s.Query(ctx, "SELECT COUNT(*) FROM sales")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{int64(5)}}) {
		t.Fatalf("empty overwrite: %#v, %v", r, err)
	}
	if _, err := s.Exec(ctx, "INSERT OVERWRITE sales VALUES (6, 'D', 1)"); err != nil {
		t.Fatal(err)
	}
	r, err = s.Query(ctx, "SELECT id FROM sales")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{int64(6)}}) {
		t.Fatalf("unpartitioned overwrite: %#v, %v", r, err)
	}
}
