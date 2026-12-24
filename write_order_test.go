package icebergsql

import (
	"context"
	"testing"

	"github.com/apache/iceberg-go/catalog/hadoop"
	icebergtable "github.com/apache/iceberg-go/table"
)

func TestIcebergWriteOrder(t *testing.T) {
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
	load := func() *icebergtable.Table {
		t.Helper()
		table, err := cat.LoadTable(ctx, []string{"db", "events"})
		if err != nil {
			t.Fatal(err)
		}
		return table
	}
	exec("CREATE NAMESPACE db")
	exec("CREATE TABLE events (id INT, category STRING)")
	exec("ALTER TABLE events WRITE ORDERED BY category ASC NULLS LAST, bucket(16, id) DESC")
	table := load()
	if got := table.Properties()["write.distribution-mode"]; got != "range" {
		t.Fatalf("distribution: %s", got)
	}
	var fields []icebergtable.SortField
	for _, field := range table.SortOrder().Fields() {
		fields = append(fields, field)
	}
	if len(fields) != 2 || fields[0].Direction != icebergtable.SortASC || fields[0].NullOrder != icebergtable.NullsLast ||
		fields[1].Direction != icebergtable.SortDESC || fields[1].NullOrder != icebergtable.NullsLast ||
		fields[1].Transform.String() != "bucket[16]" {
		t.Fatalf("sort fields: %#v", fields)
	}
	exec("ALTER TABLE events WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY id DESC NULLS FIRST")
	table = load()
	if table.Properties()["write.distribution-mode"] != "hash" {
		t.Fatal("expected hash distribution")
	}
	exec("ALTER TABLE events WRITE LOCALLY ORDERED BY category")
	if load().Properties()["write.distribution-mode"] != "hash" {
		t.Fatal("local ordering changed distribution")
	}
	exec("ALTER TABLE events WRITE UNORDERED DISTRIBUTED BY PARTITION")
	table = load()
	if table.SortOrder().OrderID() != 0 || table.Properties()["write.distribution-mode"] != "hash" {
		t.Fatal("expected unsorted hash distribution")
	}
	exec("ALTER TABLE events WRITE UNORDERED")
	table = load()
	if table.SortOrder().OrderID() != 0 || table.Properties()["write.distribution-mode"] != "none" {
		t.Fatal("expected unsorted distribution")
	}
	exec("INSERT INTO events VALUES (1, 'a')")
	if _, err := s.Exec(ctx, "ALTER TABLE events SET LOCATION ''"); err == nil {
		t.Fatal("expected an invalid location")
	}
}
