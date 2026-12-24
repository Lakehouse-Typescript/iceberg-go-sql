package icebergsql

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/apache/iceberg-go/catalog/hadoop"
)

func BenchmarkQuery(b *testing.B) {
	ctx := context.Background()
	columns := []Column{{Name: "id", Type: Type{Kind: LongKind}}, {Name: "group_id", Type: Type{Kind: LongKind}}}
	rows := make([]Row, 1000)
	for i := range rows {
		rows[i] = Row{int64(i), int64(i % 32)}
	}
	table, err := NewMemoryTable(columns, rows)
	if err != nil {
		b.Fatal(err)
	}
	small, err := NewMemoryTable(columns, rows[:256])
	if err != nil {
		b.Fatal(err)
	}
	s := NewSession()
	for name, table := range map[string]Table{"events": table, "small": small} {
		if err := s.Register(name, table); err != nil {
			b.Fatal(err)
		}
	}
	for _, tc := range []struct{ name, sql string }{
		{"filter", "SELECT id FROM events WHERE group_id = 7"},
		{"aggregate", "SELECT group_id, SUM(id) FROM events GROUP BY group_id"},
		{"sort", "SELECT id FROM events ORDER BY group_id, id DESC"},
		{"hash_join", "SELECT COUNT(*) FROM events a JOIN events b ON a.id = b.id"},
		{"nested_loop", "SELECT COUNT(*) FROM small a JOIN small b ON a.id < b.id"},
		{"window", "SELECT id, ROW_NUMBER() OVER (PARTITION BY group_id ORDER BY id) FROM events"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := s.Query(ctx, tc.sql); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkIcebergQuery(b *testing.B) {
	ctx := context.Background()
	cat, err := hadoop.NewCatalog(ctx, "local", b.TempDir(), nil)
	if err != nil {
		b.Fatal(err)
	}
	defer closeTestResource(b, cat)
	s := NewSession()
	if err := s.AttachCatalog("local", NewIcebergCatalog(cat)); err != nil {
		b.Fatal(err)
	}
	var insert strings.Builder
	insert.WriteString("INSERT INTO db.events VALUES ")
	for i := 0; i < 1000; i++ {
		if i > 0 {
			insert.WriteByte(',')
		}
		fmt.Fprintf(&insert, "(%d, %d)", i, i%32)
	}
	for _, sql := range []string{
		"CREATE NAMESPACE db",
		"CREATE TABLE db.events (id BIGINT, group_id BIGINT) USING ICEBERG",
		insert.String(),
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := s.Query(ctx, "SELECT id FROM db.events WHERE group_id = 7"); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkIcebergMutation(b *testing.B) {
	for _, tc := range []struct{ name, predicate string }{
		{"filtered", "id = 0"},
		{"table_rewrite", "id = 0 AND length(label) > 0"},
		{"string_filtered", "label = 'event-0'"},
		{"string_table_rewrite", "label = 'event-0' AND length(label) > 0"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			ctx := context.Background()
			b.ReportAllocs()
			for b.Loop() {
				// Start each operation with the same file layout.
				b.StopTimer()
				cat, err := hadoop.NewCatalog(ctx, "local", b.TempDir(), nil)
				if err != nil {
					b.Fatal(err)
				}
				s := NewSession()
				if err := s.AttachCatalog("local", NewIcebergCatalog(cat)); err != nil {
					b.Fatal(err)
				}
				for _, sql := range []string{"CREATE NAMESPACE db", "CREATE TABLE db.events (id BIGINT, label STRING) USING ICEBERG"} {
					if _, err := s.Exec(ctx, sql); err != nil {
						b.Fatal(err)
					}
				}
				for batch := 0; batch < 8; batch++ {
					var sql strings.Builder
					sql.WriteString("INSERT INTO db.events VALUES ")
					for i := 0; i < 512; i++ {
						if i > 0 {
							sql.WriteByte(',')
						}
						id := batch*512 + i
						fmt.Fprintf(&sql, "(%d, 'event-%d')", id, id)
					}
					if _, err := s.Exec(ctx, sql.String()); err != nil {
						b.Fatal(err)
					}
				}
				b.StartTimer()
				result, err := s.Exec(ctx, "UPDATE db.events SET label = 'changed' WHERE "+tc.predicate)
				b.StopTimer()
				if err != nil || result.RowsAffected != 1 {
					b.Fatalf("update: %#v, %v", result, err)
				}
				if err := cat.Close(); err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
			}
		})
	}
}
