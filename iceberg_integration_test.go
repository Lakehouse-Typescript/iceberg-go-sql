package icebergsql

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go/catalog/hadoop"
)

func TestIcebergCatalogLifecycle(t *testing.T) {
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
	exec := func(sql string) *ExecResult {
		t.Helper()
		r, err := s.Exec(ctx, sql)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		return r
	}
	query := func(sql string) []Row {
		t.Helper()
		r, err := s.Query(ctx, sql)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		return r.Rows
	}
	exec("CREATE NAMESPACE db")
	exec("CREATE TABLE db.sales (id INT NOT NULL, dept STRING, amount INT) USING ICEBERG")
	exec("CREATE TABLE IF NOT EXISTS db.sales (id INT)")
	exec("INSERT INTO db.sales VALUES (1, 'A', 10), (2, 'B', 20)")
	table, err := cat.LoadTable(ctx, []string{"db", "sales"})
	if err != nil {
		t.Fatal(err)
	}
	snap := table.Metadata().CurrentSnapshot()
	if snap == nil {
		t.Fatal("missing initial snapshot")
	}
	id := snap.SnapshotID
	exec("UPDATE db.sales SET amount = amount + 1 WHERE id = 1")
	exec("DELETE FROM db.sales WHERE id = 2")
	if got := query("SELECT id, dept, amount FROM db.sales ORDER BY id"); !reflect.DeepEqual(got, []Row{{int64(1), "A", int64(11)}}) {
		t.Fatalf("current rows: %#v", got)
	}
	historical := fmt.Sprintf("SELECT id, amount FROM db.sales VERSION AS OF %d ORDER BY id", id)
	if got := query(historical); !reflect.DeepEqual(got, []Row{{int64(1), int64(10)}, {int64(2), int64(20)}}) {
		t.Fatalf("historical rows: %#v", got)
	}
	exec("ALTER TABLE db.sales ADD COLUMN note STRING")
	exec("UPDATE db.sales SET note = 'ok' WHERE id = 1")
	if got := query("SELECT id, note FROM db.sales"); !reflect.DeepEqual(got, []Row{{int64(1), "ok"}}) {
		t.Fatalf("altered rows: %#v", got)
	}
	exec("ALTER TABLE db.sales RENAME COLUMN note TO comment")
	exec("ALTER TABLE db.sales DROP COLUMN comment")
	exec("ALTER TABLE db.sales SET TBLPROPERTIES ('owner' = 'analytics')")
	exec("CREATE TABLE db.copy AS SELECT id, amount FROM db.sales")
	if got := query("SELECT * FROM db.copy"); !reflect.DeepEqual(got, []Row{{int64(1), int64(11)}}) {
		t.Fatalf("CTAS rows: %#v", got)
	}
	exec("DROP TABLE db.copy")
	exec("DROP TABLE IF EXISTS db.copy")
	exec("DROP TABLE db.sales")
	exec("DROP NAMESPACE db")
}

func TestIcebergNestedValues(t *testing.T) {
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
	for _, sql := range []string{
		"CREATE NAMESPACE db",
		"CREATE TABLE db.nested (id INT, price DECIMAL(8,2), tags ARRAY<STRING>, details STRUCT<name:STRING,score:INT>, attrs MAP<STRING,INT>, day DATE, instant TIMESTAMP, raw BINARY) USING ICEBERG",
		"INSERT INTO db.nested VALUES (1, CAST('12.34' AS DECIMAL(8,2)), array('a','b'), named_struct('name','x','score',3), map('k',4), DATE '2024-02-29', TIMESTAMP '2024-02-29 12:30:00', CAST('abc' AS BINARY))",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	r, err := s.Query(ctx, "SELECT id, price, tags, details, attrs, day, instant, raw FROM db.nested")
	if err != nil {
		t.Fatal(err)
	}
	day, _ := ParseDate("2024-02-29")
	ts, _ := ParseTimestamp("2024-02-29 12:30:00", true)
	want := []Row{{int64(1), mustDecimal(t, "12.34"), []any{"a", "b"}, StructValue{"x", int64(3)}, MapValue{{"k", int64(4)}}, day, ts, []byte("abc")}}
	if !reflect.DeepEqual(r.Rows, want) {
		t.Fatalf("got %#v, want %#v", r.Rows, want)
	}
}

func TestIcebergMetadataTables(t *testing.T) {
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
		"CREATE NAMESPACE local.db",
		"CREATE TABLE sales (id INT, name STRING) USING ICEBERG",
		"INSERT INTO sales VALUES (1, 'one'), (2, 'two')",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	for _, name := range []string{"snapshots", "history", "refs", "metadata_log_entries", "files", "data_files", "delete_files", "all_files", "all_data_files", "all_delete_files", "entries", "all_entries", "partitions", "manifests", "all_manifests", "position_deletes"} {
		t.Run(name, func(t *testing.T) {
			r, err := s.Query(ctx, "SELECT COUNT(*) FROM sales."+name)
			if err != nil {
				t.Fatal(err)
			}
			if name == "snapshots" || name == "history" || name == "refs" || name == "data_files" {
				if testType[int64](t, r.Rows[0][0]) < 1 {
					t.Fatalf("expected metadata rows, got %#v", r.Rows)
				}
			}
		})
	}
	r, err := s.Query(ctx, "SELECT operation FROM sales.snapshots")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{"append"}}) {
		t.Fatalf("snapshots: %#v, %v", r, err)
	}
}

func TestIcebergPartitionEvolution(t *testing.T) {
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
	for _, sql := range []string{
		"CREATE NAMESPACE db",
		"CREATE TABLE db.sales (id INT NOT NULL, value STRING) USING ICEBERG",
		"INSERT INTO db.sales VALUES (1, 'one'), (2, 'two')",
		"ALTER TABLE db.sales SET IDENTIFIER FIELDS id",
		"ALTER TABLE db.sales ADD PARTITION FIELD bucket(4, id) AS shard",
		"INSERT INTO db.sales VALUES (3, 'three')",
		"ALTER TABLE db.sales REPLACE PARTITION FIELD shard WITH truncate(10, id) AS by_ten",
		"INSERT INTO db.sales VALUES (4, 'four')",
		"ALTER TABLE db.sales DROP PARTITION FIELD truncate(10, id)",
		"ALTER TABLE db.sales DROP IDENTIFIER FIELDS id",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	r, err := s.Query(ctx, "SELECT id FROM db.sales ORDER BY id")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{int64(1)}, {int64(2)}, {int64(3)}, {int64(4)}}) {
		t.Fatalf("evolved table: %#v, %v", r, err)
	}
}

func TestIcebergReferences(t *testing.T) {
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
	for _, sql := range []string{
		"CREATE NAMESPACE db",
		"CREATE TABLE db.events (id INT) USING ICEBERG",
		"INSERT INTO db.events VALUES (1)",
		"ALTER TABLE db.events CREATE TAG first RETAIN 30 DAYS",
		"ALTER TABLE db.events CREATE BRANCH audit WITH SNAPSHOT RETENTION 3 SNAPSHOTS 7 DAYS",
		"ALTER TABLE db.events CREATE BRANCH IF NOT EXISTS audit",
		"INSERT INTO db.events VALUES (2)",
		"ALTER TABLE db.events CREATE OR REPLACE TAG latest",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	r, err := s.Query(ctx, "SELECT id FROM db.events VERSION AS OF 'first' ORDER BY id")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{int64(1)}}) {
		t.Fatalf("tag: %#v, %v", r, err)
	}
	r, err = s.Query(ctx, "SELECT id FROM db.events VERSION AS OF 'latest' ORDER BY id")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{int64(1)}, {int64(2)}}) {
		t.Fatalf("latest: %#v, %v", r, err)
	}
	for _, sql := range []string{
		"ALTER TABLE db.events REPLACE BRANCH audit RETAIN 60 DAYS",
		"ALTER TABLE db.events REPLACE TAG first",
		"ALTER TABLE db.events DROP TAG first",
		"ALTER TABLE db.events DROP BRANCH audit",
		"ALTER TABLE db.events DROP TAG IF EXISTS first",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
}

func TestIcebergProcedures(t *testing.T) {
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
	for _, sql := range []string{
		"CREATE NAMESPACE db",
		"CREATE TABLE db.events (id INT) USING ICEBERG",
		"INSERT INTO db.events VALUES (1)",
		"ALTER TABLE db.events CREATE TAG first",
		"ALTER TABLE db.events CREATE BRANCH audit",
		"INSERT INTO db.events VALUES (2)",
		"ALTER TABLE db.events CREATE TAG latest",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	r, err := s.Query(ctx, "CALL local.system.fast_forward(to => 'latest', table => 'db.events', branch => 'audit')")
	if err != nil || len(r.Rows) != 1 || r.Rows[0][0] != "audit" || r.Rows[0][1] == r.Rows[0][2] {
		t.Fatalf("fast forward: %#v, %v", r, err)
	}
	r, err = s.Query(ctx, "CALL local.system.set_current_snapshot(table => 'db.events', ref => 'first')")
	if err != nil || len(r.Rows) != 1 {
		t.Fatalf("set snapshot: %#v, %v", r, err)
	}
	first := r.Rows[0][1]
	r, err = s.Query(ctx, "SELECT id FROM db.events")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{int64(1)}}) {
		t.Fatalf("current rows: %#v, %v", r, err)
	}
	r, err = s.Query(ctx, "CALL local.system.set_current_snapshot('db.events', ref => 'latest')")
	if err != nil || len(r.Rows) != 1 {
		t.Fatalf("restore snapshot: %#v, %v", r, err)
	}
	r, err = s.Query(ctx, "CALL local.system.rollback_to_snapshot('db.events', $1)", first)
	if err != nil || r.Rows[0][1] != first {
		t.Fatalf("rollback: %#v, %v", r, err)
	}
	r, err = s.Query(ctx, "CALL local.system.rewrite_manifests('db.events')")
	if err != nil || len(r.Columns) != 2 {
		t.Fatalf("rewrite manifests: %#v, %v", r, err)
	}
	if _, err := s.Query(ctx, "CALL local.system.set_current_snapshot(table => 'db.events')"); !IsCode(err, InvalidArgument) {
		t.Fatalf("expected argument error, got %v", err)
	}
}

func TestIcebergInspectionCommands(t *testing.T) {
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
		"CREATE TABLE sales (id INT NOT NULL, amount DECIMAL(8,2)) USING ICEBERG TBLPROPERTIES ('owner' = 'analytics')",
		"CREATE TABLE returns (id INT) USING ICEBERG",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	for _, tc := range []struct {
		sql  string
		want []Row
	}{
		{"SHOW CATALOGS", []Row{{"local"}}},
		{"SHOW NAMESPACES IN local", []Row{{"db"}}},
		{"SHOW TABLES LIKE 's*'", []Row{{"db", "sales", false}}},
		{"SHOW TABLES IN local.db", []Row{{"db", "returns", false}, {"db", "sales", false}}},
		{"DESCRIBE TABLE sales", []Row{{"id", "int", nil}, {"amount", "decimal(8,2)", nil}}},
		{"SHOW TBLPROPERTIES sales ('owner')", []Row{{"analytics"}}},
	} {
		r, err := s.Query(ctx, tc.sql)
		if err != nil {
			t.Fatalf("%s: %v", tc.sql, err)
		}
		if !reflect.DeepEqual(r.Rows, tc.want) {
			t.Fatalf("%s: got %#v, want %#v", tc.sql, r.Rows, tc.want)
		}
	}
}

func TestIcebergMaintenance(t *testing.T) {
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
	for _, sql := range []string{
		"CREATE NAMESPACE db",
		"CREATE TABLE db.events (id INT) USING ICEBERG",
		"INSERT INTO db.events VALUES (1)",
		"INSERT INTO db.events VALUES (2)",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	r, err := s.Query(ctx, "CALL local.system.rewrite_data_files(table => 'db.events', options => map('min-input-files', '2'), where => 'id >= 1')")
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Rows) != 1 || testType[int64](t, r.Rows[0][0]) < 2 {
		t.Fatalf("rewrite result: %#v", r.Rows)
	}
	r, err = s.Query(ctx, "SELECT id FROM db.events ORDER BY id")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{int64(1)}, {int64(2)}}) {
		t.Fatalf("rewritten rows: %#v, %v", r, err)
	}
	r, err = s.Query(ctx, "CALL local.system.rewrite_data_files(table => 'db.events', strategy => 'sort', sort_order => 'id DESC NULLS LAST', options => map('rewrite-all', 'true'))")
	if err != nil || len(r.Rows) != 1 || testType[int64](t, r.Rows[0][0]) < 1 {
		t.Fatalf("sorted rewrite: %#v, %v", r, err)
	}
	r, err = s.Query(ctx, "SELECT id FROM db.events ORDER BY id")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{int64(1)}, {int64(2)}}) {
		t.Fatalf("sorted rows: %#v, %v", r, err)
	}
	table, err := cat.LoadTable(ctx, []string{"db", "events"})
	if err != nil {
		t.Fatal(err)
	}
	orphan := filepath.Join(table.Location(), "data", "orphan.parquet")
	if err := os.WriteFile(orphan, []byte("unused"), 0600); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-4 * 24 * time.Hour)
	if err := os.Chtimes(orphan, old, old); err != nil {
		t.Fatal(err)
	}
	r, err = s.Query(ctx, "CALL local.system.remove_orphan_files('db.events', dry_run => true)")
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, row := range r.Rows {
		found = found || strings.HasSuffix(testType[string](t, row[0]), "/orphan.parquet")
	}
	if !found {
		t.Fatalf("dry run did not find orphan: %#v", r.Rows)
	}
	if _, err := os.Stat(orphan); err != nil {
		t.Fatalf("dry run removed orphan: %v", err)
	}
	r, err = s.Query(ctx, "CALL local.system.remove_orphan_files('db.events')")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(orphan); !os.IsNotExist(err) {
		t.Fatalf("orphan remains after cleanup: %#v, %v", r.Rows, err)
	}
}
