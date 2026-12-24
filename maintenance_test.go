package icebergsql

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog/hadoop"
	icebergtable "github.com/apache/iceberg-go/table"
)

func TestExpireSnapshotsAndPositionDeleteRewrite(t *testing.T) {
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
	for _, sql := range []string{
		"CREATE NAMESPACE db",
		"CREATE TABLE events (id INT) USING ICEBERG TBLPROPERTIES ('format-version' = '2')",
		"INSERT INTO events VALUES (1)",
		"ALTER TABLE events CREATE TAG first",
		"INSERT INTO events VALUES (2)",
		"INSERT OVERWRITE events VALUES (3)",
	} {
		exec(sql)
	}
	tbl, err := cat.LoadTable(ctx, []string{"db", "events"})
	if err != nil {
		t.Fatal(err)
	}
	first := tbl.Metadata().SnapshotByName("first").SnapshotID
	cutoff := TimestampTZ(time.Now().Add(time.Millisecond).UnixMicro())
	time.Sleep(3 * time.Millisecond)
	r, err := s.Query(ctx, "CALL local.system.expire_snapshots(table => 'db.events', older_than => $1, retain_last => 1, max_concurrent_deletes => 2)", cutoff)
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Rows) != 1 || len(r.Rows[0]) != 6 || testType[int64](t, r.Rows[0][4]) < 1 {
		t.Fatalf("expiration counts: %#v", r)
	}
	r, err = s.Query(ctx, "SELECT id FROM events VERSION AS OF 'first'")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{int64(1)}}) {
		t.Fatalf("retained tag: %#v, %v", r, err)
	}
	exec("ALTER TABLE events DROP TAG first")
	r, err = s.Query(ctx, "CALL local.system.expire_snapshots(table => 'db.events', older_than => $1, retain_last => 1)", cutoff)
	if err != nil || len(r.Rows) != 1 || testType[int64](t, r.Rows[0][0]) < 1 {
		t.Fatalf("expiration after dropping tag: %#v, %v", r, err)
	}
	if _, err := s.Query(ctx, fmt.Sprintf("SELECT id FROM events VERSION AS OF %d", first)); err == nil {
		t.Fatal("expired snapshot remains available")
	}
	r, err = s.Query(ctx, "SELECT id FROM events")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{int64(3)}}) {
		t.Fatalf("current rows: %#v, %v", r, err)
	}
	r, err = s.Query(ctx, "CALL local.system.rewrite_position_delete_files('db.events')")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{int64(0), int64(0), int64(0), int64(0)}}) {
		t.Fatalf("position delete rewrite: %#v, %v", r, err)
	}
	for _, sql := range []string{
		"CALL local.system.expire_snapshots(table => 'db.events', retain_last => 0)",
		"CALL local.system.expire_snapshots(table => 'db.events', snapshot_ids => array(1L))",
		"CALL local.system.expire_snapshots(table => 'db.events', clean_expired_metadata => true)",
		"CALL local.system.rewrite_position_delete_files(table => 'db.events', where => 'id > 1')",
		"CALL local.system.rewrite_position_delete_files(table => 'db.events', options => map('min-input-files', '0'))",
	} {
		if _, err := s.Query(ctx, sql); err == nil {
			t.Errorf("expected error for %s", sql)
		}
	}
}

func TestRewritePositionDeletes(t *testing.T) {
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
		"CREATE TABLE events (id INT) USING ICEBERG TBLPROPERTIES ('format-version' = '2', 'commit.retry.num-retries' = '0')",
		"INSERT INTO events VALUES (1), (2), (3), (4), (5)",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	tbl, err := cat.LoadTable(ctx, []string{"db", "events"})
	if err != nil {
		t.Fatal(err)
	}
	scan := tbl.Scan()
	tasks, err := scan.PlanFiles(ctx)
	closeTestResource(t, scan)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("data files: %#v, %v", tasks, err)
	}
	dataPath := tasks[0].File.FilePath()
	var deletes []iceberg.DataFile
	for i, pos := range []int{1, 3} {
		json := fmt.Sprintf(`[{"file_path":%q,"pos":%d}]`, dataPath, pos)
		record, _, err := array.RecordFromJSON(memory.DefaultAllocator, icebergtable.PositionalDeleteArrowSchema, strings.NewReader(json))
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(tbl.Location(), "data", fmt.Sprintf("position-%d.parquet", i))
		file, err := os.Create(path)
		if err != nil {
			record.Release()
			t.Fatal(err)
		}
		data := array.NewTableFromRecords(icebergtable.PositionalDeleteArrowSchema, []arrow.RecordBatch{record})
		err = pqarrow.WriteTable(data, file, 1, parquet.NewWriterProperties(parquet.WithStats(true)), pqarrow.DefaultWriterProps())
		data.Release()
		record.Release()
		closeErr := file.Close()
		if err != nil || closeErr != nil && !errors.Is(closeErr, os.ErrClosed) {
			t.Fatalf("write delete: %v, %v", err, closeErr)
		}
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		builder, err := iceberg.NewDataFileBuilder(tbl.Spec(), iceberg.EntryContentPosDeletes, path, iceberg.ParquetFile, nil, nil, nil, 1, info.Size())
		if err != nil {
			t.Fatal(err)
		}
		deletes = append(deletes, builder.Build())
	}
	tx := tbl.NewTransaction()
	if err := tx.NewRowDelta(nil).AddDeletes(deletes...).Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	checkRows := func() {
		t.Helper()
		r, err := s.Query(ctx, "SELECT id FROM events ORDER BY id")
		if err != nil || !reflect.DeepEqual(r.Rows, []Row{{int64(1)}, {int64(3)}, {int64(5)}}) {
			t.Fatalf("rows: %#v, %v", r, err)
		}
	}
	checkRows()
	for _, cause := range []error{icebergtable.ErrCommitFailed, icebergtable.ErrCommitRejected} {
		failed := &failingCommitCatalog{TableCatalog: cat, cause: cause}
		table, err := failed.LoadTable(ctx, tbl.Identifier())
		if err != nil {
			t.Fatal(err)
		}
		_, err = rewritePositionDeleteFiles(ctx, table, map[string]any{
			"options": MapValue{{"min-input-files", "2"}},
		})
		if !errors.Is(err, cause) || errors.Is(cause, icebergtable.ErrCommitFailed) && !IsCode(err, Conflict) {
			t.Fatalf("rewrite with %v: %v", cause, err)
		}
	}
	r, err := s.Query(ctx, "CALL local.system.rewrite_position_delete_files(table => 'db.events', options => map('min-input-files', '2'))")
	if err != nil || len(r.Rows) != 1 || r.Rows[0][0] != int64(2) || r.Rows[0][1] != int64(1) || testType[int64](t, r.Rows[0][2]) <= 0 || testType[int64](t, r.Rows[0][3]) <= 0 {
		t.Fatalf("rewrite: %#v, %v", r, err)
	}
	checkRows()
}
