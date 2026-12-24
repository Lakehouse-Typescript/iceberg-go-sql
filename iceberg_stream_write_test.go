package icebergsql

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog/hadoop"
	icebergtable "github.com/apache/iceberg-go/table"
)

func TestIcebergWritesStreamBeyondWorkingMemory(t *testing.T) {
	ctx := context.Background()
	cat, err := hadoop.NewCatalog(ctx, "local", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestResource(t, cat)
	if err := cat.CreateNamespace(ctx, icebergtable.Identifier{"db"}, nil); err != nil {
		t.Fatal(err)
	}
	id := icebergtable.Identifier{"db", "events"}
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "label", Type: iceberg.PrimitiveTypes.String})
	raw, err := cat.CreateTable(ctx, id, schema)
	if err != nil {
		t.Fatal(err)
	}
	arrowSchema, err := icebergtable.SchemaToArrowSchema(raw.Schema(), nil, true, false)
	if err != nil {
		t.Fatal(err)
	}
	builder := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	ids := testType[*array.Int64Builder](t, builder.Field(0))
	labels := testType[*array.StringBuilder](t, builder.Field(1))
	const rows = 4096
	label := strings.Repeat("a", 512)
	for i := range rows {
		ids.Append(int64(i))
		labels.Append(label)
	}
	record := builder.NewRecordBatch()
	builder.Release()
	reader, err := array.NewRecordReader(arrowSchema, []arrow.RecordBatch{record})
	if err != nil {
		record.Release()
		t.Fatal(err)
	}
	tx := raw.NewTransaction()
	err = tx.Append(ctx, reader, nil)
	reader.Release()
	record.Release()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	limits := DefaultLimits()
	limits.MaxWorkingMemoryBytes = 1 << 20
	s, err := NewSessionWithLimits(limits)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.AttachCatalog("local", NewIcebergCatalog(cat), "db"); err != nil {
		t.Fatal(err)
	}
	exec := func(sql string, want int64) {
		t.Helper()
		r, err := s.Exec(ctx, sql)
		if err != nil || r.RowsAffected != want {
			t.Fatalf("%s: %#v, %v", sql, r, err)
		}
	}
	query := func(sql string, want []Row) {
		t.Helper()
		r, err := s.Query(ctx, sql)
		if err != nil || !reflect.DeepEqual(r.Rows, want) {
			t.Fatalf("%s: %#v, %v", sql, r, err)
		}
	}
	snapshotID := func() int64 {
		t.Helper()
		raw, err := cat.LoadTable(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		return raw.Metadata().CurrentSnapshot().SnapshotID
	}

	exec("CREATE TABLE copy (id BIGINT, label STRING) USING ICEBERG", 0)
	exec("INSERT INTO copy SELECT * FROM events", rows)
	query("SELECT count(*) FROM copy", []Row{{int64(rows)}})
	exec("UPDATE events SET label = concat(label, '!') WHERE id + 0 >= 0", rows)
	exec("DELETE FROM events WHERE id + 0 < 10", 10)
	exec("MERGE INTO events t USING (SELECT 42 AS id, 'merged' AS label UNION ALL SELECT 5000, 'inserted') s ON t.id = s.id WHEN MATCHED THEN UPDATE SET label = s.label WHEN NOT MATCHED THEN INSERT (id, label) VALUES (s.id, s.label)", 2)
	query("SELECT id, label FROM events WHERE id IN (42, 5000) ORDER BY id", []Row{{int64(42), "merged"}, {int64(5000), "inserted"}})
	query("SELECT count(*) FROM events", []Row{{int64(rows - 9)}})
	query("SELECT id, label FROM events WHERE id = 11", []Row{{int64(11), label + "!"}})

	before := snapshotID()
	exec("UPDATE events SET label = 'unused' WHERE id + 0 < 0", 0)
	exec("DELETE FROM events WHERE id + 0 < 0", 0)
	exec("MERGE INTO events t USING (SELECT 9999 AS id) s ON t.id = s.id WHEN MATCHED THEN DELETE", 0)
	if after := snapshotID(); after != before {
		t.Fatalf("no-op changed snapshot from %d to %d", before, after)
	}

	for _, sql := range []string{
		fmt.Sprintf("UPDATE events SET label = CASE WHEN id = %d THEN CAST(1 / 0 AS STRING) ELSE label END WHERE id + 0 >= 0", rows-1),
		"MERGE INTO events t USING (SELECT 42 AS id UNION ALL SELECT 42) s ON t.id = s.id WHEN MATCHED THEN DELETE",
	} {
		if _, err := s.Exec(ctx, sql); err == nil {
			t.Fatalf("expected failure for %s", sql)
		}
		if after := snapshotID(); after != before {
			t.Fatalf("failed write changed snapshot from %d to %d", before, after)
		}
	}
	query("SELECT id, label FROM events WHERE id = 42", []Row{{int64(42), "merged"}})

	boom := errors.New("source failed")
	for _, failure := range []string{"read", "close"} {
		t.Run(failure+" after streamed batches", func(t *testing.T) {
			broken := &failingTable{}
			for i := range 3072 {
				broken.rows = append(broken.rows, Row{int64(i)})
			}
			if failure == "read" {
				broken.nextErr = boom
			} else {
				broken.closeErr = boom
			}
			if err := s.Register("broken", broken); err != nil {
				t.Fatal(err)
			}
			defer s.Unregister("broken")
			if _, err := s.Exec(ctx, "INSERT INTO events SELECT x, 'pending' FROM broken"); !errors.Is(err, boom) {
				t.Fatalf("expected source failure, got %v", err)
			}
			if broken.closed != 1 {
				t.Fatalf("source closed %d times", broken.closed)
			}
			if after := snapshotID(); after != before {
				t.Fatalf("failed write changed snapshot from %d to %d", before, after)
			}
			broken.closed = 0
			if _, err := s.Exec(ctx, "CREATE TABLE failed_source AS SELECT x FROM broken"); !errors.Is(err, boom) {
				t.Fatalf("expected create source failure, got %v", err)
			}
			if broken.closed != 1 {
				t.Fatalf("create source closed %d times", broken.closed)
			}
			if _, err := s.Query(ctx, "SELECT * FROM failed_source"); !IsCode(err, UnknownTable) {
				t.Fatalf("failed create left a table: %v", err)
			}
		})
	}

	cancelled, cancel := context.WithCancel(ctx)
	if err := s.Register("cancelled", &cancelOnReadTable{cancel: cancel}); err != nil {
		cancel()
		t.Fatal(err)
	}
	_, err = s.Exec(cancelled, "INSERT INTO events SELECT x, 'pending' FROM cancelled")
	cancel()
	s.Unregister("cancelled")
	if !errors.Is(err, context.Canceled) || snapshotID() != before {
		t.Fatalf("cancelled write: %v", err)
	}

	limited := limits
	limited.MaxWorkingMemoryBytes = 256
	tiny, err := NewSessionWithLimits(limited)
	if err != nil {
		t.Fatal(err)
	}
	if err := tiny.AttachCatalog("local", NewIcebergCatalog(cat), "db"); err != nil {
		t.Fatal(err)
	}
	if _, err := tiny.Exec(ctx, "INSERT INTO events VALUES (9999, $1)", label); !IsCode(err, LimitExceeded) || snapshotID() != before {
		t.Fatalf("oversized write: %v", err)
	}
	limited = limits
	limited.MaxScannedRows = rows - 10
	scanLimited, err := NewSessionWithLimits(limited)
	if err != nil {
		t.Fatal(err)
	}
	if err := scanLimited.AttachCatalog("local", NewIcebergCatalog(cat), "db"); err != nil {
		t.Fatal(err)
	}
	if _, err := scanLimited.Exec(ctx, "UPDATE events SET label = 'pending' WHERE id + 0 >= 0"); !IsCode(err, LimitExceeded) || snapshotID() != before {
		t.Fatalf("scan-limited write: %v", err)
	}
	limited.MaxScannedRows = rows - 9
	singleScan, err := NewSessionWithLimits(limited)
	if err != nil {
		t.Fatal(err)
	}
	if err := singleScan.AttachCatalog("local", NewIcebergCatalog(cat), "db"); err != nil {
		t.Fatal(err)
	}
	r, err := singleScan.Exec(ctx, "UPDATE events SET label = 'unused' WHERE id + 0 < 0")
	if err != nil || r.RowsAffected != 0 || snapshotID() != before {
		t.Fatalf("single-scan no-op: %#v, %v", r, err)
	}

	exec("INSERT INTO copy SELECT * FROM copy", rows)
	query("SELECT count(*) FROM copy", []Row{{int64(rows * 2)}})

	exec("CREATE TABLE created AS SELECT id, label FROM events", rows-9)
	query("SELECT count(*) FROM created", []Row{{int64(rows - 9)}})
	query("SELECT label FROM created WHERE id = 42", []Row{{"merged"}})
	exec("CREATE TEMP VIEW event_view AS SELECT id, label FROM events", 0)
	exec("CREATE TABLE from_view AS SELECT * FROM event_view", rows-9)
	query("SELECT count(*) FROM from_view", []Row{{int64(rows - 9)}})

	if _, err := s.Exec(ctx, "CREATE TABLE invalid (id INT) AS SELECT CASE WHEN id = 4095 THEN 'bad' ELSE '1' END FROM events"); !IsCode(err, InvalidCast) {
		t.Fatalf("expected cast failure, got %v", err)
	}
	if _, err := s.Query(ctx, "SELECT * FROM invalid"); !IsCode(err, UnknownTable) {
		t.Fatalf("failed create left a table: %v", err)
	}
}

func TestIcebergStreamCommitsAgainstCapturedSnapshot(t *testing.T) {
	_, raw := newLocalCatalogTable(t)
	table, err := NewIcebergTable(raw)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	snapshot, err := table.Snapshot(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	results := make(chan error, 2)
	for i := range 2 {
		go func() {
			e := &execution{ctx: ctx, budget: &queryBudget{limits: DefaultLimits()}}
			produce := func(emit func(Row) error, _ bool) (int64, error) {
				_ = table.Columns()
				started <- struct{}{}
				select {
				case <-release:
				case <-ctx.Done():
					return 0, ctx.Err()
				}
				if err := emit(Row{int64(i), "value"}); err != nil {
					return 0, err
				}
				return 1, nil
			}
			_, err := table.applyStream(e, snapshot, AppendRows, nil, false, produce)
			results <- err
		}()
	}
	for range 2 {
		select {
		case <-started:
		case <-ctx.Done():
			close(release)
			t.Fatal("stream producers did not start")
		}
	}
	close(release)
	var successes, conflicts int
	for range 2 {
		select {
		case err := <-results:
			switch {
			case err == nil:
				successes++
			case IsCode(err, Conflict):
				conflicts++
			default:
				t.Fatalf("unexpected write error: %v", err)
			}
		case <-ctx.Done():
			t.Fatal("stream commits did not finish")
		}
	}
	if successes != 1 || conflicts != 1 {
		t.Fatalf("got %d successful writes and %d conflicts", successes, conflicts)
	}
	s := NewSession()
	if err := s.Register("target", table); err != nil {
		t.Fatal(err)
	}
	r, err := s.Query(ctx, "SELECT count(*) FROM target")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{int64(1)}}) {
		t.Fatalf("committed rows: %#v, %v", r, err)
	}
}
