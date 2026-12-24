package icebergsql

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog/hadoop"
	icebergtable "github.com/apache/iceberg-go/table"
)

func filePaths(t *testing.T, table *icebergtable.Table) map[string]bool {
	t.Helper()
	scan := table.Scan()
	defer closeTestResource(t, scan)
	tasks, err := scan.PlanFiles(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	paths := make(map[string]bool, len(tasks))
	for _, task := range tasks {
		paths[task.File.FilePath()] = true
	}
	return paths
}

func TestFileMutationSpillsAndCleansUp(t *testing.T) {
	ctx := context.Background()
	cat, err := hadoop.NewCatalog(ctx, "local", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestResource(t, cat)
	base := NewSession()
	if err := base.AttachCatalog("local", NewIcebergCatalog(cat), "db"); err != nil {
		t.Fatal(err)
	}
	cols := []Column{{Name: "id", Type: Type{Kind: LongKind}}, {Name: "label", Type: Type{Kind: StringKind}}}
	rows := make([]Row, 2048)
	for i := range rows {
		rows[i] = Row{int64(i), "original"}
	}
	source, err := NewMemoryTable(cols, rows)
	if err != nil {
		t.Fatal(err)
	}
	if err := base.Register("source", source); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"CREATE NAMESPACE db",
		"CREATE TABLE items (id BIGINT, label STRING) TBLPROPERTIES ('format-version'='3')",
		"INSERT INTO items SELECT * FROM source",
	} {
		if _, err := base.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	load := func() *icebergtable.Table {
		t.Helper()
		table, err := cat.LoadTable(ctx, icebergtable.Identifier{"db", "items"})
		if err != nil {
			t.Fatal(err)
		}
		return table
	}
	before := load()
	if n := len(filePaths(t, before)); n != 1 {
		t.Fatalf("expected one input file, got %d", n)
	}
	dir := t.TempDir()
	limits := DefaultLimits()
	limits.MaxWorkingMemoryBytes = 4096
	limits.MaxScannedRows = int64(len(rows))
	limits.SpillDirectory = dir
	makeSession := func() *Session {
		t.Helper()
		s, err := NewSessionWithLimits(limits)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.AttachCatalog("local", NewIcebergCatalog(cat), "db"); err != nil {
			t.Fatal(err)
		}
		return s
	}
	assertClean := func() {
		t.Helper()
		entries, err := os.ReadDir(dir)
		if err != nil || len(entries) != 0 {
			t.Fatalf("spill cleanup: %v, %v", entries, err)
		}
	}
	const update = "UPDATE items SET label = 'changed' WHERE id + 0 = 2047"
	limits.MaxSpillBytes = 1024
	if _, err := makeSession().Exec(ctx, update); !IsCode(err, LimitExceeded) {
		t.Fatalf("spill limit: %v", err)
	}
	assertClean()
	if after := load(); after.MetadataLocation() != before.MetadataLocation() {
		t.Fatal("failed update published a snapshot")
	}
	limits.DisableSpill = true
	if _, err := makeSession().Exec(ctx, update); !IsCode(err, LimitExceeded) {
		t.Fatalf("disabled spill: %v", err)
	}
	assertClean()
	limits.DisableSpill = false
	limits.MaxSpillBytes = 1 << 20
	r, err := makeSession().Exec(ctx, update)
	if err != nil || r.RowsAffected != 1 {
		t.Fatalf("spilled update: %#v, %v", r, err)
	}
	assertClean()
	got, err := base.Query(ctx, "SELECT id, label FROM items WHERE id = 2047")
	if err != nil || !reflect.DeepEqual(got.Rows, []Row{{int64(2047), "changed"}}) {
		t.Fatalf("updated row: %#v, %v", got, err)
	}
}

func TestFileMutationWithTransformedPartitions(t *testing.T) {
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
		"CREATE TABLE events (id BIGINT, ts TIMESTAMP, label STRING) PARTITIONED BY (days(ts)) TBLPROPERTIES ('format-version'='3')",
		"INSERT INTO events VALUES (1, TIMESTAMP '2026-01-01 12:00:00', 'a'), (2, TIMESTAMP '2026-01-02 12:00:00', 'b')",
		"UPDATE events SET label = 'changed' WHERE id + 0 = 2",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	r, err := s.Query(ctx, "SELECT id, label FROM events ORDER BY id")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{int64(1), "a"}, {int64(2), "changed"}}) {
		t.Fatalf("partitioned update: %#v, %v", r, err)
	}
}

type rowLineage struct{ id, sequence int64 }

func tableLineage(t *testing.T, table *icebergtable.Table) map[int64]rowLineage {
	t.Helper()
	scan := table.Scan(icebergtable.WithRowLineage())
	defer closeTestResource(t, scan)
	schema, records, err := scan.ToArrowRecords(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	index := func(name string) int {
		indices := schema.FieldIndices(name)
		if len(indices) != 1 {
			t.Fatalf("missing %s", name)
		}
		return indices[0]
	}
	id, rid, seq := index("id"), index(iceberg.RowIDColumnName), index(iceberg.LastUpdatedSequenceNumberColumnName)
	out := make(map[int64]rowLineage)
	for batch, err := range records {
		if err != nil {
			t.Fatal(err)
		}
		ids := testType[*array.Int64](t, batch.Column(id))
		rowIDs := testType[*array.Int64](t, batch.Column(rid))
		seqs := testType[*array.Int64](t, batch.Column(seq))
		for i := 0; i < ids.Len(); i++ {
			if rowIDs.IsNull(i) || seqs.IsNull(i) {
				t.Fatal("missing row lineage")
			}
			out[ids.Value(i)] = rowLineage{rowIDs.Value(i), seqs.Value(i)}
		}
		batch.Release()
	}
	return out
}

func TestFileScopedMutationsAndLineage(t *testing.T) {
	for _, version := range []int{2, 3} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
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
			exec := func(sql string, count int64) {
				t.Helper()
				r, err := s.Exec(ctx, sql)
				if err != nil || r.RowsAffected != count {
					t.Fatalf("%s: %#v, %v", sql, r, err)
				}
			}
			exec("CREATE NAMESPACE db", 0)
			exec(fmt.Sprintf("CREATE TABLE items (id BIGINT, label STRING) PARTITIONED BY (id) TBLPROPERTIES ('format-version'='%d')", version), 0)
			for i := 1; i <= 3; i++ {
				exec(fmt.Sprintf("INSERT INTO items VALUES (%d, 'old')", i), 1)
			}
			load := func() *icebergtable.Table {
				t.Helper()
				table, err := cat.LoadTable(ctx, icebergtable.Identifier{"db", "items"})
				if err != nil {
					t.Fatal(err)
				}
				return table
			}
			before := load()
			oldFiles := filePaths(t, before)
			if len(oldFiles) != 3 {
				t.Fatalf("expected three files, got %d", len(oldFiles))
			}
			var oldLineage map[int64]rowLineage
			if version == 3 {
				oldLineage = tableLineage(t, before)
			}
			exec("UPDATE items SET label = 'new' WHERE id + 0 = 2", 1)
			after := load()
			newFiles := filePaths(t, after)
			kept := 0
			for path := range newFiles {
				if oldFiles[path] {
					kept++
				}
			}
			if len(newFiles) != 3 || kept != 2 {
				t.Fatalf("files after update %d, unchanged %d", len(newFiles), kept)
			}
			if version == 3 {
				lineage := tableLineage(t, after)
				for _, id := range []int64{1, 2, 3} {
					if lineage[id].id != oldLineage[id].id {
						t.Fatalf("row %d changed identity: %v to %v", id, oldLineage[id], lineage[id])
					}
					if id == 2 && lineage[id].sequence <= oldLineage[id].sequence || id != 2 && lineage[id].sequence != oldLineage[id].sequence {
						t.Fatalf("row %d sequence: %v to %v", id, oldLineage[id], lineage[id])
					}
				}
			}
			exec("DELETE FROM items WHERE id = 1", 1)
			exec("MERGE INTO items t USING (SELECT 2 AS id, 'merged' AS label UNION ALL SELECT 4, 'added') s ON t.id = s.id WHEN MATCHED THEN UPDATE SET label = s.label WHEN NOT MATCHED THEN INSERT (id, label) VALUES (s.id, s.label)", 2)
			result, err := s.Query(ctx, "SELECT id, label FROM items ORDER BY id")
			if err != nil || !reflect.DeepEqual(result.Rows, []Row{{int64(2), "merged"}, {int64(3), "old"}, {int64(4), "added"}}) {
				t.Fatalf("result: %#v, %v", result, err)
			}
			if version == 3 {
				lineage := tableLineage(t, load())
				if lineage[2].id != oldLineage[2].id || lineage[3] != oldLineage[3] ||
					lineage[4].id == lineage[2].id || lineage[4].id == lineage[3].id {
					t.Fatalf("merge lineage: %v", lineage)
				}
			}
		})
	}
}

type observedCreateSource struct {
	rows     []Row
	scans    int
	check    func() error
	closeErr error
}

func (s *observedCreateSource) Columns() []Column {
	return []Column{{Name: "id", Type: Type{Kind: LongKind}}}
}

func (s *observedCreateSource) Scan(context.Context, ScanRequest) (RowIterator, error) {
	s.scans++
	return &observedCreateRows{source: s}, nil
}

type observedCreateRows struct {
	source *observedCreateSource
	index  int
}

func (r *observedCreateRows) Next() (Row, error) {
	if err := r.source.check(); err != nil {
		return nil, err
	}
	if r.index == len(r.source.rows) {
		return nil, io.EOF
	}
	row := r.source.rows[r.index]
	r.index++
	return row, nil
}

func (r *observedCreateRows) Close() error { return r.source.closeErr }

func TestAtomicCreateAsStreamsOnce(t *testing.T) {
	ctx := context.Background()
	cat, err := hadoop.NewCatalog(ctx, "local", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestResource(t, cat)
	if err := cat.CreateNamespace(ctx, icebergtable.Identifier{"db"}, nil); err != nil {
		t.Fatal(err)
	}
	limits := DefaultLimits()
	limits.MaxScannedRows = 1200
	s, err := NewSessionWithLimits(limits)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.AttachCatalog("local", NewIcebergCatalog(cat), "db"); err != nil {
		t.Fatal(err)
	}
	source := &observedCreateSource{rows: make([]Row, 1200)}
	for i := range source.rows {
		source.rows[i] = Row{int64(i)}
	}
	target := icebergtable.Identifier{"db", "created"}
	source.check = func() error {
		exists, err := cat.CheckTableExists(ctx, target)
		if err != nil {
			return err
		}
		if exists {
			return errors.New("target was visible while reading source")
		}
		return nil
	}
	if err := s.Register("source", source); err != nil {
		t.Fatal(err)
	}
	r, err := s.Exec(ctx, "CREATE TABLE created PARTITIONED BY (bucket(4, id)) TBLPROPERTIES ('format-version'='3') AS SELECT id FROM source")
	if err != nil || r.RowsAffected != 1200 || source.scans != 1 {
		t.Fatalf("create: %#v, scans %d, %v", r, source.scans, err)
	}
	raw, err := cat.LoadTable(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw.Metadata().Snapshots()) != 1 || raw.Metadata().FormatVersion() != 3 {
		t.Fatalf("unexpected metadata: %d snapshots, v%d", len(raw.Metadata().Snapshots()), raw.Metadata().FormatVersion())
	}
	if len(tableLineage(t, raw)) != 1200 {
		t.Fatal("missing created rows")
	}
	if _, err := s.Exec(ctx, "CREATE TABLE IF NOT EXISTS created AS SELECT id FROM source"); err != nil || source.scans != 1 {
		t.Fatalf("existing target: scans %d, %v", source.scans, err)
	}
	if _, err := s.Exec(ctx, "CREATE TABLE legacy TBLPROPERTIES ('format-version'='1') AS SELECT id FROM source"); !IsCode(err, Unsupported) || source.scans != 1 {
		t.Fatalf("v1 create: scans %d, %v", source.scans, err)
	}
	boom := errors.New("source close failed")
	source.closeErr = boom
	target = icebergtable.Identifier{"db", "failed"}
	if _, err := s.Exec(ctx, "CREATE TABLE failed AS SELECT id FROM source"); !errors.Is(err, boom) {
		t.Fatalf("source close: %v", err)
	}
	if exists, err := cat.CheckTableExists(ctx, target); err != nil || exists {
		t.Fatalf("failed target exists %t, %v", exists, err)
	}
	if _, err := s.Exec(ctx, "CREATE TABLE empty AS SELECT 1 AS id WHERE FALSE"); err != nil {
		t.Fatalf("empty create: %v", err)
	}
}

func TestCreateAsPreservesConcurrentTable(t *testing.T) {
	ctx := context.Background()
	cat, err := hadoop.NewCatalog(ctx, "local", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestResource(t, cat)
	if err := cat.CreateNamespace(ctx, icebergtable.Identifier{"db"}, nil); err != nil {
		t.Fatal(err)
	}
	s := NewSession()
	if err := s.AttachCatalog("local", NewIcebergCatalog(cat), "db"); err != nil {
		t.Fatal(err)
	}
	created := false
	target := "raced"
	source := &observedCreateSource{rows: []Row{{int64(1)}}}
	source.check = func() error {
		if created {
			return nil
		}
		schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.Int64Type{}})
		_, err := cat.CreateTable(ctx, icebergtable.Identifier{"db", target}, schema)
		created = err == nil
		return err
	}
	if err := s.Register("source", source); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(ctx, "CREATE TABLE raced AS SELECT id FROM source"); !IsCode(err, AlreadyExists) {
		t.Fatalf("concurrent create: %v", err)
	}
	rows, err := s.Query(ctx, "SELECT id FROM raced")
	if err != nil || len(rows.Rows) != 0 {
		t.Fatalf("concurrent table changed: %#v, %v", rows, err)
	}
	created, target = false, "raced_if"
	result, err := s.Exec(ctx, "CREATE TABLE IF NOT EXISTS raced_if AS SELECT id FROM source")
	if err != nil || result.RowsAffected != 0 {
		t.Fatalf("concurrent create if not exists: %#v, %v", result, err)
	}
	rows, err = s.Query(ctx, "SELECT id FROM raced_if")
	if err != nil || len(rows.Rows) != 0 {
		t.Fatalf("concurrent table changed: %#v, %v", rows, err)
	}
}
