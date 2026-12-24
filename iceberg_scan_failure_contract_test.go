package icebergsql

import (
	"context"
	"errors"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	icebergio "github.com/apache/iceberg-go/io"
	icebergtable "github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/table/dv"
)

func TestEmptyMainSnapshot(t *testing.T) {
	ctx := context.Background()
	_, raw := newLocalCatalogTable(t)
	table, err := NewIcebergTable(raw)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := table.Snapshot(ctx, &SnapshotSelection{Ref: "main"}); !IsCode(err, NotFound) {
		t.Fatalf("empty table main: %v", err)
	}
	metadata, err := table.MetadataTable(ctx, "files")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := testType[SnapshotTable](t, metadata).Snapshot(ctx, &SnapshotSelection{Ref: "main"}); !IsCode(err, NotFound) {
		t.Fatalf("empty metadata main: %v", err)
	}
	if _, err := testType[SnapshotTable](t, metadata).Snapshot(ctx, nil); err != nil {
		t.Fatalf("current metadata: %v", err)
	}
}

func TestIcebergScanAndWriteFailureContracts(t *testing.T) {
	ctx := context.Background()
	c, raw := newLocalCatalogTable(t)
	s := NewSession()
	if err := s.AttachCatalog("local", c, "db"); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{"INSERT INTO events VALUES (1, 'one')", "INSERT INTO events VALUES (2, 'two')"} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := c.catalog.LoadTable(ctx, raw.Identifier())
	if err != nil {
		t.Fatal(err)
	}
	boom := errors.New("storage unavailable")
	broken := icebergtable.New(raw.Identifier(), raw.Metadata(), raw.MetadataLocation(),
		func(context.Context) (icebergio.IO, error) { return nil, boom }, c.catalog)
	table, err := NewIcebergTable(broken)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := table.MetadataTable(ctx, "manifests"); !errors.Is(err, boom) {
		t.Fatalf("metadata storage: %v", err)
	}
	snap, err := table.Snapshot(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := snap.Scan(ctx, ScanRequest{}); !errors.Is(err, boom) {
		t.Fatalf("scan storage: %v", err)
	}
	if err := table.Apply(ctx, snap, TableChange{Mode: AppendRows, Rows: []Row{{int64(3), "three"}}}); !errors.Is(err, boom) {
		t.Fatalf("write storage: %v", err)
	}
	if _, err := (&nestedVariantRows{ctx: ctx, table: raw, selection: &SnapshotSelection{}}).liveRowIDs(icebergtable.FileScanTask{}); !IsCode(err, InvalidArgument) {
		t.Fatalf("row lineage selection: %v", err)
	}
	for _, sql := range []string{
		"CREATE TABLE lineage (id INT, label STRING) TBLPROPERTIES ('format-version'='3')",
		"INSERT INTO lineage VALUES (1, 'one')",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	lineage, err := c.catalog.LoadTable(ctx, icebergtable.Identifier{"db", "lineage"})
	if err != nil {
		t.Fatal(err)
	}
	brokenLineage := icebergtable.New(lineage.Identifier(), lineage.Metadata(), lineage.MetadataLocation(),
		func(context.Context) (icebergio.IO, error) { return nil, boom }, c.catalog)
	scan := lineage.Scan()
	tasks, err := scan.PlanFiles(ctx)
	closeTestResource(t, scan)
	if err != nil || len(tasks) == 0 {
		t.Fatalf("plan files: %v", err)
	}
	if _, err := (&nestedVariantRows{ctx: ctx, table: brokenLineage}).liveRowIDs(tasks[0]); !errors.Is(err, boom) {
		t.Fatalf("row lineage storage: %v", err)
	}
	task := tasks[0]
	task.DeleteFiles = []iceberg.DataFile{task.File}
	nested := &nestedVariantRows{ctx: ctx, table: raw, selection: &SnapshotSelection{}, scan: raw.Scan(), tasks: []icebergtable.FileScanTask{task}}
	if _, err := nested.Next(); !IsCode(err, InvalidArgument) || !nested.closed {
		t.Fatalf("nested scan setup: %v, closed %t", err, nested.closed)
	}

	// A stale projection can occur when a caller retains an earlier schema.
	stale := &icebergSnapshot{table: raw, columns: []Column{{Name: "missing", Type: Type{Kind: IntKind}}}}
	if _, err := stale.Scan(ctx, ScanRequest{}); !IsCode(err, InvalidOperation) {
		t.Fatalf("stale projection: %v", err)
	}
	stale.selection = &SnapshotSelection{}
	if _, err := stale.Scan(ctx, ScanRequest{}); !IsCode(err, InvalidArgument) {
		t.Fatalf("invalid selection: %v", err)
	}
	snapshots := raw.Metadata().Snapshots()
	for _, changes := range []bool{false, true} {
		rangeTable := &icebergRangeSnapshot{table: raw, columns: stale.columns, start: snapshots[0].SnapshotID,
			end: snapshots[len(snapshots)-1].SnapshotID, changes: changes}
		if _, err := rangeTable.Scan(ctx, ScanRequest{}); !IsCode(err, InvalidOperation) {
			t.Errorf("stale range projection, changes %t: %v", changes, err)
		}
	}
}

func TestIcebergSchemaConversionFailures(t *testing.T) {
	ctx := context.Background()
	_, raw := newLocalCatalogTable(t)
	geom, err := iceberg.GeometryTypeOf("projjson:missing")
	if err != nil {
		t.Fatal(err)
	}
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "geometry", Type: geom})
	if _, err := rowsToArrow(ctx, schema, nil, nil); err == nil {
		t.Fatal("expected Arrow schema conversion failure")
	}
	meta := &schemaMetadata{Metadata: raw.Metadata(), schema: schema}
	table := &IcebergTable{table: icebergtable.New(raw.Identifier(), meta, raw.MetadataLocation(), nil, nil)}
	if _, err := table.Scan(ctx, ScanRequest{}); !IsCode(err, Unsupported) {
		t.Fatalf("unsupported schema: %v", err)
	}
}

type failedParquetReader struct {
	pqarrow.RecordReader
	err error
}

func (r *failedParquetReader) Next() bool { return false }
func (r *failedParquetReader) Err() error { return r.err }
func (r *failedParquetReader) Release()   {}

type batchParquetReader struct {
	pqarrow.RecordReader
	batches array.RecordReader
}

func (r *batchParquetReader) Next() bool                     { return r.batches.Next() }
func (r *batchParquetReader) RecordBatch() arrow.RecordBatch { return r.batches.RecordBatch() }
func (r *batchParquetReader) Err() error                     { return r.batches.Err() }
func (r *batchParquetReader) Release()                       { r.batches.Release() }

func TestNestedParquetReadFailures(t *testing.T) {
	ctx := context.Background()
	_, raw := newLocalCatalogTable(t)
	boom := errors.New("parquet read failed")
	r := &nestedVariantRows{ctx: ctx, scan: raw.Scan(), reader: &failedParquetReader{err: boom}, row: -1}
	if _, err := r.Next(); !errors.Is(err, boom) || !r.closed {
		t.Fatalf("stream failure: %v, closed %t", err, r.closed)
	}
	for _, tc := range []struct {
		name  string
		typ   arrow.DataType
		value any
		rowID bool
	}{
		{"negative row ID", arrow.PrimitiveTypes.Int64, int64(-1), true},
		{"wrong row ID type", arrow.PrimitiveTypes.Int32, int32(1), true},
		{"unsupported projection", arrow.PrimitiveTypes.Uint64, uint64(1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: tc.typ}}, nil)
			b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
			switch v := tc.value.(type) {
			case int64:
				testType[*array.Int64Builder](t, b.Field(0)).Append(v)
			case int32:
				testType[*array.Int32Builder](t, b.Field(0)).Append(v)
			case uint64:
				testType[*array.Uint64Builder](t, b.Field(0)).Append(v)
			}
			batch := b.NewRecordBatch()
			b.Release()
			batches, err := array.NewRecordReader(schema, []arrow.RecordBatch{batch})
			batch.Release()
			if err != nil {
				t.Fatal(err)
			}
			r := &nestedVariantRows{ctx: ctx, scan: raw.Scan(), reader: &batchParquetReader{batches: batches}, row: -1,
				indexes: []int{0}, columns: []Column{{Name: "value"}}, mapping: []arrowProjection{{index: 0, typ: Type{Kind: LongKind}}}}
			if tc.rowID {
				r.rowID = 0
				r.live = dv.NewRoaringPositionBitmap()
			}
			if _, err := r.Next(); err == nil || isEOF(err) || !r.closed {
				t.Fatalf("read failure: %v, closed %t", err, r.closed)
			}
		})
	}
}

func TestMetadataIteratorFailures(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Uint64}}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	testType[*array.Uint64Builder](t, b.Field(0)).Append(1)
	batch := b.NewRecordBatch()
	b.Release()
	defer batch.Release()
	reader, err := array.NewRecordReader(schema, []arrow.RecordBatch{batch})
	if err != nil {
		t.Fatal(err)
	}
	rows := &metadataRows{ctx: context.Background(), reader: reader, indexes: []int{0}, columns: []Column{{Type: Type{Kind: LongKind}}}}
	if _, err := rows.Next(); !IsCode(err, Unsupported) {
		t.Fatalf("bad column: %v", err)
	}
	if _, err := rows.Next(); !isEOF(err) {
		t.Fatalf("closed reader: %v", err)
	}
}
