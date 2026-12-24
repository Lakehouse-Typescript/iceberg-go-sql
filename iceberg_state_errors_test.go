package icebergsql

import (
	"context"
	"errors"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	icebergio "github.com/apache/iceberg-go/io"
	icebergtable "github.com/apache/iceberg-go/table"
)

func TestIcebergWriteAndRefreshFailures(t *testing.T) {
	ctx := context.Background()
	c, raw := newLocalCatalogTable(t)
	name := raw.Identifier()
	for _, cause := range []error{icebergtable.ErrCommitFailed, icebergtable.ErrCommitRejected} {
		failed := NewIcebergCatalog(&failingCommitCatalog{TableCatalog: c.catalog, cause: cause})
		table, err := failed.Load(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		target := testType[*IcebergTable](t, table)
		snapshot, err := target.Snapshot(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		err = target.Apply(ctx, snapshot, TableChange{Mode: AppendRows, Rows: []Row{{int64(1), "one"}}})
		if !errors.Is(err, cause) || errors.Is(cause, icebergtable.ErrCommitFailed) && !IsCode(err, Conflict) {
			t.Errorf("commit %v: %v", cause, err)
		}
		if err := target.Apply(ctx, snapshot, TableChange{Mode: "unknown"}); !IsCode(err, InvalidOperation) {
			t.Errorf("unknown write mode: %v", err)
		}
	}
	fs, err := raw.FS(ctx)
	if err != nil {
		t.Fatal(err)
	}
	detached := icebergtable.New(name, raw.Metadata(), raw.MetadataLocation(), func(context.Context) (icebergio.IO, error) { return fs, nil }, nil)
	target, err := NewIcebergTable(detached)
	if err != nil {
		t.Fatal(err)
	}
	if err := target.Refresh(ctx); err == nil {
		t.Fatal("detached table refreshed")
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := target.Snapshot(cancelled, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("snapshot: %v", err)
	}
	cols, err := icebergColumns(raw.Schema())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rowsToArrow(cancelled, raw.Schema(), cols, []Row{{int64(1), "one"}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled conversion: %v", err)
	}
	if _, err := rowsToArrow(ctx, raw.Schema(), cols, []Row{{"bad", "one"}}); !IsCode(err, InvalidCast) {
		t.Fatalf("invalid conversion: %v", err)
	}
}

func TestIcebergRowIteratorFailures(t *testing.T) {
	ctx := context.Background()
	_, raw := newLocalCatalogTable(t)
	boom := errors.New("record stream failed")
	schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Uint64}}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	testType[*array.Uint64Builder](t, b.Field(0)).Append(1)
	batch := b.NewRecordBatch()
	b.Release()
	for _, mode := range []string{"cancel", "stream", "type"} {
		t.Run(mode, func(t *testing.T) {
			scan := raw.Scan()
			cctx, cancel := context.WithCancel(ctx)
			defer cancel()
			stops := 0
			rows := &icebergRows{ctx: cctx, scan: scan, stop: func() { stops++ },
				indexes: []int{0}, requested: []int{0}, columns: []Column{{Type: Type{Kind: LongKind}}},
				next: func() (arrow.RecordBatch, error, bool) {
					if mode == "stream" {
						return nil, boom, false
					}
					batch.Retain()
					return batch, nil, true
				}}
			if mode == "cancel" {
				cancel()
			}
			_, err := rows.Next()
			switch mode {
			case "cancel":
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("cancel: %v", err)
				}
			case "stream":
				if !errors.Is(err, boom) {
					t.Fatalf("stream: %v", err)
				}
			case "type":
				if !IsCode(err, Unsupported) {
					t.Fatalf("type: %v", err)
				}
			}
			if _, err := rows.Next(); !isEOF(err) || stops != 1 {
				t.Fatalf("closed iterator: %v, stops %d", err, stops)
			}
		})
	}
	batch.Release()
}

func TestIcebergRangeValidation(t *testing.T) {
	ctx := context.Background()
	c, raw := newLocalCatalogTable(t)
	s := NewSession()
	if err := s.AttachCatalog("local", c, "db"); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"ALTER TABLE events ADD COLUMN _change_type STRING",
		"INSERT INTO events (id, label) VALUES (1, 'one')",
		"ALTER TABLE events CREATE TAG release",
		"ALTER TABLE events CREATE BRANCH audit",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	raw, err := c.catalog.LoadTable(ctx, raw.Identifier())
	if err != nil {
		t.Fatal(err)
	}
	id := raw.Metadata().CurrentSnapshot().SnapshotID
	zero, missing := int64(0), int64(-1)
	for _, selection := range []SnapshotSelection{
		{}, {ID: &id, Ref: "release"}, {ID: &zero}, {AsOfMillis: &id},
	} {
		if _, err := rangeEndpoint(raw, selection); !IsCode(err, InvalidArgument) {
			t.Errorf("%#v: %v", selection, err)
		}
	}
	if _, err := rangeEndpoint(raw, SnapshotSelection{Ref: "audit"}); !IsCode(err, NotFound) {
		t.Fatalf("branch endpoint: %v", err)
	}
	snapshot := &icebergSnapshot{table: raw}
	for _, tc := range []struct {
		selection SnapshotRangeSelection
		code      ErrorCode
	}{
		{SnapshotRangeSelection{Start: SnapshotSelection{ID: &id}, End: SnapshotSelection{ID: &missing}}, NotFound},
		{SnapshotRangeSelection{Start: SnapshotSelection{ID: &id}, End: SnapshotSelection{ID: &id}, Changes: true}, InvalidArgument},
	} {
		if _, err := snapshot.SnapshotRange(ctx, tc.selection); !IsCode(err, tc.code) {
			t.Errorf("%#v: %v", tc.selection, err)
		}
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := snapshot.SnapshotRange(cancelled, SnapshotRangeSelection{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled range: %v", err)
	}
}

func TestNativeTemporalDefaults(t *testing.T) {
	p := iceberg.PrimitiveTypes
	fields := []iceberg.NestedField{
		{ID: 1, Name: "record", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 2, Name: "day", Type: p.Date, InitialDefault: "2024-01-02"})},
		{ID: 3, Name: "list", Type: iceberg.NewListType(4, iceberg.NewStructType(
			iceberg.NestedField{ID: 5, Name: "time", Type: p.Time, WriteDefault: "12:30:00"}), false)},
		{ID: 6, Name: "map", Type: iceberg.NewMapType(7, p.String, 8, iceberg.NewStructType(
			iceberg.NestedField{ID: 9, Name: "timestamp", Type: p.Timestamp, InitialDefault: "2024-01-02 00:00:00"}), false)},
	}
	got, changed, err := nativeScanFields(fields)
	if err != nil || !changed || len(got) != 3 {
		t.Fatalf("defaults: %#v, %t, %v", got, changed, err)
	}
	bad := []iceberg.NestedField{{ID: 1, Name: "day", Type: p.Date, InitialDefault: "bad"}}
	if _, _, err := nativeScanFields(bad); err == nil {
		t.Fatal("invalid temporal default accepted")
	}
	if _, _, err := nativeScanType(iceberg.NewMapType(1, iceberg.NewStructType(bad...), 2, p.String, false)); err == nil {
		t.Fatal("invalid nested default accepted")
	}
}
