package icebergsql

import (
	"context"
	"errors"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	icebergtable "github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/table/inspect"
)

type errorRecordReader struct {
	array.RecordReader
	err error
}

func (r *errorRecordReader) Next() bool { return false }
func (r *errorRecordReader) Err() error { return r.err }

func metadataTestReader(t *testing.T, typ arrow.DataType) array.RecordReader {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{{Name: "x", Type: typ}}, nil)
	b := array.NewBuilder(memory.DefaultAllocator, typ)
	switch x := b.(type) {
	case *array.Int32Builder:
		x.Append(7)
	case *array.Int16Builder:
		x.Append(7)
	default:
		t.Fatalf("unsupported test type %s", typ)
	}
	a := b.NewArray()
	b.Release()
	record := array.NewRecordBatch(schema, []arrow.Array{a}, 1)
	a.Release()
	reader, err := array.NewRecordReader(schema, []arrow.RecordBatch{record})
	record.Release()
	if err != nil {
		t.Fatal(err)
	}
	return reader
}

func TestMetadataReaderLifecycle(t *testing.T) {
	ctx := context.Background()
	cols := []Column{{Name: "x", Type: Type{Kind: IntKind}}}
	r := &metadataRows{ctx: ctx, reader: metadataTestReader(t, arrow.PrimitiveTypes.Int32), indexes: []int{0}, columns: cols}
	row, err := r.Next()
	if err != nil || len(row) != 1 || row[0] != int64(7) {
		t.Fatalf("row: %#v, %v", row, err)
	}
	if _, err := r.Next(); !isEOF(err) {
		t.Fatalf("end: %v", err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	r = &metadataRows{ctx: ctx, reader: metadataTestReader(t, arrow.PrimitiveTypes.Int16), indexes: []int{0}, columns: cols}
	if _, err := r.Next(); !IsCode(err, Unsupported) || r.reader != nil {
		t.Fatalf("unsupported column: %v", err)
	}
	boom := errors.New("metadata read failed")
	r = &metadataRows{ctx: ctx, reader: &errorRecordReader{metadataTestReader(t, arrow.PrimitiveTypes.Int32), boom}}
	if _, err := r.Next(); !errors.Is(err, boom) || r.reader != nil {
		t.Fatalf("reader error: %v", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	r = &metadataRows{ctx: cancelled, reader: metadataTestReader(t, arrow.PrimitiveTypes.Int32)}
	if _, err := r.Next(); !errors.Is(err, context.Canceled) || r.reader != nil {
		t.Fatalf("cancelled: %v", err)
	}
}

func TestMetadataTableErrors(t *testing.T) {
	ctx := context.Background()
	_, raw := newLocalCatalogTable(t)
	table, err := NewIcebergTable(raw)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := table.MetadataTable(ctx, "missing"); !IsCode(err, UnknownTable) {
		t.Fatalf("unknown metadata table: %v", err)
	}
	boom := errors.New("metadata open failed")
	meta := &icebergMetadataTable{
		table: raw, name: "history", columns: []Column{{Name: "x", Type: Type{Kind: IntKind}}},
		open: func(context.Context, *icebergtable.Table, ...inspect.Option) (array.RecordReader, error) {
			return nil, boom
		},
	}
	if _, err := meta.Scan(ctx, ScanRequest{Columns: []int{9}}); !IsCode(err, InvalidArgument) {
		t.Fatalf("projection: %v", err)
	}
	if _, err := meta.Scan(ctx, ScanRequest{}); !errors.Is(err, boom) {
		t.Fatalf("open: %v", err)
	}
	if _, err := meta.Snapshot(ctx, &SnapshotSelection{Ref: "tag"}); !IsCode(err, Unsupported) {
		t.Fatalf("history time travel: %v", err)
	}
	meta.name = "files"
	if _, err := meta.Snapshot(ctx, &SnapshotSelection{}); !IsCode(err, InvalidArgument) {
		t.Fatalf("invalid selection: %v", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := meta.Snapshot(cancelled, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled snapshot: %v", err)
	}
}
