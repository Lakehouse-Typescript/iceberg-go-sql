package icebergsql

import (
	"context"
	"io"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	icebergio "github.com/apache/iceberg-go/io"
	icebergtable "github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/table/inspect"
)

type metadataReader func(context.Context, *icebergtable.Table, ...inspect.Option) (array.RecordReader, error)

var metadataReaders = map[string]metadataReader{
	"history":              inspect.History,
	"snapshots":            inspect.Snapshots,
	"refs":                 inspect.Refs,
	"metadata_log_entries": inspect.MetadataLogEntries,
	"manifests":            inspect.Manifests,
	"all_manifests":        inspect.AllManifests,
	"files":                inspect.Files,
	"data_files":           inspect.DataFiles,
	"delete_files":         inspect.DeleteFiles,
	"all_files":            inspect.AllFiles,
	"all_data_files":       inspect.AllDataFiles,
	"all_delete_files":     inspect.AllDeleteFiles,
	"entries":              inspect.Entries,
	"all_entries":          inspect.AllEntries,
	"partitions":           inspect.Partitions,
	"position_deletes":     inspect.PositionDeletes,
}

// MetadataTable returns a read-only view of an Iceberg metadata table.
func (t *IcebergTable) MetadataTable(ctx context.Context, name string) (Table, error) {
	open, ok := metadataReaders[strings.ToLower(name)]
	if !ok {
		return nil, failure(UnknownTable, "unknown Iceberg metadata table %s", name)
	}
	t.mu.RLock()
	base := *t.table
	t.mu.RUnlock()
	reader, err := open(ctx, &base)
	if err != nil {
		return nil, err
	}
	schema, err := icebergtable.ArrowSchemaToIceberg(reader.Schema(), false, nil)
	if err != nil {
		schema, err = icebergtable.ArrowSchemaToIcebergWithFreshIDs(reader.Schema(), false)
	}
	reader.Release()
	if err != nil {
		return nil, err
	}
	columns, err := icebergColumns(schema)
	if err != nil {
		return nil, err
	}
	return &icebergMetadataTable{table: &base, name: strings.ToLower(name), open: open, columns: columns}, nil
}

type icebergMetadataTable struct {
	table   *icebergtable.Table
	name    string
	open    metadataReader
	columns []Column
}

func (t *icebergMetadataTable) Columns() []Column { return copyColumns(t.columns) }

func (t *icebergMetadataTable) Snapshot(ctx context.Context, selection *SnapshotSelection) (Table, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if selection == nil {
		return t, nil
	}
	switch t.name {
	case "manifests", "files", "data_files", "delete_files", "entries", "partitions", "position_deletes":
	default:
		return nil, failure(Unsupported, "metadata table %s does not support time travel", t.name)
	}
	scan, err := selectedScan(t.table, selection)
	if err != nil {
		return nil, err
	}
	snapshot, err := scan.ResolveSnapshot()
	closeErr := scan.Close()
	if err != nil {
		return nil, err
	}
	if closeErr != nil {
		return nil, closeErr
	}
	if snapshot == nil {
		return nil, failure(NotFound, "selected snapshot does not exist")
	}
	// The inspector reads the current snapshot. Build a read-only metadata
	// view with the selected snapshot as its head.
	builder, err := icebergtable.MetadataBuilderFromBase(t.table.Metadata(), t.table.MetadataLocation())
	if err != nil {
		return nil, err
	}
	if err := builder.SetSnapshotRef(icebergtable.MainBranch, snapshot.SnapshotID, icebergtable.BranchRef); err != nil {
		return nil, err
	}
	meta, err := builder.Build()
	if err != nil {
		return nil, err
	}
	base := icebergtable.New(t.table.Identifier(), meta, t.table.MetadataLocation(), func(ctx context.Context) (icebergio.IO, error) {
		return t.table.FS(ctx)
	}, nil)
	copy := *t
	copy.table = base
	return &copy, nil
}

func (t *icebergMetadataTable) Scan(ctx context.Context, req ScanRequest) (RowIterator, error) {
	indexes, err := scanColumns(len(t.columns), req.Columns)
	if err != nil {
		return nil, err
	}
	reader, err := t.open(ctx, t.table)
	if err != nil {
		return nil, err
	}
	return &metadataRows{ctx: ctx, reader: reader, indexes: indexes, columns: t.columns}, nil
}

type metadataRows struct {
	ctx     context.Context
	reader  array.RecordReader
	batch   arrow.RecordBatch
	indexes []int
	columns []Column
	row     int64
}

func (r *metadataRows) Next() (Row, error) {
	if r.reader == nil {
		return nil, io.EOF
	}
	if err := r.ctx.Err(); err != nil {
		_ = r.Close()
		return nil, err
	}
	for r.batch == nil || r.row >= r.batch.NumRows() {
		if !r.reader.Next() {
			err := r.reader.Err()
			_ = r.Close()
			if err != nil {
				return nil, err
			}
			return nil, io.EOF
		}
		r.batch = r.reader.RecordBatch()
		r.row = 0
	}
	out := make(Row, len(r.indexes))
	for i, col := range r.indexes {
		v, err := readArrow(r.batch.Column(col), int(r.row), r.columns[col].Type)
		if err != nil {
			_ = r.Close()
			return nil, err
		}
		out[i] = v
	}
	r.row++
	return out, nil
}

func (r *metadataRows) Close() error {
	if r.reader != nil {
		r.reader.Release()
		r.reader = nil
		r.batch = nil
	}
	return nil
}
