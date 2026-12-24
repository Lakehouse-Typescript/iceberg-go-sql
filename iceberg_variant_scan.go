package icebergsql

import (
	"context"
	"fmt"
	"io"
	"math"
	"strconv"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	icebergio "github.com/apache/iceberg-go/io"
	icebergtable "github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/table/dv"
)

// Nested Variant values need a full Parquet reader because iceberg-go's
// projection visitor cannot yet project a Variant inside a list or map.
func (s *icebergSnapshot) scanNestedVariants(ctx context.Context, indexes []int) (RowIterator, error) {
	scan, err := selectedScan(s.table, s.selection)
	if err != nil {
		return nil, err
	}
	tasks, err := scan.PlanFiles(ctx)
	if err != nil {
		return nil, closeOnError(scan, err)
	}
	for _, task := range tasks {
		if task.File == nil || task.File.FileFormat() != iceberg.ParquetFile || task.Start != 0 ||
			len(task.File.KeyMetadata()) != 0 {
			return nil, closeOnError(scan, failure(Unsupported, "nested variant scans require unencrypted Parquet files"))
		}
	}
	fs, err := s.table.FS(ctx)
	if err != nil {
		return nil, closeOnError(scan, err)
	}
	return &nestedVariantRows{ctx: ctx, scan: scan, table: s.table, selection: s.selection, fs: fs, tasks: tasks, schema: s.schema,
		columns: s.columns, indexes: indexes}, nil
}

type nestedVariantRows struct {
	ctx       context.Context
	scan      *icebergtable.Scan
	table     *icebergtable.Table
	selection *SnapshotSelection
	fs        icebergio.IO
	tasks     []icebergtable.FileScanTask
	schema    *iceberg.Schema
	columns   []Column
	indexes   []int
	mapping   []arrowProjection
	reader    pqarrow.RecordReader
	parquet   *file.Reader
	row       int64
	position  int64
	rowID     int
	sequence  int
	lineage   bool
	task      icebergtable.FileScanTask
	live      *dv.RoaringPositionBitmap
	deleted   *dv.RoaringPositionBitmap
	closed    bool
}

func parquetFieldID(f arrow.Field) (int, bool) {
	s, ok := f.Metadata.GetValue(icebergtable.ArrowParquetFieldIDKey)
	if !ok {
		return 0, false
	}
	n, err := strconv.Atoi(s)
	return n, err == nil && n > 0
}

func (r *nestedVariantRows) openNext() error {
	task := r.tasks[0]
	r.tasks = r.tasks[1:]
	r.task = task
	r.live, r.deleted = nil, nil
	if len(task.DeletionVectorFiles) == 1 && len(task.DeleteFiles) == 0 && len(task.EqualityDeleteFiles) == 0 {
		vector := task.DeletionVectorFiles[0]
		if ref := vector.ReferencedDataFile(); ref == nil || *ref != task.File.FilePath() {
			return fmt.Errorf("%w: deletion vector does not reference %s", dv.ErrInvalidDeletionVector, task.File.FilePath())
		}
		var err error
		r.deleted, err = dv.ReadDV(r.ctx, r.fs, vector)
		if err != nil {
			return err
		}
	} else if len(task.DeleteFiles)+len(task.EqualityDeleteFiles)+len(task.DeletionVectorFiles) > 0 {
		var err error
		r.live, err = r.liveRowIDs(task)
		if err != nil {
			return err
		}
	}
	input, err := r.fs.Open(r.ctx, task.File.FilePath())
	if err != nil {
		return err
	}
	pf, err := file.NewParquetReader(input)
	if err != nil {
		return closeOnError(input, err)
	}
	r.parquet = pf
	ar, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		return err
	}
	reader, err := ar.GetRecordReader(r.ctx, nil, nil)
	if err != nil {
		return err
	}
	r.reader = reader
	actual := reader.Schema()
	r.rowID, r.sequence, r.position = -1, -1, 0
	if r.live != nil || r.lineage {
		for i, field := range actual.Fields() {
			if id, ok := parquetFieldID(field); ok {
				switch id {
				case iceberg.RowIDFieldID:
					r.rowID = i
				case iceberg.LastUpdatedSequenceNumberFieldID:
					r.sequence = i
				}
			}
		}
	}
	r.mapping = make([]arrowProjection, len(r.indexes))
	for i, j := range r.indexes {
		project, err := bindArrowProjection(actual.Fields(), r.schema.Field(j), r.columns[j].Type, r.table.Metadata().Properties())
		if err != nil {
			return err
		}
		r.mapping[i] = project
	}
	r.row = -1
	return nil
}

// Iceberg applies position, equality and vector deletes to the projected row
// IDs. A synthetic negative first ID identifies physical positions when a file
// has no materialized row ID.
func (r *nestedVariantRows) liveRowIDs(task icebergtable.FileScanTask) (result *dv.RoaringPositionBitmap, err error) {
	scan, err := selectedScan(r.table, r.selection, icebergtable.WithSelectedFields(iceberg.RowIDColumnName))
	if err != nil {
		return nil, err
	}
	defer closeWithError(scan, &result, &err)
	first := int64(math.MinInt64)
	task.FirstRowID, task.Residual = &first, nil
	schema, records, err := scan.ReadTasks(r.ctx, []icebergtable.FileScanTask{task})
	if err != nil {
		return nil, err
	}
	indices := schema.FieldIndices(iceberg.RowIDColumnName)
	if len(indices) != 1 {
		return nil, failure(InvalidOperation, "scan omitted row lineage")
	}
	live := dv.NewRoaringPositionBitmap()
	for batch, err := range records {
		if err != nil {
			return nil, err
		}
		ids, ok := batch.Column(indices[0]).(*array.Int64)
		if !ok || ids.NullN() != 0 {
			batch.Release()
			return nil, failure(InvalidOperation, "scan returned invalid row lineage")
		}
		for i := 0; i < ids.Len(); i++ {
			live.Set(uint64(ids.Value(i)))
		}
		batch.Release()
	}
	return live, nil
}

func (r *nestedVariantRows) closeFile() error {
	if r.reader != nil {
		r.reader.Release()
		r.reader = nil
	}
	if r.parquet != nil {
		err := r.parquet.Close()
		r.parquet = nil
		return err
	}
	return nil
}

func (r *nestedVariantRows) Next() (Row, error) {
	for !r.closed {
		if err := r.ctx.Err(); err != nil {
			return nil, closeOnError(r, err)
		}
		if r.reader == nil {
			if len(r.tasks) == 0 {
				if err := r.Close(); err != nil {
					return nil, err
				}
				return nil, io.EOF
			}
			if err := r.openNext(); err != nil {
				return nil, closeOnError(r, err)
			}
		}
		if r.row < 0 || r.row+1 >= r.reader.RecordBatch().NumRows() {
			if !r.reader.Next() {
				err := r.reader.Err()
				closeErr := r.closeFile()
				if err == nil {
					err = closeErr
				}
				if err != nil {
					return nil, closeOnError(r, err)
				}
				continue
			}
			r.row = -1
			if r.reader.RecordBatch().NumRows() == 0 {
				continue
			}
		}
		r.row++
		batch := r.reader.RecordBatch()
		position := r.position
		r.position++
		if r.deleted != nil && r.deleted.Contains(uint64(position)) {
			continue
		}
		if r.live != nil {
			id := int64(math.MinInt64) + position
			if r.rowID >= 0 && !batch.Column(r.rowID).IsNull(int(r.row)) {
				ids, ok := batch.Column(r.rowID).(*array.Int64)
				if !ok || ids.Value(int(r.row)) < 0 {
					return nil, closeOnError(r, failure(InvalidOperation, "invalid materialized row ID"))
				}
				id = ids.Value(int(r.row))
			}
			if !r.live.Contains(uint64(id)) {
				continue
			}
		}
		out := make(Row, len(r.indexes))
		for i := range r.mapping {
			project := &r.mapping[i]
			var col arrow.Array
			if project.index >= 0 {
				col = batch.Column(project.index)
			}
			v, err := project.read(col, int(r.row))
			if err != nil {
				return nil, closeOnError(r, fmt.Errorf("column %s: %w", r.columns[r.indexes[i]].Name, err))
			}
			out[i] = v
		}
		if r.lineage {
			id, err := parquetLineageValue(batch, r.rowID, int(r.row), r.task.FirstRowID, position)
			if err != nil {
				return nil, closeOnError(r, err)
			}
			seq, err := parquetLineageValue(batch, r.sequence, int(r.row), r.task.DataSequenceNumber, 0)
			if err != nil {
				return nil, closeOnError(r, err)
			}
			out = append(out, id, seq)
		}
		return out, nil
	}
	return nil, io.EOF
}

func parquetLineageValue(batch arrow.RecordBatch, index, row int, fallback *int64, offset int64) (any, error) {
	if index >= 0 && !batch.Column(index).IsNull(row) {
		values, ok := batch.Column(index).(*array.Int64)
		if !ok || values.Value(row) < 0 {
			return nil, failure(InvalidOperation, "invalid materialized row lineage")
		}
		return values.Value(row), nil
	}
	if fallback == nil {
		return nil, nil
	}
	return *fallback + offset, nil
}

func (r *nestedVariantRows) Close() error {
	if !r.closed {
		r.closed = true
		fileErr := r.closeFile()
		scanErr := r.scan.Close()
		if fileErr != nil {
			return fileErr
		}
		return scanErr
	}
	return nil
}
