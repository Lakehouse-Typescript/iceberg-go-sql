package icebergsql

import (
	"errors"
	"fmt"
	"iter"
	"math"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	icebergtable "github.com/apache/iceberg-go/table"
)

type rowMutation func(Row) (Row, bool, error)
type finishMutation func(func(Row) error) (int64, error)

func applyTargetMutation(e *execution, w WritableTable, snapshot Table, input *plan, filter *Predicate, transform rowMutation, finish finishMutation) (int64, error) {
	if table, ok := w.(*IcebergTable); ok {
		return table.applyFileMutation(e, snapshot, filter, transform, finish)
	}
	produce := func(emit func(Row) error, _ bool) (int64, error) {
		var changed int64
		err := visitPlanRows(e, input, func(row Row) (bool, error) {
			result, modified, err := transform(row)
			if err != nil {
				return false, err
			}
			if modified {
				changed++
			}
			if result != nil && (modified || filter == nil) {
				return false, emit(result)
			}
			return false, nil
		})
		if err == nil && finish != nil {
			var added int64
			added, err = finish(emit)
			changed += added
		}
		return changed, err
	}
	return applyProducedMutation(e, w, snapshot, filter, produce)
}

func (t *IcebergTable) applyFileMutation(e *execution, expected Table, filter *Predicate, transform rowMutation, finish finishMutation) (int64, error) {
	s, err := t.writeSnapshot(expected)
	if err != nil {
		return 0, err
	}
	t.mu.RLock()
	current := t.table.MetadataLocation() == s.table.MetadataLocation()
	t.mu.RUnlock()
	if !current {
		return 0, failure(Conflict, "table changed since the statement began")
	}
	var candidates map[string]bool
	if filter != nil {
		predicate := icebergMutationFilter(filter, s.columns)
		if predicate == nil {
			return 0, failure(InvalidArgument, "invalid filtered mutation")
		}
		filtered, err := selectedScan(s.table, nil, icebergtable.WithRowFilter(predicate))
		if err != nil {
			return 0, err
		}
		matches, err := filtered.PlanFiles(e.ctx)
		err = errors.Join(err, filtered.Close())
		if err != nil {
			return 0, err
		}
		candidates = make(map[string]bool, len(matches))
		for _, task := range matches {
			if task.File == nil {
				return 0, failure(InvalidOperation, "scan returned a data file without a path")
			}
			candidates[task.File.FilePath()] = true
		}
	}
	// A filtered plan may omit deletes that affect other rows in the same
	// file. Rewrites need the complete delete set for every selected file.
	scan, err := selectedScan(s.table, nil)
	if err != nil {
		return 0, err
	}
	tasks, err := scan.PlanFiles(e.ctx)
	err = errors.Join(err, scan.Close())
	if err != nil {
		return 0, err
	}
	if candidates != nil {
		selected := tasks[:0]
		for _, task := range tasks {
			if task.File != nil && candidates[task.File.FilePath()] {
				selected = append(selected, task)
			}
		}
		tasks = selected
	}
	// PlanFiles normally returns one task per file. Read complete files even
	// when a catalog returns split tasks, and retain every associated delete.
	tasks, err = wholeFileTasks(tasks)
	if err != nil {
		return 0, err
	}
	lineage := s.table.Metadata().FormatVersion() >= 3
	writeSchema := s.schema
	columns := copyColumns(s.columns)
	var writeOpts []icebergtable.WriteRecordOption
	if lineage {
		writeSchema = iceberg.SchemaWithRowLineage(s.schema)
		columns = append(columns,
			Column{Name: iceberg.RowIDColumnName, Type: Type{Kind: LongKind}, Nullable: true},
			Column{Name: iceberg.LastUpdatedSequenceNumberColumnName, Type: Type{Kind: LongKind}, Nullable: true})
		writeOpts = append(writeOpts, icebergtable.WithPreserveRowLineage(writeSchema))
	}
	arrowSchema, err := icebergtable.SchemaToArrowSchemaWithOptions(writeSchema, icebergtable.ArrowSchemaOptions{
		IncludeFieldIDs: true, TableProperties: s.table.Metadata().Properties(),
	})
	if err != nil {
		return 0, err
	}
	var affected []iceberg.DataFile
	produce := func(emit func(Row) error, _ bool) (int64, error) {
		var changed int64
		for _, task := range tasks {
			n, err := s.mutateFile(e, task, lineage, transform, emit)
			if err != nil {
				return changed, err
			}
			if n > 0 {
				affected = append(affected, task.File)
				changed += n
			}
		}
		if finish != nil {
			appendRow := func(row Row) error {
				if lineage {
					row = append(append(Row(nil), row...), nil, nil)
				}
				return emit(row)
			}
			n, err := finish(appendRow)
			return changed + n, err
		}
		return changed, nil
	}
	reader, stats := icebergRowReader(e, arrowSchema, columns, produce)
	defer reader.Release()
	var added []iceberg.DataFile
	for file, err := range icebergtable.WriteRecords(e.ctx, s.table, arrowSchema, ownedRecordBatches(reader), writeOpts...) {
		if err != nil {
			return stats.affected, err
		}
		added = append(added, file)
	}
	if !stats.complete {
		return stats.affected, failure(InvalidOperation, "Iceberg writer did not consume the complete row stream")
	}
	if stats.affected == 0 {
		return 0, nil
	}
	if lineage {
		added, err = reserveFileRowIDs(s.table.Metadata(), added)
		if err != nil {
			return stats.affected, err
		}
	}
	tx := s.table.NewTransaction()
	if err := tx.AssertRefSnapshotID(icebergtable.MainBranch); err != nil {
		return stats.affected, err
	}
	if err := tx.AssertDefaultShape(); err != nil {
		return stats.affected, err
	}
	if err := tx.ReplaceDataFiles(e.ctx, affected, added, nil); err != nil {
		return stats.affected, err
	}
	return stats.affected, t.commitTransaction(e.ctx, s, tx)
}

// WriteRecords takes ownership of each batch while a RecordReader retains
// its current batch until the next call to Next.
func ownedRecordBatches(reader array.RecordReader) iter.Seq2[arrow.RecordBatch, error] {
	return func(yield func(arrow.RecordBatch, error) bool) {
		for batch, err := range array.IterFromReader(reader) {
			if batch != nil {
				batch.Retain()
			}
			if !yield(batch, err) {
				return
			}
		}
	}
}

func wholeFileTasks(tasks []icebergtable.FileScanTask) ([]icebergtable.FileScanTask, error) {
	seen := make(map[string]int, len(tasks))
	out := make([]icebergtable.FileScanTask, 0, len(tasks))
	for _, task := range tasks {
		if task.File == nil || task.File.FilePath() == "" {
			return nil, failure(InvalidOperation, "scan returned a data file without a path")
		}
		path := task.File.FilePath()
		if i, ok := seen[path]; ok {
			out[i].DeleteFiles = mergeDeleteFiles(out[i].DeleteFiles, task.DeleteFiles)
			out[i].EqualityDeleteFiles = mergeDeleteFiles(out[i].EqualityDeleteFiles, task.EqualityDeleteFiles)
			out[i].DeletionVectorFiles = mergeDeleteFiles(out[i].DeletionVectorFiles, task.DeletionVectorFiles)
			continue
		}
		seen[path] = len(out)
		task.Start, task.Length, task.Residual = 0, task.File.FileSizeBytes(), nil
		out = append(out, task)
	}
	return out, nil
}

func mergeDeleteFiles(a, b []iceberg.DataFile) []iceberg.DataFile {
	seen := make(map[string]bool, len(a)+len(b))
	for _, f := range a {
		seen[f.FilePath()] = true
	}
	for _, f := range b {
		if !seen[f.FilePath()] {
			a = append(a, f)
			seen[f.FilePath()] = true
		}
	}
	return a
}

func (s *icebergSnapshot) mutateFile(e *execution, task icebergtable.FileScanTask, lineage bool, transform rowMutation, emit func(Row) error) (changed int64, err error) {
	rows, err := s.mutationFileRows(e, task, lineage)
	if err != nil {
		return 0, err
	}
	rows = &scannedRows{RowIterator: rows, budget: e.budget}
	spool := newMutationSpool(e)
	defer func() { err = errors.Join(err, rows.Close(), spool.close()) }()
	width := len(s.columns)
	for {
		if err := e.ctx.Err(); err != nil {
			return changed, err
		}
		row, err := rows.Next()
		if isEOF(err) {
			return changed, nil
		}
		if err != nil {
			return changed, err
		}
		result, modified, err := transform(row[:width])
		if err != nil {
			return changed, err
		}
		if !modified && changed == 0 {
			if err := spool.add(row); err != nil {
				return changed, err
			}
			continue
		}
		if modified && changed == 0 {
			if err := spool.emit(emit); err != nil {
				return changed, err
			}
		}
		if modified {
			changed++
		}
		if result != nil {
			if lineage {
				result = append(append(Row(nil), result...), row[width:]...)
				if modified {
					result[width+1] = nil
				}
			}
			if err := emit(result); err != nil {
				return changed, err
			}
		}
	}
}

func (s *icebergSnapshot) mutationFileRows(e *execution, task icebergtable.FileScanTask, lineage bool) (RowIterator, error) {
	var opts []icebergtable.ScanOption
	opts = append(opts, icebergtable.WithArrowBatchSize(1024))
	if lineage {
		opts = append(opts, icebergtable.WithRowLineage())
	}
	scan, err := selectedScan(s.table, nil, opts...)
	if err != nil {
		return nil, err
	}
	indexes := make([]int, len(s.columns))
	for i := range indexes {
		indexes[i] = i
	}
	for _, col := range s.columns {
		if nestedVariant(col.Type, false) {
			if task.File.FileFormat() != iceberg.ParquetFile || len(task.File.KeyMetadata()) != 0 {
				return nil, closeOnError(scan, failure(Unsupported, "nested variant scans require unencrypted Parquet files"))
			}
			fs, err := s.table.FS(e.ctx)
			if err != nil {
				return nil, closeOnError(scan, err)
			}
			return &nestedVariantRows{ctx: e.ctx, scan: scan, table: s.table, fs: fs,
				tasks: []icebergtable.FileScanTask{task}, schema: s.schema, columns: s.columns, indexes: indexes, lineage: lineage}, nil
		}
	}
	cols := copyColumns(s.columns)
	if lineage {
		cols = append(cols,
			Column{Name: iceberg.RowIDColumnName, Type: Type{Kind: LongKind}, Nullable: true},
			Column{Name: iceberg.LastUpdatedSequenceNumberColumnName, Type: Type{Kind: LongKind}, Nullable: true})
	}
	schema, records, err := scan.ReadTasks(e.ctx, []icebergtable.FileScanTask{task})
	if err != nil {
		return nil, closeOnError(scan, err)
	}
	mapping := make([]int, len(cols))
	requested := make([]int, len(cols))
	for i, col := range cols {
		idx := schema.FieldIndices(col.Name)
		if len(idx) != 1 {
			return nil, closeOnError(scan, failure(InvalidOperation, "scan omitted column %s", col.Name))
		}
		mapping[i], requested[i] = idx[0], i
	}
	next, stop := iter.Pull2(records)
	return &icebergRows{ctx: e.ctx, scan: scan, next: next, stop: stop, indexes: mapping, requested: requested, columns: cols}, nil
}

func reserveFileRowIDs(meta icebergtable.Metadata, files []iceberg.DataFile) ([]iceberg.DataFile, error) {
	next := meta.NextRowID()
	for i, file := range files {
		if next < 0 || file.Count() < 0 || file.Count() > math.MaxInt64-next {
			return nil, failure(InvalidOperation, "row ID range overflow")
		}
		spec := meta.PartitionSpecByID(int(file.SpecID()))
		if spec == nil {
			return nil, fmt.Errorf("missing partition spec %d", file.SpecID())
		}
		b, err := iceberg.NewDataFileBuilder(*spec, file.ContentType(), file.FilePath(), file.FileFormat(), file.Partition(), nil, nil, file.Count(), file.FileSizeBytes())
		if err != nil {
			return nil, err
		}
		b.ColumnSizes(file.ColumnSizes()).ValueCounts(file.ValueCounts()).NullValueCounts(file.NullValueCounts()).
			NaNValueCounts(file.NaNValueCounts()).LowerBoundValues(file.LowerBoundValues()).UpperBoundValues(file.UpperBoundValues()).
			KeyMetadata(file.KeyMetadata()).SplitOffsets(file.SplitOffsets()).EqualityFieldIDs(file.EqualityFieldIDs()).FirstRowID(next)
		if id := file.SortOrderID(); id != nil {
			b.SortOrderID(*id)
		}
		files[i] = b.Build()
		next += file.Count()
	}
	return files, nil
}
