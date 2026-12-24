package icebergsql

import (
	"errors"
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	icebergtable "github.com/apache/iceberg-go/table"
)

// writeRows produces rows and returns the number affected by the statement.
type writeRows func(emit func(Row) error, stopAtChange bool) (int64, error)

var errWriteStopped = errors.New("write reader stopped")

func visitPlanRows(e *execution, p *plan, visit func(Row) (bool, error)) (err error) {
	rows, err := p.run(e)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := rows.Close(); err == nil {
			err = closeErr
		}
	}()
	for {
		if err := e.ctx.Err(); err != nil {
			return err
		}
		row, err := rows.Next()
		if isEOF(err) {
			return nil
		}
		if err != nil {
			return err
		}
		stop, err := visit(row)
		if err != nil || stop {
			return err
		}
	}
}

func applyProducedRows(e *execution, w WritableTable, snapshot Table, mode ChangeMode, filter *Predicate, force bool, produce writeRows) (int64, error) {
	if table, ok := w.(*IcebergTable); ok {
		return table.applyStream(e, snapshot, mode, filter, force, produce)
	}
	lease := e.lease()
	defer lease.close()
	var rows []Row
	count, err := produce(func(row Row) error {
		if err := lease.add(estimateRow(row)); err != nil {
			return err
		}
		rows = append(rows, copyRow(row))
		return nil
	}, false)
	if err != nil || !force && count == 0 {
		return count, err
	}
	if mode == ReplaceRows {
		err = applyMutation(e.ctx, w, snapshot, filter, rows)
	} else {
		err = w.Apply(e.ctx, snapshot, TableChange{Mode: mode, Rows: rows})
	}
	return count, err
}

func applyProducedMutation(e *execution, w WritableTable, snapshot Table, filter *Predicate, produce writeRows) (int64, error) {
	return applyProducedRows(e, w, snapshot, ReplaceRows, filter, false, produce)
}

func (t *IcebergTable) applyStream(e *execution, expected Table, mode ChangeMode, filter *Predicate, force bool, produce writeRows) (int64, error) {
	s, err := t.writeSnapshot(expected)
	if err != nil {
		return 0, err
	}
	schema, err := icebergtable.SchemaToArrowSchemaWithOptions(s.schema, icebergtable.ArrowSchemaOptions{IncludeFieldIDs: true, TableProperties: s.table.Metadata().Properties()})
	if err != nil {
		return 0, err
	}
	reader, stats := icebergRowReader(e, schema, s.columns, produce)
	defer reader.Release()
	err = t.applyReader(e.ctx, s, mode, filter, reader, func() (bool, error) {
		if !stats.complete {
			return false, failure(InvalidOperation, "Iceberg writer did not consume the complete row stream")
		}
		return force || stats.affected > 0, nil
	})
	return stats.affected, err
}

type writeStats struct {
	affected int64
	complete bool
}

func icebergRowReader(e *execution, schema *arrow.Schema, columns []Column, produce writeRows) (array.RecordReader, *writeStats) {
	stats := &writeStats{}
	reader := array.ReaderFromIter(schema, func(yield func(arrow.RecordBatch, error) bool) {
		builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
		defer builder.Release()
		lease := e.lease()
		defer func() { lease.close() }()
		batchRows := 0
		flush := func() error {
			if batchRows == 0 {
				return nil
			}
			batch := builder.NewRecordBatch()
			if !yield(batch, nil) {
				return errWriteStopped
			}
			lease.close()
			lease = e.lease()
			batchRows = 0
			return nil
		}
		emit := func(row Row) error {
			if err := e.ctx.Err(); err != nil {
				return err
			}
			rows, err := validateRows(columns, []Row{row})
			if err != nil {
				return err
			}
			row = rows[0]
			size := estimateRow(row)
			if batchRows >= 1024 || batchRows > 0 && lease.bytes+size > 1<<20 {
				if err := flush(); err != nil {
					return err
				}
			}
			if err := lease.add(size); err != nil {
				if batchRows == 0 {
					return err
				}
				if err := flush(); err != nil {
					return err
				}
				if err := lease.add(size); err != nil {
					return err
				}
			}
			for i, v := range row {
				if err := appendArrow(builder.Field(i), v, columns[i].Type); err != nil {
					return fmt.Errorf("column %s: %w", columns[i].Name, err)
				}
			}
			batchRows++
			return nil
		}
		var err error
		stats.affected, err = produce(emit, false)
		if err == nil {
			err = flush()
		}
		if err != nil {
			if !errors.Is(err, errWriteStopped) {
				_ = yield(nil, err)
			}
			return
		}
		stats.complete = true
	})
	return reader, stats
}
