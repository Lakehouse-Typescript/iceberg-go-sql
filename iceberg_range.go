package icebergsql

import (
	"context"
	"iter"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	icebergtable "github.com/apache/iceberg-go/table"
)

type icebergRangeSnapshot struct {
	table            *icebergtable.Table
	columns          []Column
	dataWidth        int
	start, end       int64
	changes, updates bool
}

func (s *icebergSnapshot) SnapshotRange(ctx context.Context, selection SnapshotRangeSelection) (result Table, err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	start, err := rangeEndpoint(s.table, selection.Start)
	if err != nil {
		return nil, err
	}
	end, err := rangeEndpoint(s.table, selection.End)
	if err != nil {
		return nil, err
	}
	if s.table.SnapshotByID(end) == nil {
		return nil, failure(NotFound, "ending snapshot %d was not found", end)
	}
	scan := s.table.Scan(icebergtable.WithSnapshotID(end))
	defer closeWithError(scan, &result, &err)
	schema, err := scan.Projection()
	if err != nil {
		return nil, err
	}
	cols, err := icebergColumns(schema)
	if err != nil {
		return nil, err
	}
	dataWidth := len(cols)
	if selection.Changes {
		extra := []Column{
			{Name: icebergtable.ChangelogChangeTypeColumn, Type: Type{Kind: StringKind}},
			{Name: icebergtable.ChangelogCommitSnapshotIDColumn, Type: Type{Kind: LongKind}},
			{Name: icebergtable.ChangelogChangeOrdinalColumn, Type: Type{Kind: LongKind}},
		}
		for _, a := range cols {
			for _, b := range extra {
				if strings.EqualFold(a.Name, b.Name) {
					return nil, failure(InvalidArgument, "column %s is reserved for changelog reads", a.Name)
				}
			}
		}
		cols = append(cols, extra...)
	}
	return &icebergRangeSnapshot{table: s.table, columns: cols, dataWidth: dataWidth, start: start, end: end, changes: selection.Changes, updates: selection.ComputeUpdates}, nil
}

func rangeEndpoint(table *icebergtable.Table, selection SnapshotSelection) (int64, error) {
	if selection.AsOfMillis != nil || (selection.ID != nil) == (selection.Ref != "") {
		return 0, failure(InvalidArgument, "select one snapshot ID or tag for each range endpoint")
	}
	if selection.ID != nil {
		if *selection.ID == 0 {
			return 0, failure(InvalidArgument, "snapshot ID cannot be zero")
		}
		return *selection.ID, nil
	}
	for name, ref := range table.Metadata().Refs() {
		if name == selection.Ref && ref.Type == icebergtable.TagRef {
			return ref.SnapshotID, nil
		}
	}
	return 0, failure(NotFound, "snapshot tag %q was not found", selection.Ref)
}

func (s *icebergRangeSnapshot) Columns() []Column { return copyColumns(s.columns) }

func (s *icebergRangeSnapshot) Scan(ctx context.Context, req ScanRequest) (RowIterator, error) {
	indexes, err := scanColumns(len(s.columns), req.Columns)
	if err != nil {
		return nil, err
	}
	if s.start == s.end {
		return &sliceRows{ctx: ctx}, nil
	}
	var names []string
	seen := make(map[int]bool)
	for _, index := range indexes {
		if index < s.dataWidth && !seen[index] {
			seen[index] = true
			names = append(names, s.columns[index].Name)
		}
	}
	if len(names) == 0 && s.dataWidth > 0 {
		names = append(names, s.columns[0].Name)
	}
	opts := []icebergtable.ScanOption{icebergtable.WithSnapshotID(s.end), icebergtable.WithSelectedFields(names...)}
	var scan *icebergtable.Scan
	var schema *arrow.Schema
	var records iter.Seq2[arrow.RecordBatch, error]
	if s.changes {
		changeScan := s.table.NewIncrementalChangelogScan(opts...).FromSnapshotExclusive(s.start).ToSnapshot(s.end)
		schema, records, err = changeScan.ToNormalizedArrowRecords(ctx, icebergtable.ChangelogNormalizationOptions{ComputeUpdates: s.updates})
	} else {
		appendScan := s.table.NewIncrementalAppendScan(opts...).FromSnapshotExclusive(s.start).ToSnapshot(s.end)
		var tasks []icebergtable.FileScanTask
		tasks, err = appendScan.PlanFiles(ctx)
		if err == nil {
			scan = s.table.Scan(opts...)
			schema, records, err = scan.ReadTasks(ctx, tasks)
		}
	}
	if err != nil {
		if scan != nil {
			return nil, closeOnError(scan, err)
		}
		return nil, err
	}
	mapping := make([]int, len(indexes))
	for i, index := range indexes {
		mapping[i] = -1
		for j, field := range schema.Fields() {
			if field.Name == s.columns[index].Name {
				mapping[i] = j
				break
			}
		}
		if mapping[i] < 0 {
			err := failure(InvalidOperation, "scan omitted column %s", s.columns[index].Name)
			if scan != nil {
				err = closeOnError(scan, err)
			}
			return nil, err
		}
	}
	next, stop := iter.Pull2(records)
	return &icebergRows{ctx: ctx, scan: scan, next: next, stop: stop, indexes: mapping, columns: s.columns, requested: indexes}, nil
}
