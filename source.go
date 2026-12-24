package icebergsql

import (
	"context"
	"fmt"
	"io"
	"strings"
	"sync"
)

// RowIterator yields rows until io.EOF. Close releases resources even when a
// caller stops reading early. A row may be reused by the iterator.
type RowIterator interface {
	Next() (Row, error)
	Close() error
}

func closeOnError(closer io.Closer, err error) error {
	_ = closer.Close()
	return err
}

func closeWithError[T any](closer io.Closer, result *T, err *error) {
	if closeErr := closer.Close(); *err == nil && closeErr != nil {
		var zero T
		*result, *err = zero, closeErr
	}
}

func isEOF(err error) bool {
	return err == io.EOF //nolint:errorlint // Only bare EOF signals successful completion.
}

// rowCloser lets an operator close its input before publishing results while
// still releasing it on every error path.
type rowCloser struct {
	rows   RowIterator
	closed bool
	err    error
}

func (c *rowCloser) Close() error {
	if !c.closed {
		c.closed = true
		c.err = c.rows.Close()
	}
	return c.err
}

func closeValueRows(rows RowIterator, value *any, err *error) {
	if closeErr := rows.Close(); *err == nil && closeErr != nil {
		*value, *err = nil, closeErr
	}
}

// ScanRequest selects column indexes in the requested order. A nil Columns
// selects every column. An empty non-nil slice selects no columns. Filter is
// an optional inclusive predicate. The engine always evaluates the SQL filter.
type ScanRequest struct {
	Columns []int
	Filter  *Predicate
}

// Predicate is a conservative storage filter. Column refers to the table schema.
type Predicate struct {
	Op       string
	Column   int
	Value    any
	Children []*Predicate
}

// Table is the read contract for a registered SQL source.
type Table interface {
	Columns() []Column
	Scan(context.Context, ScanRequest) (RowIterator, error)
}

// SnapshotSelection selects one historical view of an Iceberg table.
type SnapshotSelection struct {
	ID         *int64
	AsOfMillis *int64
	Ref        string
}

// SnapshotTable captures a stable view for a statement.
type SnapshotTable interface {
	Snapshot(context.Context, *SnapshotSelection) (Table, error)
}

// SnapshotRangeSelection selects changes after Start through End, inclusive.
// Each endpoint is a snapshot ID or a reference name.
type SnapshotRangeSelection struct {
	Start, End     SnapshotSelection
	Changes        bool
	ComputeUpdates bool
}

// SnapshotRangeTable exposes incremental Iceberg reads.
type SnapshotRangeTable interface {
	SnapshotRange(context.Context, SnapshotRangeSelection) (Table, error)
}

// ChangeMode describes an atomic table change.
type ChangeMode string

const (
	AppendRows        ChangeMode = "append"
	ReplaceRows       ChangeMode = "replace"
	ReplacePartitions ChangeMode = "replace_partitions"
)

// TableChange is applied atomically against the view used to compute it.
type TableChange struct {
	Mode ChangeMode
	Rows []Row
}

// WritableTable applies changes to the expected snapshot. Implementations
// return a conflict if that snapshot has changed in a way that invalidates
// the operation.
type WritableTable interface {
	Table
	Apply(context.Context, Table, TableChange) error
}

type sliceRows struct {
	ctx    context.Context
	rows   []Row
	pos    int
	closed bool
}

func (s *sliceRows) Next() (Row, error) {
	if err := s.ctx.Err(); err != nil {
		return nil, err
	}
	if s.closed || s.pos >= len(s.rows) {
		return nil, io.EOF
	}
	r := s.rows[s.pos]
	s.pos++
	return r, nil
}
func (s *sliceRows) Close() error { s.closed = true; return nil }

type columnSliceKey struct {
	first *Column
	len   int
}

type schemaCloner struct {
	types   map[*Type]*Type
	columns map[columnSliceKey][]Column
}

func (c *schemaCloner) typePointer(t *Type) *Type {
	if t == nil {
		return nil
	}
	if cloned, ok := c.types[t]; ok {
		return cloned
	}
	cloned := new(Type)
	c.types[t] = cloned
	*cloned = c.typ(*t)
	return cloned
}

func (c *schemaCloner) typ(t Type) Type {
	t.Element = c.typePointer(t.Element)
	t.Key = c.typePointer(t.Key)
	t.Value = c.typePointer(t.Value)
	t.Fields = c.copyColumns(t.Fields)
	return t
}

func (c *schemaCloner) copyColumns(columns []Column) []Column {
	if len(columns) == 0 {
		return nil
	}
	key := columnSliceKey{&columns[0], len(columns)}
	if cloned, ok := c.columns[key]; ok {
		return cloned
	}
	cloned := make([]Column, len(columns))
	c.columns[key] = cloned
	for i, column := range columns {
		cloned[i] = column
		cloned[i].Type = c.typ(column.Type)
		cloned[i].Default = copyValue(column.Default)
	}
	return cloned
}

func copyColumns(columns []Column) []Column {
	c := schemaCloner{types: make(map[*Type]*Type), columns: make(map[columnSliceKey][]Column)}
	return c.copyColumns(columns)
}
func copyValue(v any) any {
	switch x := v.(type) {
	case Variant:
		return x.Clone()
	case []byte:
		return append([]byte(nil), x...)
	case Geometry:
		return Geometry(append([]byte(nil), x...))
	case Geography:
		return Geography(append([]byte(nil), x...))
	case []any:
		a := make([]any, len(x))
		for i := range x {
			a[i] = copyValue(x[i])
		}
		return a
	case StructValue:
		a := make(StructValue, len(x))
		for i := range x {
			a[i] = copyValue(x[i])
		}
		return a
	case MapValue:
		a := make(MapValue, len(x))
		for i := range x {
			a[i] = MapEntry{copyValue(x[i].Key), copyValue(x[i].Value)}
		}
		return a
	default:
		return v
	}
}
func copyRow(r Row) Row {
	out := make(Row, len(r))
	for i := range r {
		out[i] = copyValue(r[i])
	}
	return out
}
func copyRows(rows []Row) []Row {
	out := make([]Row, len(rows))
	for i := range rows {
		out[i] = copyRow(rows[i])
	}
	return out
}

func validateColumns(columns []Column) error {
	seen := make(map[string]bool, len(columns))
	for _, c := range columns {
		key := strings.ToLower(c.Name)
		if key == "" || seen[key] {
			return failure(InvalidArgument, "empty or duplicate column name %q", c.Name)
		}
		if c.Type.Kind == "" {
			return failure(InvalidArgument, "column %q has no type", c.Name)
		}
		seen[key] = true
	}
	return nil
}

func validateRows(columns []Column, rows []Row) ([]Row, error) {
	out := make([]Row, len(rows))
	for i, r := range rows {
		if len(r) != len(columns) {
			return nil, failure(InvalidArgument, "row %d has %d values, expected %d", i, len(r), len(columns))
		}
		out[i] = make(Row, len(r))
		for j, v := range r {
			n, err := normalizeValue(v)
			if err == nil {
				n, err = castValue(n, columns[j].Type)
			}
			if err != nil {
				return nil, fmt.Errorf("row %d column %s: %w", i, columns[j].Name, err)
			}
			if n == nil && !columns[j].Nullable {
				return nil, failure(InvalidArgument, "column %s is required", columns[j].Name)
			}
			out[i][j] = copyValue(n)
		}
	}
	return out, nil
}

// MemoryTable is an atomic, versioned in-memory table.
type MemoryTable struct {
	mu      sync.RWMutex
	columns []Column
	rows    []Row
	version uint64
}

func NewMemoryTable(columns []Column, rows []Row) (*MemoryTable, error) {
	if err := validateColumns(columns); err != nil {
		return nil, err
	}
	data, err := validateRows(columns, rows)
	if err != nil {
		return nil, err
	}
	return &MemoryTable{columns: copyColumns(columns), rows: data}, nil
}
func (t *MemoryTable) Columns() []Column { return copyColumns(t.columns) }
func (t *MemoryTable) Snapshot(ctx context.Context, selection *SnapshotSelection) (Table, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if selection != nil {
		return nil, failure(Unsupported, "historical snapshots require an Iceberg table")
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	return &memorySnapshot{owner: t, columns: t.columns, rows: t.rows, version: t.version}, nil
}
func (t *MemoryTable) Scan(ctx context.Context, req ScanRequest) (RowIterator, error) {
	s, err := t.Snapshot(ctx, nil)
	if err != nil {
		return nil, err
	}
	return s.Scan(ctx, req)
}
func (t *MemoryTable) Apply(ctx context.Context, expected Table, change TableChange) error {
	s, ok := expected.(*memorySnapshot)
	if !ok || s.owner != t {
		return failure(Conflict, "table snapshot does not belong to this table")
	}
	data, err := validateRows(t.columns, change.Rows)
	if err != nil {
		return err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.version != t.version {
		return failure(Conflict, "table changed since the statement began")
	}
	switch change.Mode {
	case AppendRows:
		rows := make([]Row, 0, len(t.rows)+len(data))
		rows = append(rows, t.rows...)
		t.rows = append(rows, data...)
	case ReplaceRows:
		t.rows = data
	case ReplacePartitions:
		if len(data) == 0 {
			return nil
		}
		// An in-memory table has a single unpartitioned data set.
		t.rows = data
	default:
		return failure(InvalidOperation, "unknown change mode %q", change.Mode)
	}
	t.version++
	return nil
}

type memorySnapshot struct {
	owner   *MemoryTable
	columns []Column
	rows    []Row
	version uint64
}

func (s *memorySnapshot) Columns() []Column { return copyColumns(s.columns) }
func (s *memorySnapshot) Scan(ctx context.Context, req ScanRequest) (RowIterator, error) {
	cols, err := scanColumns(len(s.columns), req.Columns)
	if err != nil {
		return nil, err
	}
	return &projectRows{ctx: ctx, rows: s.rows, columns: cols}, nil
}

func scanColumns(width int, requested []int) ([]int, error) {
	if requested == nil {
		out := make([]int, width)
		for i := range out {
			out[i] = i
		}
		return out, nil
	}
	for _, i := range requested {
		if i < 0 || i >= width {
			return nil, failure(InvalidArgument, "column index %d out of range", i)
		}
	}
	return requested, nil
}

type projectRows struct {
	ctx     context.Context
	rows    []Row
	columns []int
	pos     int
	closed  bool
}

func (p *projectRows) Next() (Row, error) {
	if err := p.ctx.Err(); err != nil {
		return nil, err
	}
	if p.closed || p.pos >= len(p.rows) {
		return nil, io.EOF
	}
	r := make(Row, len(p.columns))
	for i, c := range p.columns {
		r[i] = copyValue(p.rows[p.pos][c])
	}
	p.pos++
	return r, nil
}
func (p *projectRows) Close() error { p.closed = true; return nil }

func collectRows(it RowIterator) ([]Row, error) {
	var rows []Row
	for {
		r, err := it.Next()
		if isEOF(err) {
			return rows, it.Close()
		}
		if err != nil {
			_ = it.Close()
			return nil, err
		}
		rows = append(rows, copyRow(r))
	}
}
