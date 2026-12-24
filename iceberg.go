package icebergsql

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"iter"
	"math"
	"reflect"
	"slices"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	icebergcatalog "github.com/apache/iceberg-go/catalog"
	icebergtable "github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
)

// IcebergTable connects an iceberg-go table to the SQL engine.
type IcebergTable struct {
	mu      sync.RWMutex
	table   *icebergtable.Table
	columns []Column
}

func NewIcebergTable(t *icebergtable.Table) (*IcebergTable, error) {
	if t == nil || t.Schema() == nil {
		return nil, failure(InvalidArgument, "an Iceberg table with a schema is required")
	}
	cols, err := icebergColumns(t.Schema())
	if err != nil {
		return nil, err
	}
	copy := *t
	return &IcebergTable{table: &copy, columns: cols}, nil
}

func (t *IcebergTable) Columns() []Column {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return copyColumns(t.columns)
}

// Refresh loads the latest table metadata from its catalog.
func (t *IcebergTable) Refresh(ctx context.Context) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	fresh := *t.table
	if err := fresh.Refresh(ctx); err != nil {
		return err
	}
	cols, err := icebergColumns(fresh.Schema())
	if err != nil {
		return err
	}
	t.table, t.columns = &fresh, cols
	return nil
}

func (t *IcebergTable) Snapshot(ctx context.Context, selection *SnapshotSelection) (result Table, err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	t.mu.RLock()
	base := t.table
	t.mu.RUnlock()
	scan, err := selectedScan(base, selection)
	if err != nil {
		return nil, err
	}
	defer closeWithError(scan, &result, &err)
	schema, err := scan.Projection()
	if err != nil {
		return nil, err
	}
	if selection != nil {
		snapshot, err := scan.ResolveSnapshot()
		if err != nil {
			return nil, err
		}
		if snapshot == nil {
			return nil, failure(NotFound, "selected snapshot does not exist")
		}
	}
	cols, err := icebergColumns(schema)
	if err != nil {
		return nil, err
	}
	if err := validateSpatialProperties(schema, base.Metadata().Properties()); err != nil {
		return nil, err
	}
	return &icebergSnapshot{owner: t, table: base, selection: selection, schema: schema, columns: cols}, nil
}
func (t *IcebergTable) Scan(ctx context.Context, req ScanRequest) (RowIterator, error) {
	s, err := t.Snapshot(ctx, nil)
	if err != nil {
		return nil, err
	}
	return s.Scan(ctx, req)
}

type icebergSnapshot struct {
	owner     *IcebergTable
	table     *icebergtable.Table
	selection *SnapshotSelection
	schema    *iceberg.Schema
	columns   []Column
}

func (s *icebergSnapshot) Columns() []Column { return copyColumns(s.columns) }

func nestedVariant(t Type, nested bool) bool {
	switch t.Kind {
	case VariantKind:
		return nested
	case ArrayKind:
		return t.Element != nil && nestedVariant(*t.Element, true)
	case MapKind:
		return t.Key != nil && nestedVariant(*t.Key, true) || t.Value != nil && nestedVariant(*t.Value, true)
	case StructKind:
		for _, f := range t.Fields {
			if nestedVariant(f.Type, nested) {
				return true
			}
		}
	}
	return false
}

func selectedScan(t *icebergtable.Table, sel *SnapshotSelection, opts ...icebergtable.ScanOption) (*icebergtable.Scan, error) {
	var err error
	t, err = tableForNativeDefaults(t)
	if err != nil {
		return nil, err
	}
	if sel != nil {
		count := 0
		if sel.ID != nil {
			count++
			if *sel.ID == 0 {
				return nil, failure(InvalidArgument, "snapshot ID cannot be zero")
			}
			opts = append(opts, icebergtable.WithSnapshotID(*sel.ID))
		}
		if sel.AsOfMillis != nil {
			count++
			opts = append(opts, icebergtable.WithSnapshotAsOf(*sel.AsOfMillis))
		}
		if sel.Ref != "" {
			count++
		}
		if count != 1 {
			return nil, failure(InvalidArgument, "select exactly one snapshot")
		}
	}
	scan := t.Scan(opts...)
	if sel != nil && sel.Ref != "" {
		ref, err := scan.UseRef(sel.Ref)
		if err != nil {
			return nil, closeOnError(scan, err)
		}
		if err := scan.Close(); err != nil {
			return nil, closeOnError(ref, err)
		}
		scan = ref
	}
	return scan, nil
}

func (s *icebergSnapshot) Scan(ctx context.Context, req ScanRequest) (RowIterator, error) {
	indexes, err := scanColumns(len(s.columns), req.Columns)
	if err != nil {
		return nil, err
	}
	for _, j := range indexes {
		if nestedVariant(s.columns[j].Type, false) {
			return s.scanNestedVariants(ctx, indexes)
		}
	}
	names := make([]string, len(indexes))
	for i, j := range indexes {
		names[i] = s.columns[j].Name
	}
	// An Iceberg scan with no selected fields means all fields. Read one
	// physical column to preserve the row count for COUNT(*) and constants.
	if len(names) == 0 && len(s.columns) > 0 {
		names = []string{s.columns[0].Name}
	}
	if len(names) == len(s.columns) {
		names = []string{"*"}
	}
	opts := []icebergtable.ScanOption{icebergtable.WithSelectedFields(names...)}
	if f := icebergFilter(req.Filter, s.columns); f != nil {
		opts = append(opts, icebergtable.WithRowFilter(f))
	}
	scan, err := selectedScan(s.table, s.selection, opts...)
	if err != nil {
		return nil, err
	}
	schema, records, err := scan.ToArrowRecords(ctx)
	if err != nil {
		return nil, closeOnError(scan, err)
	}
	mapping := make([]int, len(indexes))
	for i, j := range indexes {
		found := -1
		for k, f := range schema.Fields() {
			if f.Name == s.columns[j].Name {
				found = k
				break
			}
		}
		if found < 0 {
			return nil, closeOnError(scan, failure(InvalidOperation, "scan omitted column %s", s.columns[j].Name))
		}
		mapping[i] = found
	}
	next, stop := iter.Pull2(records)
	return &icebergRows{ctx: ctx, scan: scan, next: next, stop: stop, indexes: mapping, columns: s.columns, requested: indexes}, nil
}

type icebergRows struct {
	ctx                context.Context
	scan               *icebergtable.Scan
	next               func() (arrow.RecordBatch, error, bool)
	stop               func()
	batch              arrow.RecordBatch
	row                int64
	indexes, requested []int
	columns            []Column
	closed             bool
}

func (r *icebergRows) Next() (Row, error) {
	if r.closed {
		return nil, io.EOF
	}
	if err := r.ctx.Err(); err != nil {
		return nil, closeOnError(r, err)
	}
	for r.batch == nil || r.row >= r.batch.NumRows() {
		if r.batch != nil {
			r.batch.Release()
			r.batch = nil
		}
		batch, err, ok := r.next()
		if err != nil {
			return nil, closeOnError(r, err)
		}
		if !ok {
			if err := r.Close(); err != nil {
				return nil, err
			}
			return nil, io.EOF
		}
		r.batch, r.row = batch, 0
	}
	out := make(Row, len(r.indexes))
	for i, j := range r.indexes {
		v, err := readArrow(r.batch.Column(j), int(r.row), r.columns[r.requested[i]].Type)
		if err != nil {
			return nil, closeOnError(r, err)
		}
		out[i] = v
	}
	r.row++
	return out, nil
}
func (r *icebergRows) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	if r.batch != nil {
		r.batch.Release()
		r.batch = nil
	}
	r.stop()
	return r.scan.Close()
}

func icebergColumns(s *iceberg.Schema) ([]Column, error) {
	fields := s.Fields()
	out := make([]Column, len(fields))
	for i, f := range fields {
		t, err := icebergType(f.Type)
		if err != nil {
			return nil, fmt.Errorf("column %s: %w", f.Name, err)
		}
		out[i] = Column{Name: f.Name, Type: t, Nullable: !f.Required}
		if f.WriteDefault != nil {
			v, err := icebergValue(f.WriteDefault, t)
			if err != nil {
				return nil, fmt.Errorf("default for %s: %w", f.Name, err)
			}
			out[i].HasDefault, out[i].Default = true, v
		}
	}
	return out, nil
}

func icebergType(t iceberg.Type) (Type, error) {
	switch x := t.(type) {
	case iceberg.BooleanType:
		return Type{Kind: BooleanKind}, nil
	case iceberg.Int32Type:
		return Type{Kind: IntKind}, nil
	case iceberg.Int64Type:
		return Type{Kind: LongKind}, nil
	case iceberg.Float32Type:
		return Type{Kind: FloatKind}, nil
	case iceberg.Float64Type:
		return Type{Kind: DoubleKind}, nil
	case iceberg.StringType:
		return Type{Kind: StringKind}, nil
	case iceberg.BinaryType:
		return Type{Kind: BinaryKind}, nil
	case iceberg.FixedType:
		return Type{Kind: BinaryKind, Length: x.Len()}, nil
	case iceberg.DecimalType:
		return Type{Kind: DecimalKind, Precision: x.Precision(), Scale: x.Scale()}, nil
	case iceberg.DateType:
		return Type{Kind: DateKind}, nil
	case iceberg.TimeType:
		return Type{Kind: TimeKind}, nil
	case iceberg.TimestampType:
		return Type{Kind: TimestampKind}, nil
	case iceberg.TimestampTzType:
		return Type{Kind: TimestampTZKind}, nil
	case iceberg.TimestampNsType:
		return Type{Kind: TimestampNSKind}, nil
	case iceberg.TimestampTzNsType:
		return Type{Kind: TimestampTZNSKind}, nil
	case iceberg.UUIDType:
		return Type{Kind: UUIDKind}, nil
	case iceberg.VariantType:
		return Type{Kind: VariantKind}, nil
	case iceberg.GeometryType:
		return spatialType(GeometryKind, x.CRS(), ""), nil
	case iceberg.GeographyType:
		return spatialType(GeographyKind, x.CRS(), x.Algorithm()), nil
	case iceberg.UnknownType:
		return Type{Kind: NullKind}, nil
	case *iceberg.ListType:
		elem, err := icebergType(x.ElementField().Type)
		return Type{Kind: ArrayKind, Element: &elem}, err
	case *iceberg.MapType:
		key, err := icebergType(x.KeyField().Type)
		if err != nil {
			return Type{}, err
		}
		val, err := icebergType(x.ValueField().Type)
		return Type{Kind: MapKind, Key: &key, Value: &val}, err
	case *iceberg.StructType:
		fields := x.Fields()
		cols := make([]Column, len(fields))
		for i, f := range fields {
			typ, err := icebergType(f.Type)
			if err != nil {
				return Type{}, err
			}
			cols[i] = Column{Name: f.Name, Type: typ, Nullable: !f.Required}
			if f.WriteDefault != nil {
				v, err := icebergValue(f.WriteDefault, typ)
				if err != nil {
					return Type{}, fmt.Errorf("default for %s: %w", f.Name, err)
				}
				cols[i].HasDefault, cols[i].Default = true, v
			}
		}
		return Type{Kind: StructKind, Fields: cols}, nil
	default:
		return Type{}, failure(Unsupported, "Iceberg type %s is unsupported", t)
	}
}

func icebergIdentifierIDs(schema *iceberg.Schema) ([]int, error) {
	if schema == nil {
		return nil, failure(InvalidArgument, "an Iceberg schema is required")
	}
	if current, ok := any(schema).(interface{ IdentifierFieldIDs() []int }); ok {
		return slices.Clone(current.IdentifierFieldIDs()), nil
	}
	// The released API exposes the IDs as a field. Newer versions expose
	// an accessor so callers cannot mutate the schema's identifiers.
	field := reflect.ValueOf(schema).Elem().FieldByName("IdentifierFieldIDs")
	if field.IsValid() && field.CanInterface() {
		if ids, ok := field.Interface().([]int); ok {
			return slices.Clone(ids), nil
		}
	}
	return nil, failure(Unsupported, "Iceberg schema identifier API is unsupported")
}

func icebergValue(v any, t Type) (any, error) {
	if l, ok := v.(iceberg.Literal); ok {
		v = l.Any()
	}
	if s, ok := v.(string); ok {
		switch t.Kind {
		case BinaryKind:
			b, err := hex.DecodeString(s)
			if err != nil {
				return nil, failure(InvalidCast, "invalid binary default")
			}
			return b, nil
		case TimeKind:
			clock, err := time.Parse("15:04:05.999999", s)
			if err != nil {
				return nil, failure(InvalidCast, "invalid time default")
			}
			return Time(int64(clock.Hour())*microsPerHour + int64(clock.Minute())*microsPerMinute +
				int64(clock.Second())*microsPerSecond + int64(clock.Nanosecond()/1000)), nil
		}
	}
	switch x := v.(type) {
	case iceberg.Date:
		return Date(x), nil
	case iceberg.Time:
		return Time(x), nil
	case iceberg.Timestamp:
		if t.Kind == TimestampTZKind {
			return TimestampTZ(x), nil
		}
		return Timestamp(x), nil
	case iceberg.TimestampNano:
		if t.Kind == TimestampTZNSKind {
			return TimestampTZNS(x), nil
		}
		return TimestampNS(x), nil
	case iceberg.Decimal:
		return decimalFrom(x.Val.BigInt(), x.Scale), nil
	case uuid.UUID:
		return x.String(), nil
	}
	n, err := normalizeValue(v)
	if err != nil {
		return nil, err
	}
	return castValue(n, t)
}

func icebergFilter(p *Predicate, cols []Column) iceberg.BooleanExpression {
	if p == nil {
		return nil
	}
	if p.Op == "AND" || p.Op == "OR" {
		var parts []iceberg.BooleanExpression
		for _, c := range p.Children {
			x := icebergFilter(c, cols)
			if x == nil {
				if p.Op == "OR" {
					return nil
				}
				continue
			}
			parts = append(parts, x)
		}
		if len(parts) == 0 {
			return nil
		}
		if len(parts) == 1 {
			return parts[0]
		}
		if p.Op == "AND" {
			return iceberg.NewAnd(parts[0], parts[1], parts[2:]...)
		}
		return iceberg.NewOr(parts[0], parts[1], parts[2:]...)
	}
	if p.Column < 0 || p.Column >= len(cols) {
		return nil
	}
	ref := iceberg.Reference(cols[p.Column].Name)
	if p.Op == "IS NULL" {
		return iceberg.IsNull(ref)
	}
	if p.Op == "IS NOT NULL" {
		return iceberg.NotNull(ref)
	}
	op, ok := map[string]iceberg.Operation{"=": iceberg.OpEQ, "<=>": iceberg.OpEQ, "<>": iceberg.OpNEQ, "!=": iceberg.OpNEQ,
		"<": iceberg.OpLT, "<=": iceberg.OpLTEQ, ">": iceberg.OpGT, ">=": iceberg.OpGTEQ}[p.Op]
	if !ok {
		return nil
	}
	var lit iceberg.Literal
	switch v := p.Value.(type) {
	case bool:
		lit = iceberg.NewLiteral(v)
	case int64:
		if cols[p.Column].Type.Kind == IntKind {
			lit = iceberg.NewLiteral(int32(v))
		} else {
			lit = iceberg.NewLiteral(v)
		}
	case float64:
		if math.IsNaN(v) {
			return nil
		}
		if cols[p.Column].Type.Kind == FloatKind {
			lit = iceberg.NewLiteral(float32(v))
		} else {
			lit = iceberg.NewLiteral(v)
		}
	case string:
		if cols[p.Column].Type.Kind == UUIDKind {
			id, err := uuid.Parse(v)
			if err != nil {
				return nil
			}
			lit = iceberg.NewLiteral(id)
		} else {
			lit = iceberg.NewLiteral(v)
		}
	case []byte:
		lit = iceberg.NewLiteral(v)
	case Date:
		lit = iceberg.NewLiteral(iceberg.Date(v))
	case Time:
		lit = iceberg.NewLiteral(iceberg.Time(v))
	case Timestamp:
		lit = iceberg.NewLiteral(iceberg.Timestamp(v))
	case TimestampTZ:
		lit = iceberg.NewLiteral(iceberg.Timestamp(v))
	case TimestampNS:
		lit = iceberg.NewLiteral(iceberg.TimestampNano(v))
	case TimestampTZNS:
		lit = iceberg.NewLiteral(iceberg.TimestampNano(v))
	case Decimal:
		lit = iceberg.NewLiteral(iceberg.Decimal{Val: decimal128.FromBigInt(v.Unscaled()), Scale: v.Scale()})
	default:
		return nil
	}
	return iceberg.LiteralPredicate(op, ref, lit)
}

func (t *IcebergTable) Apply(ctx context.Context, expected Table, change TableChange) error {
	return t.apply(ctx, expected, change, nil)
}

func (t *IcebergTable) apply(ctx context.Context, expected Table, change TableChange, filter *Predicate) error {
	s, err := t.writeSnapshot(expected)
	if err != nil {
		return err
	}
	rows, err := validateRows(s.columns, change.Rows)
	if err != nil {
		return err
	}
	if change.Mode == ReplacePartitions && len(rows) == 0 {
		t.mu.RLock()
		defer t.mu.RUnlock()
		if t.table.MetadataLocation() != s.table.MetadataLocation() {
			return failure(Conflict, "table changed since the statement began")
		}
		return nil
	}
	reader, err := rowsToArrow(ctx, s.schema, s.columns, rows, s.table.Metadata().Properties())
	if err != nil {
		return err
	}
	defer reader.Release()
	return t.applyReader(ctx, s, change.Mode, filter, reader, nil)
}

func (t *IcebergTable) writeSnapshot(expected Table) (*icebergSnapshot, error) {
	s, ok := expected.(*icebergSnapshot)
	if !ok || s == nil || s.owner != t || s.selection != nil {
		return nil, failure(Conflict, "write requires the current table snapshot")
	}
	return s, nil
}

func (t *IcebergTable) applyReader(ctx context.Context, s *icebergSnapshot, mode ChangeMode, filter *Predicate, reader array.RecordReader, ready func() (bool, error)) error {
	t.mu.RLock()
	current := t.table.MetadataLocation() == s.table.MetadataLocation()
	t.mu.RUnlock()
	if !current {
		return failure(Conflict, "table changed since the statement began")
	}
	tx := s.table.NewTransaction()
	if err := tx.AssertRefSnapshotID(icebergtable.MainBranch); err != nil {
		return err
	}
	if err := tx.AssertDefaultShape(); err != nil {
		return err
	}
	var err error
	switch mode {
	case AppendRows:
		err = tx.Append(ctx, reader, nil)
	case ReplaceRows:
		if filter == nil {
			err = tx.Overwrite(ctx, reader, nil)
		} else {
			predicate := icebergMutationFilter(filter, s.columns)
			if predicate == nil {
				return failure(InvalidArgument, "invalid filtered mutation")
			}
			err = tx.Overwrite(ctx, reader, nil, icebergtable.WithOverwriteFilter(predicate))
		}
	case ReplacePartitions:
		err = tx.DynamicPartitionOverwrite(ctx, reader, nil)
	default:
		return failure(InvalidOperation, "unknown change mode %s", mode)
	}
	if err != nil {
		return err
	}
	if ready != nil {
		commit, err := ready()
		if err != nil || !commit {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return t.commitTransaction(ctx, s, tx)
}

func (t *IcebergTable) commitTransaction(ctx context.Context, s *icebergSnapshot, tx *icebergtable.Transaction) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// Row producers can call back into the table while data files are written.
	// Recheck the snapshot under the lock immediately before committing.
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.table.MetadataLocation() != s.table.MetadataLocation() {
		return failure(Conflict, "table changed since the statement began")
	}
	fresh, err := tx.Commit(ctx)
	if errors.Is(err, icebergtable.ErrCommitFailed) {
		return &Error{Code: Conflict, Message: "table changed since the statement began", Cause: err}
	}
	if err != nil {
		return err
	}
	cols, err := icebergColumns(fresh.Schema())
	if err != nil {
		return err
	}
	t.table, t.columns = fresh, cols
	return nil
}

// IcebergCatalog adapts an iceberg-go catalog.
type IcebergCatalog struct {
	catalog icebergcatalog.TableCatalog
	stage   CreateTableAsStager
}

func NewIcebergCatalog(c icebergcatalog.TableCatalog, options ...IcebergCatalogOption) *IcebergCatalog {
	cat := &IcebergCatalog{catalog: c}
	for _, option := range options {
		option(cat)
	}
	return cat
}
func (c *IcebergCatalog) Load(ctx context.Context, name []string) (Table, error) {
	if c == nil || c.catalog == nil {
		return nil, failure(InvalidArgument, "Iceberg catalog is required")
	}
	t, err := c.catalog.LoadTable(ctx, icebergtable.Identifier(name))
	if err != nil {
		if errors.Is(err, icebergcatalog.ErrNoSuchTable) {
			if views, ok := icebergCapability[icebergcatalog.ViewCatalog](c.catalog); ok {
				v, viewErr := views.LoadView(ctx, icebergtable.Identifier(name))
				if viewErr == nil {
					return icebergSQLView(v)
				}
				if !errors.Is(viewErr, icebergcatalog.ErrNoSuchView) && !errors.Is(viewErr, iceberg.ErrNotImplemented) {
					return nil, catalogError(viewErr)
				}
			}
		}
		return nil, catalogError(err)
	}
	return NewIcebergTable(t)
}

func rowsToArrow(ctx context.Context, schema *iceberg.Schema, cols []Column, rows []Row, properties ...iceberg.Properties) (array.RecordReader, error) {
	var props iceberg.Properties
	if len(properties) > 0 {
		props = properties[0]
	}
	arrowSchema, err := icebergtable.SchemaToArrowSchemaWithOptions(schema, icebergtable.ArrowSchemaOptions{IncludeFieldIDs: true, TableProperties: props})
	if err != nil {
		return nil, err
	}
	var records []arrow.RecordBatch
	defer func() {
		for _, r := range records {
			r.Release()
		}
	}()
	for start := 0; start < len(rows); start += 1024 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		end := min(start+1024, len(rows))
		builder := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
		for _, row := range rows[start:end] {
			for i, v := range row {
				if err = appendArrow(builder.Field(i), v, cols[i].Type); err != nil {
					builder.Release()
					return nil, fmt.Errorf("column %s: %w", cols[i].Name, err)
				}
			}
		}
		records = append(records, builder.NewRecordBatch())
		builder.Release()
	}
	return array.NewRecordReader(arrowSchema, records)
}
