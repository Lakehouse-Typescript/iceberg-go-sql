package icebergsql

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/apache/iceberg-go"
	icebergcatalog "github.com/apache/iceberg-go/catalog"
	icebergtable "github.com/apache/iceberg-go/table"
)

func validateIcebergSchemaVersion(schema *iceberg.Schema, version int) error {
	if version >= 3 {
		return nil
	}
	var visit func(iceberg.NestedField) error
	visit = func(field iceberg.NestedField) error {
		switch typ := field.Type.(type) {
		case iceberg.VariantType, iceberg.GeometryType, iceberg.GeographyType, iceberg.TimestampNsType, iceberg.TimestampTzNsType:
			return failure(InvalidArgument, "column %s requires Iceberg format version 3", field.Name)
		case iceberg.NestedType:
			for _, child := range typ.Fields() {
				if err := visit(child); err != nil {
					return err
				}
			}
		}
		return nil
	}
	for _, field := range schema.Fields() {
		if err := visit(field); err != nil {
			return err
		}
	}
	return nil
}

func validateIcebergDefinition(schema *iceberg.Schema, props map[string]string) error {
	version := icebergtable.DefaultFormatVersion
	if raw, ok := props[icebergtable.PropertyFormatVersion]; ok {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 3 {
			return fmt.Errorf("%w: %s", iceberg.ErrInvalidFormatVersion, raw)
		}
		version = n
	}
	if err := validateIcebergSchemaVersion(schema, version); err != nil {
		return err
	}
	return validateSpatialProperties(schema, iceberg.Properties(props))
}

func catalogError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, iceberg.ErrNotImplemented):
		return &Error{Code: Unsupported, Message: err.Error(), Cause: err}
	case errors.Is(err, icebergcatalog.ErrTableAlreadyExists), errors.Is(err, icebergcatalog.ErrNamespaceAlreadyExists), errors.Is(err, icebergcatalog.ErrViewAlreadyExists):
		return &Error{Code: AlreadyExists, Message: err.Error(), Cause: err}
	case errors.Is(err, icebergcatalog.ErrNoSuchTable), errors.Is(err, icebergcatalog.ErrNoSuchNamespace), errors.Is(err, icebergcatalog.ErrNoSuchView):
		return &Error{Code: NotFound, Message: err.Error(), Cause: err}
	default:
		return err
	}
}

func nextFieldID(id *int) int {
	n := *id
	*id = n + 1
	return n
}

func icebergFieldType(t Type, id *int) (iceberg.Type, error) {
	switch t.Kind {
	case BooleanKind:
		return iceberg.BooleanType{}, nil
	case IntKind:
		return iceberg.Int32Type{}, nil
	case LongKind:
		return iceberg.Int64Type{}, nil
	case FloatKind:
		return iceberg.Float32Type{}, nil
	case DoubleKind:
		return iceberg.Float64Type{}, nil
	case StringKind:
		return iceberg.StringType{}, nil
	case BinaryKind:
		if t.Length > 0 {
			return iceberg.FixedTypeOf(t.Length)
		}
		return iceberg.BinaryType{}, nil
	case DecimalKind:
		return iceberg.DecimalTypeOf(t.Precision, t.Scale)
	case DateKind:
		return iceberg.DateType{}, nil
	case TimeKind:
		return iceberg.TimeType{}, nil
	case TimestampKind:
		return iceberg.TimestampType{}, nil
	case TimestampTZKind:
		return iceberg.TimestampTzType{}, nil
	case TimestampNSKind:
		return iceberg.TimestampNsType{}, nil
	case TimestampTZNSKind:
		return iceberg.TimestampTzNsType{}, nil
	case UUIDKind:
		return iceberg.UUIDType{}, nil
	case VariantKind:
		return iceberg.VariantType{}, nil
	case GeometryKind, GeographyKind:
		crs, algorithm := spatialParameters(t)
		if t.Kind == GeometryKind {
			return iceberg.GeometryTypeOf(crs)
		}
		return iceberg.GeographyTypeOf(crs, algorithm)
	case ArrayKind:
		if t.Element == nil {
			break
		}
		elementID := nextFieldID(id)
		elem, err := icebergFieldType(*t.Element, id)
		if err != nil {
			return nil, err
		}
		return iceberg.NewListType(elementID, elem, false), nil
	case MapKind:
		if t.Key == nil || t.Value == nil {
			break
		}
		keyID, valueID := nextFieldID(id), nextFieldID(id)
		key, err := icebergFieldType(*t.Key, id)
		if err != nil {
			return nil, err
		}
		value, err := icebergFieldType(*t.Value, id)
		if err != nil {
			return nil, err
		}
		return iceberg.NewMapType(keyID, key, valueID, value, false), nil
	case StructKind:
		fields, err := icebergFields(t.Fields, id)
		if err != nil {
			return nil, err
		}
		return iceberg.NewStructType(fields...), nil
	}
	return nil, failure(Unsupported, "cannot store SQL type %s in Iceberg", t)
}

func icebergFields(cols []Column, id *int) ([]iceberg.NestedField, error) {
	if err := validateColumns(cols); err != nil {
		return nil, err
	}
	fields := make([]iceberg.NestedField, len(cols))
	for i, col := range cols {
		fieldID := nextFieldID(id)
		typ, err := icebergFieldType(col.Type, id)
		if err != nil {
			return nil, fmt.Errorf("column %s: %w", col.Name, err)
		}
		fields[i] = iceberg.NestedField{ID: fieldID, Name: col.Name, Type: typ, Required: !col.Nullable}
		if col.HasDefault {
			lit, err := icebergDefault(col.Default, col.Type, typ)
			if err != nil {
				return nil, fmt.Errorf("default for %s: %w", col.Name, err)
			}
			if lit != nil {
				fields[i].InitialDefault = lit.Any()
				fields[i].WriteDefault = lit.Any()
			}
		}
	}
	return fields, nil
}

func partitionTransform(f PartitionField) (iceberg.Transform, error) {
	switch strings.ToLower(f.Transform) {
	case "identity":
		return iceberg.IdentityTransform{}, nil
	case "bucket":
		if f.Width < 1 {
			return nil, failure(InvalidArgument, "bucket count must be positive")
		}
		return iceberg.BucketTransform{NumBuckets: f.Width}, nil
	case "truncate":
		if f.Width < 1 {
			return nil, failure(InvalidArgument, "truncate width must be positive")
		}
		return iceberg.TruncateTransform{Width: f.Width}, nil
	case "year", "years":
		return iceberg.YearTransform{}, nil
	case "month", "months":
		return iceberg.MonthTransform{}, nil
	case "day", "days":
		return iceberg.DayTransform{}, nil
	case "hour", "hours":
		return iceberg.HourTransform{}, nil
	default:
		return nil, failure(Unsupported, "partition transform %s is unsupported", f.Transform)
	}
}

func partitionSpec(schema *iceberg.Schema, fields []PartitionField) (*iceberg.PartitionSpec, error) {
	if len(fields) == 0 {
		return nil, nil
	}
	out := make([]iceberg.PartitionField, 0, len(fields))
	seen := make(map[string]bool)
	for i, f := range fields {
		source, ok := schema.FindFieldByNameCaseInsensitive(f.Source)
		if !ok {
			return nil, failure(UnknownColumn, "partition column %s not found", f.Source)
		}
		transform, err := partitionTransform(f)
		if err != nil {
			return nil, err
		}
		if err := iceberg.ValidatePartitionTransformSourceType(transform, source.Type); err != nil {
			return nil, err
		}
		name := f.Name
		if name == "" {
			name = strings.ReplaceAll(f.Source, ".", "_")
		}
		if f.Name == "" && !strings.EqualFold(f.Transform, "identity") {
			name += "_" + transform.String()
			name = strings.NewReplacer("[", "_", "]", "").Replace(name)
		}
		if seen[strings.ToLower(name)] {
			return nil, failure(InvalidArgument, "duplicate partition field %s", name)
		}
		seen[strings.ToLower(name)] = true
		out = append(out, iceberg.PartitionField{SourceIDs: []int{source.ID}, FieldID: 1000 + i, Name: name, Transform: transform})
	}
	spec := iceberg.NewPartitionSpec(out...)
	return &spec, nil
}

func (c *IcebergCatalog) CreateTable(ctx context.Context, name []string, def TableDefinition) (Table, error) {
	if c == nil || c.catalog == nil {
		return nil, failure(InvalidArgument, "Iceberg catalog is required")
	}
	id := 1
	fields, err := icebergFields(def.Columns, &id)
	if err != nil {
		return nil, err
	}
	schema := iceberg.NewSchema(0, fields...)
	if err := validateIcebergDefinition(schema, def.Properties); err != nil {
		return nil, err
	}
	spec, err := partitionSpec(schema, def.Partitions)
	if err != nil {
		return nil, err
	}
	var opts []icebergcatalog.CreateTableOpt
	if def.Location != "" {
		opts = append(opts, icebergcatalog.WithLocation(def.Location))
	}
	if spec != nil {
		opts = append(opts, icebergcatalog.WithPartitionSpec(spec))
	}
	if len(def.Properties) > 0 {
		opts = append(opts, icebergcatalog.WithProperties(iceberg.Properties(def.Properties)))
	}
	t, err := c.catalog.CreateTable(ctx, icebergtable.Identifier(name), schema, opts...)
	if err != nil {
		return nil, catalogError(err)
	}
	return NewIcebergTable(t)
}

func (c *IcebergCatalog) DropTable(ctx context.Context, name []string, purge bool) error {
	if purge {
		return catalogError(c.catalog.PurgeTable(ctx, icebergtable.Identifier(name)))
	}
	return catalogError(c.catalog.DropTable(ctx, icebergtable.Identifier(name)))
}

func (c *IcebergCatalog) RenameTable(ctx context.Context, from, to []string) error {
	_, err := c.catalog.RenameTable(ctx, icebergtable.Identifier(from), icebergtable.Identifier(to))
	return catalogError(err)
}

func partitionFieldName(t *icebergtable.Table, field PartitionField) (string, error) {
	spec := t.Metadata().PartitionSpec()
	if strings.EqualFold(field.Transform, "identity") {
		for _, f := range spec.Fields() {
			if strings.EqualFold(f.Name, field.Source) {
				return f.Name, nil
			}
		}
	}
	source, ok := t.Schema().FindFieldByNameCaseInsensitive(field.Source)
	if !ok {
		return "", failure(UnknownColumn, "partition source %s not found", field.Source)
	}
	transform, err := partitionTransform(field)
	if err != nil {
		return "", err
	}
	for _, f := range spec.Fields() {
		if f.FirstSourceID() == source.ID && f.Transform.String() == transform.String() {
			return f.Name, nil
		}
	}
	return "", failure(InvalidArgument, "partition field for %s(%s) not found", field.Transform, field.Source)
}

func (c *IcebergCatalog) AlterTable(ctx context.Context, name []string, changes []Alteration, props map[string]string) error {
	t, err := c.catalog.LoadTable(ctx, icebergtable.Identifier(name))
	if err != nil {
		return catalogError(err)
	}
	if len(changes) == 1 && len(props) == 0 &&
		(changes[0].Action == "set-default" || changes[0].Action == "drop-default") {
		return c.alterColumnDefault(ctx, t, changes[0])
	}
	tx := t.NewTransaction()
	var schemaChanges, partitionChanges []Alteration
	for _, change := range changes {
		switch change.Action {
		case "remove-properties":
			if err := tx.RemoveProperties(change.Names); err != nil {
				return err
			}
		case "set-location":
			if err := tx.SetLocation(change.NewName); err != nil {
				return catalogError(err)
			}
		case "write-order":
			order := tx.NewReplaceSortOrder(false)
			for _, field := range change.Order {
				transform, err := partitionTransform(field.PartitionField)
				if err != nil {
					return err
				}
				direction, nulls := icebergtable.SortASC, icebergtable.NullsFirst
				if field.Descending {
					direction = icebergtable.SortDESC
				}
				if !field.NullsFirst {
					nulls = icebergtable.NullsLast
				}
				order.AddField(field.Source, transform, direction, nulls)
			}
			if err := order.Commit(); err != nil {
				return err
			}
			if change.NewName != "" {
				if err := tx.SetProperties(iceberg.Properties{"write.distribution-mode": change.NewName}); err != nil {
					return err
				}
			}
		case "add-partition", "drop-partition", "replace-partition":
			partitionChanges = append(partitionChanges, change)
		default:
			schemaChanges = append(schemaChanges, change)
		}
	}
	if len(schemaChanges) > 0 {
		update := tx.UpdateSchema(false, false)
		for _, change := range schemaChanges {
			switch change.Action {
			case "add", "type":
				id := t.Schema().HighestFieldID() + 1
				typ, err := icebergFieldType(change.Type, &id)
				if err != nil {
					return err
				}
				if change.Action == "add" {
					var lit iceberg.Literal
					if change.HasDefault {
						lit, err = icebergDefault(change.Default, change.Type, typ)
						if err != nil {
							return err
						}
					}
					update.AddColumn(change.Path, typ, "", false, lit)
				} else {
					update.UpdateColumn(change.Path, icebergtable.ColumnUpdate{FieldType: iceberg.Optional[iceberg.Type]{Val: typ, Valid: true}})
				}
			case "set-default", "drop-default":
				var lit iceberg.Literal
				if change.Action == "set-default" && change.HasDefault {
					field, ok := t.Schema().FindFieldByNameCaseInsensitive(strings.Join(change.Path, "."))
					if !ok {
						return failure(UnknownColumn, "column %s not found", strings.Join(change.Path, "."))
					}
					typ, err := icebergType(field.Type)
					if err != nil {
						return err
					}
					lit, err = icebergDefault(change.Default, typ, field.Type)
					if err != nil {
						return err
					}
				}
				update.UpdateColumn(change.Path, icebergtable.ColumnUpdate{WriteDefault: iceberg.Optional[iceberg.Literal]{Val: lit, Valid: true}})
			case "drop":
				update.DeleteColumn(change.Path)
			case "rename":
				update.RenameColumn(change.Path, change.NewName)
			case "set-identifiers":
				var paths [][]string
				for _, name := range change.Names {
					paths = append(paths, strings.Split(name, "."))
				}
				update.SetIdentifierField(paths)
			case "drop-identifiers":
				remove := make(map[string]bool, len(change.Names))
				for _, name := range change.Names {
					remove[strings.ToLower(name)] = true
				}
				var paths [][]string
				ids, err := icebergIdentifierIDs(t.Schema())
				if err != nil {
					return err
				}
				for _, id := range ids {
					name, ok := t.Schema().FindColumnName(id)
					if !ok {
						return failure(InvalidArgument, "identifier field %d not found", id)
					}
					if remove[strings.ToLower(name)] {
						delete(remove, strings.ToLower(name))
					} else {
						paths = append(paths, strings.Split(name, "."))
					}
				}
				if len(remove) > 0 {
					return failure(InvalidArgument, "cannot drop a field that is not an identifier")
				}
				update.SetIdentifierField(paths)
			default:
				return failure(Unsupported, "schema change %s is unsupported", change.Action)
			}
		}
		if err := update.Commit(); err != nil {
			if errors.Is(err, iceberg.ErrInvalidSchema) {
				return &Error{Code: InvalidArgument, Message: "invalid table schema", Cause: err}
			}
			return err
		}
	}
	if len(partitionChanges) > 0 {
		update := tx.UpdateSpec(false)
		for _, change := range partitionChanges {
			if change.Partition == nil {
				return failure(InvalidArgument, "partition field is required")
			}
			f := *change.Partition
			switch change.Action {
			case "drop-partition":
				name, err := partitionFieldName(t, f)
				if err != nil {
					return err
				}
				update.RemoveField(name)
			case "replace-partition":
				update.RemoveField(strings.Join(change.Path, "."))
				fallthrough
			case "add-partition":
				transform, err := partitionTransform(f)
				if err != nil {
					return err
				}
				update.AddField(f.Source, transform, f.Name)
			}
		}
		if err := update.Commit(); err != nil {
			return err
		}
	}
	if len(props) > 0 {
		if err := tx.SetProperties(iceberg.Properties(props)); err != nil {
			return err
		}
	}
	staged, err := tx.StagedTable()
	if err != nil {
		return err
	}
	if err := validateIcebergSchemaVersion(staged.Schema(), staged.Metadata().FormatVersion()); err != nil {
		return err
	}
	if err := validateSpatialProperties(staged.Schema(), staged.Metadata().Properties()); err != nil {
		return err
	}
	_, err = tx.Commit(ctx)
	if errors.Is(err, icebergtable.ErrCommitFailed) {
		return &Error{Code: Conflict, Message: "table changed during alteration", Cause: err}
	}
	return err
}

func (c *IcebergCatalog) CreateNamespace(ctx context.Context, name []string, props map[string]string) error {
	ns, ok := c.catalog.(icebergcatalog.NamespaceCatalog)
	if !ok {
		return failure(Unsupported, "catalog does not support namespaces")
	}
	return catalogError(ns.CreateNamespace(ctx, icebergtable.Identifier(name), iceberg.Properties(props)))
}
func (c *IcebergCatalog) DropNamespace(ctx context.Context, name []string) error {
	ns, ok := c.catalog.(icebergcatalog.NamespaceCatalog)
	if !ok {
		return failure(Unsupported, "catalog does not support namespaces")
	}
	return catalogError(ns.DropNamespace(ctx, icebergtable.Identifier(name)))
}

func (c *IcebergCatalog) AlterNamespaceProperties(ctx context.Context, name []string, props map[string]string, removals []string) error {
	ns, ok := c.catalog.(icebergcatalog.NamespaceCatalog)
	if !ok {
		return failure(Unsupported, "catalog does not support namespaces")
	}
	_, err := ns.UpdateNamespaceProperties(ctx, icebergtable.Identifier(name), removals, iceberg.Properties(props))
	return catalogError(err)
}
