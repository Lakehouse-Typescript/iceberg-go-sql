package icebergsql

import (
	"context"

	"github.com/apache/iceberg-go"
	icebergio "github.com/apache/iceberg-go/io"
	icebergtable "github.com/apache/iceberg-go/table"
)

// Scan metadata uses native values for temporal defaults. The stored schema
// retains the Iceberg JSON representation.
type scanDefaultMetadata struct {
	icebergtable.Metadata
	schemas []*iceberg.Schema
	current *iceberg.Schema
}

func (m *scanDefaultMetadata) Schemas() []*iceberg.Schema {
	return append([]*iceberg.Schema(nil), m.schemas...)
}
func (m *scanDefaultMetadata) CurrentSchema() *iceberg.Schema { return m.current }

func nativeScanFields(fields []iceberg.NestedField) ([]iceberg.NestedField, bool, error) {
	out := append([]iceberg.NestedField(nil), fields...)
	changed := false
	for i, f := range out {
		nested, ok, err := nativeScanType(f.Type)
		if err != nil {
			return nil, false, err
		}
		if ok {
			out[i].Type = nested
			changed = true
		}
		var typ Type
		switch f.Type.(type) {
		case iceberg.DateType:
			typ.Kind = DateKind
		case iceberg.TimeType:
			typ.Kind = TimeKind
		case iceberg.TimestampType:
			typ.Kind = TimestampKind
		case iceberg.TimestampTzType:
			typ.Kind = TimestampTZKind
		case iceberg.TimestampNsType:
			typ.Kind = TimestampNSKind
		case iceberg.TimestampTzNsType:
			typ.Kind = TimestampTZNSKind
		default:
			continue
		}
		for _, ptr := range []*any{&out[i].InitialDefault, &out[i].WriteDefault} {
			s, ok := (*ptr).(string)
			if !ok {
				continue
			}
			v, err := icebergValue(s, typ)
			if err != nil {
				return nil, false, err
			}
			switch x := v.(type) {
			case Date:
				*ptr = iceberg.Date(x)
			case Time:
				*ptr = iceberg.Time(x)
			case Timestamp:
				*ptr = iceberg.Timestamp(x)
			case TimestampTZ:
				*ptr = iceberg.Timestamp(x)
			case TimestampNS:
				*ptr = iceberg.TimestampNano(x)
			case TimestampTZNS:
				*ptr = iceberg.TimestampNano(x)
			default:
				return nil, false, failure(InvalidCast, "invalid temporal default for %s", f.Name)
			}
			changed = true
		}
	}
	return out, changed, nil
}

func nativeScanType(typ iceberg.Type) (iceberg.Type, bool, error) {
	switch t := typ.(type) {
	case *iceberg.StructType:
		fields, changed, err := nativeScanFields(t.Fields())
		if changed {
			return iceberg.NewStructType(fields...), true, err
		}
		return typ, false, err
	case *iceberg.ListType:
		field := t.ElementField()
		elem, changed, err := nativeScanType(field.Type)
		if changed {
			return iceberg.NewListType(field.ID, elem, field.Required), true, err
		}
		return typ, false, err
	case *iceberg.MapType:
		keyField, valField := t.KeyField(), t.ValueField()
		key, k, err := nativeScanType(keyField.Type)
		if err != nil {
			return nil, false, err
		}
		val, v, err := nativeScanType(valField.Type)
		if k || v {
			return iceberg.NewMapType(keyField.ID, key, valField.ID, val, valField.Required), true, err
		}
		return typ, false, err
	}
	return typ, false, nil
}

func tableForNativeDefaults(table *icebergtable.Table) (*icebergtable.Table, error) {
	meta := table.Metadata()
	schemas := meta.Schemas()
	current := meta.CurrentSchema()
	changed := false
	for i, schema := range schemas {
		fields, ok, err := nativeScanFields(schema.Fields())
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		identifiers, err := icebergIdentifierIDs(schema)
		if err != nil {
			return nil, err
		}
		next := iceberg.NewSchemaWithIdentifiers(schema.ID, identifiers, fields...)
		schemas[i] = next
		if schema.ID == current.ID {
			current = next
		}
		changed = true
	}
	if !changed {
		return table, nil
	}
	scanMeta := &scanDefaultMetadata{Metadata: meta, schemas: schemas, current: current}
	fs := func(ctx context.Context) (icebergio.IO, error) { return table.FS(ctx) }
	return icebergtable.New(table.Identifier(), scanMeta, table.MetadataLocation(), fs, nil,
		icebergtable.WithSavedConfig(table.SavedConfig())), nil
}
