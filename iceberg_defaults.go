package icebergsql

import (
	"context"
	"errors"
	"reflect"
	"strings"

	"github.com/apache/iceberg-go"
	icebergtable "github.com/apache/iceberg-go/table"
)

func replaceFieldDefault(fields []iceberg.NestedField, id int, value any) ([]iceberg.NestedField, bool) {
	out := append([]iceberg.NestedField(nil), fields...)
	for i, field := range out {
		if field.ID == id {
			out[i].WriteDefault = value
			return out, true
		}
		typ, found := replaceNestedDefault(field.Type, id, value)
		if found {
			out[i].Type = typ
			return out, true
		}
	}
	return out, false
}

func replaceNestedDefault(typ iceberg.Type, id int, value any) (iceberg.Type, bool) {
	switch t := typ.(type) {
	case *iceberg.StructType:
		fields, found := replaceFieldDefault(t.Fields(), id, value)
		if found {
			return iceberg.NewStructType(fields...), true
		}
	case *iceberg.ListType:
		field := t.ElementField()
		elem, found := replaceNestedDefault(field.Type, id, value)
		if found {
			return iceberg.NewListType(field.ID, elem, field.Required), true
		}
	case *iceberg.MapType:
		k, v := t.KeyField(), t.ValueField()
		key, found := replaceNestedDefault(k.Type, id, value)
		if found {
			return iceberg.NewMapType(k.ID, key, v.ID, v.Type, v.Required), true
		}
		val, found := replaceNestedDefault(v.Type, id, value)
		if found {
			return iceberg.NewMapType(k.ID, k.Type, v.ID, val, v.Required), true
		}
	}
	return typ, false
}

func (c *IcebergCatalog) alterColumnDefault(ctx context.Context, table *icebergtable.Table, change Alteration) error {
	schema := table.Schema()
	path := strings.Join(change.Path, ".")
	field, ok := schema.FindFieldByNameCaseInsensitive(path)
	if !ok {
		return failure(UnknownColumn, "column %s not found", path)
	}
	if _, ok := field.Type.(iceberg.PrimitiveType); !ok {
		return failure(Unsupported, "defaults for %s are unsupported", field.Type)
	}
	var value any
	if change.Action == "set-default" && change.HasDefault {
		typ, err := icebergType(field.Type)
		if err != nil {
			return err
		}
		lit, err := icebergDefault(change.Default, typ, field.Type)
		if err != nil {
			return err
		}
		if lit != nil {
			value = lit.Any()
		}
	}
	if value == nil && field.Required {
		return failure(InvalidArgument, "required column %s cannot have a null default", path)
	}
	if reflect.DeepEqual(value, field.WriteDefault) {
		return nil
	}
	fields, found := replaceFieldDefault(schema.Fields(), field.ID, value)
	if !found {
		return failure(Unsupported, "cannot change the default of %s", path)
	}
	id := 0
	for _, previous := range table.Metadata().Schemas() {
		id = max(id, previous.ID+1)
	}
	identifiers, err := icebergIdentifierIDs(schema)
	if err != nil {
		return err
	}
	next := iceberg.NewSchemaWithIdentifiers(id, identifiers, fields...)
	reqs := []icebergtable.Requirement{
		icebergtable.AssertTableUUID(table.Metadata().TableUUID()),
		icebergtable.AssertCurrentSchemaID(schema.ID),
	}
	updates := []icebergtable.Update{
		icebergtable.NewAddSchemaUpdate(next),
		icebergtable.NewSetCurrentSchemaUpdate(-1),
	}
	_, _, err = c.catalog.CommitTable(ctx, table.Identifier(), reqs, updates)
	if errors.Is(err, icebergtable.ErrCommitFailed) {
		return &Error{Code: Conflict, Message: "table changed during alteration", Cause: err}
	}
	return err
}
