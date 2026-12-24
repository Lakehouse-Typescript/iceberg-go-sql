package icebergsql

import (
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	icebergtable "github.com/apache/iceberg-go/table"
)

type arrowProjection struct {
	index      int
	typ        Type
	missing    any
	fields     []arrowProjection
	element    *arrowProjection
	key, value *arrowProjection
}

func findArrowField(fields []arrow.Field, expected iceberg.NestedField) (int, error) {
	found := -1
	for i, f := range fields {
		id, hasID := parquetFieldID(f)
		if hasID && id == expected.ID || !hasID && f.Name == expected.Name {
			if found >= 0 {
				return -1, failure(InvalidOperation, "ambiguous parquet field %s", expected.Name)
			}
			found = i
		}
	}
	return found, nil
}

func bindArrowProjection(actual []arrow.Field, field iceberg.NestedField, typ Type, properties ...iceberg.Properties) (arrowProjection, error) {
	i, err := findArrowField(actual, field)
	if err != nil {
		return arrowProjection{}, err
	}
	if i < 0 {
		p := arrowProjection{index: -1, typ: typ}
		if field.InitialDefault != nil {
			p.missing, err = icebergValue(field.InitialDefault, typ)
			if err != nil {
				return p, err
			}
		} else if field.Required {
			return p, failure(InvalidOperation, "required field %s is missing from parquet", field.Name)
		}
		return p, nil
	}
	p, err := bindArrowValue(actual[i].Type, field, typ, properties...)
	p.index = i
	return p, err
}

func bindArrowValue(actual arrow.DataType, field iceberg.NestedField, typ Type, properties ...iceberg.Properties) (arrowProjection, error) {
	p := arrowProjection{typ: typ}
	if dict, ok := actual.(*arrow.DictionaryType); ok {
		actual = dict.ValueType
	}
	switch expected := field.Type.(type) {
	case *iceberg.StructType:
		st, ok := actual.(*arrow.StructType)
		if !ok || typ.Kind != StructKind || len(expected.Fields()) != len(typ.Fields) {
			break
		}
		physical := st.Fields()
		for i, f := range expected.Fields() {
			nested, err := bindArrowProjection(physical, f, typ.Fields[i].Type, properties...)
			if err != nil {
				return p, err
			}
			p.fields = append(p.fields, nested)
		}
		return p, nil
	case *iceberg.ListType:
		list, ok := actual.(arrow.ListLikeType)
		if !ok || typ.Element == nil {
			break
		}
		physical := list.ElemField()
		if id, ok := parquetFieldID(physical); ok && id != expected.ElementField().ID {
			break
		}
		elem, err := bindArrowValue(physical.Type, expected.ElementField(), *typ.Element, properties...)
		p.element = &elem
		return p, err
	case *iceberg.MapType:
		m, ok := actual.(*arrow.MapType)
		if !ok || typ.Key == nil || typ.Value == nil {
			break
		}
		keyField, valField := m.KeyField(), m.ItemField()
		if id, ok := parquetFieldID(keyField); ok && id != expected.KeyField().ID {
			break
		}
		if id, ok := parquetFieldID(valField); ok && id != expected.ValueField().ID {
			break
		}
		key, err := bindArrowValue(keyField.Type, expected.KeyField(), *typ.Key, properties...)
		if err != nil {
			return p, err
		}
		val, err := bindArrowValue(valField.Type, expected.ValueField(), *typ.Value, properties...)
		if err != nil {
			return p, err
		}
		p.key, p.value = &key, &val
		return p, nil
	default:
		var props iceberg.Properties
		if len(properties) > 0 {
			props = properties[0]
		}
		want, err := icebergtable.SchemaToArrowSchemaWithOptions(iceberg.NewSchema(0, field), icebergtable.ArrowSchemaOptions{
			IncludeFieldIDs: true, TableProperties: props,
		})
		if err != nil {
			return p, err
		}
		target := want.Field(0).Type
		if arrow.TypeEqual(actual, target) || arrowPromotion(actual, target) {
			return p, nil
		}
	}
	return p, failure(Unsupported, "cannot project parquet type %s as %s for %s", actual, typ, field.Name)
}

func arrowPromotion(from, to arrow.DataType) bool {
	switch from.ID() {
	case arrow.INT32:
		return to.ID() == arrow.INT64
	case arrow.FLOAT32:
		return to.ID() == arrow.FLOAT64
	case arrow.DECIMAL128:
		a, ok := from.(*arrow.Decimal128Type)
		b, ok2 := to.(*arrow.Decimal128Type)
		return ok && ok2 && a.Scale == b.Scale && a.Precision <= b.Precision
	case arrow.DATE32:
		return to.ID() == arrow.TIMESTAMP
	}
	return false
}

func (p *arrowProjection) read(a arrow.Array, row int) (any, error) {
	if p.index < 0 {
		return copyValue(p.missing), nil
	}
	if a.IsNull(row) {
		return nil, nil
	}
	if dict, ok := a.(*array.Dictionary); ok {
		return p.read(dict.Dictionary(), dict.GetValueIndex(row))
	}
	if p.element != nil {
		list, ok := a.(interface {
			ValueOffsets(int) (int64, int64)
			ListValues() arrow.Array
		})
		if !ok {
			return nil, failure(InvalidOperation, "invalid parquet list")
		}
		start, end := list.ValueOffsets(row)
		out := make([]any, 0, end-start)
		for i := start; i < end; i++ {
			v, err := p.element.read(list.ListValues(), int(i))
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		}
		return out, nil
	}
	if p.key != nil {
		m, ok := a.(*array.Map)
		if !ok {
			return nil, failure(InvalidOperation, "invalid parquet map")
		}
		start, end := m.ValueOffsets(row)
		out := make(MapValue, 0, end-start)
		for i := start; i < end; i++ {
			k, err := p.key.read(m.Keys(), int(i))
			if err != nil {
				return nil, err
			}
			v, err := p.value.read(m.Items(), int(i))
			if err != nil {
				return nil, err
			}
			out = append(out, MapEntry{k, v})
		}
		return out, nil
	}
	if p.typ.Kind == StructKind {
		st, ok := a.(*array.Struct)
		if !ok {
			return nil, failure(InvalidOperation, "invalid parquet struct")
		}
		out := make(StructValue, len(p.fields))
		for i := range p.fields {
			child := &p.fields[i]
			if child.index < 0 {
				out[i] = copyValue(child.missing)
				continue
			}
			v, err := child.read(st.Field(child.index), row)
			if err != nil {
				return nil, err
			}
			out[i] = v
		}
		return out, nil
	}
	v, err := readArrow(a, row, p.typ)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", p.typ, err)
	}
	return castValue(v, p.typ)
}
