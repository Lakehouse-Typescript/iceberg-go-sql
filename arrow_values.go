package icebergsql

import (
	"fmt"
	"math"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/geoarrow/geoarrow-go"
	"github.com/google/uuid"
)

func convertTimeUnit(v int64, from, to arrow.TimeUnit) (int64, error) {
	f, t := int64(from.Multiplier()), int64(to.Multiplier())
	if f == t {
		return v, nil
	}
	if f < t {
		return floorDiv(v, t/f), nil
	}
	factor := f / t
	if v > math.MaxInt64/factor || v < math.MinInt64/factor {
		return 0, failure(Overflow, "temporal value out of range")
	}
	return v * factor, nil
}

func readArrow(a arrow.Array, i int, typ Type) (any, error) {
	if a.IsNull(i) {
		return nil, nil
	}
	switch x := a.(type) {
	case *geoarrow.WKBArray:
		if typ.Kind != GeometryKind && typ.Kind != GeographyKind {
			return nil, failure(InvalidArgument, "cannot read spatial value as %s", typ)
		}
		return spatialValue(x.Value(i), typ.Kind), nil
	case *extensions.VariantArray:
		v, err := x.Value(i)
		if err != nil {
			return nil, err
		}
		return v.Clone(), nil
	case *array.Dictionary:
		return readArrow(x.Dictionary(), x.GetValueIndex(i), typ)
	case *array.Boolean:
		return x.Value(i), nil
	case *array.Int32:
		return int64(x.Value(i)), nil
	case *array.Int64:
		return x.Value(i), nil
	case *array.Float32:
		return float64(x.Value(i)), nil
	case *array.Float64:
		return x.Value(i), nil
	case *array.String:
		return strings.Clone(x.Value(i)), nil
	case *array.LargeString:
		return strings.Clone(x.Value(i)), nil
	case *array.StringView:
		return strings.Clone(x.Value(i)), nil
	case *array.Binary:
		if typ.Kind == GeometryKind || typ.Kind == GeographyKind {
			return spatialValue(x.Value(i), typ.Kind), nil
		}
		return append([]byte(nil), x.Value(i)...), nil
	case *array.LargeBinary:
		if typ.Kind == GeometryKind || typ.Kind == GeographyKind {
			return spatialValue(x.Value(i), typ.Kind), nil
		}
		return append([]byte(nil), x.Value(i)...), nil
	case *array.BinaryView:
		return append([]byte(nil), x.Value(i)...), nil
	case *array.FixedSizeBinary:
		if typ.Kind == UUIDKind {
			id, err := uuid.FromBytes(x.Value(i))
			if err != nil {
				return nil, err
			}
			return id.String(), nil
		}
		return append([]byte(nil), x.Value(i)...), nil
	case *array.Date32:
		return Date(x.Value(i)), nil
	case *array.Time64:
		typ64, err := valueAs[*arrow.Time64Type](x.DataType())
		if err != nil {
			return nil, err
		}
		v, err := convertTimeUnit(int64(x.Value(i)), typ64.Unit, arrow.Microsecond)
		return Time(v), err
	case *array.Timestamp:
		unit := arrow.Microsecond
		if typ.Kind == TimestampNSKind || typ.Kind == TimestampTZNSKind {
			unit = arrow.Nanosecond
		}
		timestampType, err := valueAs[*arrow.TimestampType](x.DataType())
		if err != nil {
			return nil, err
		}
		v, err := convertTimeUnit(int64(x.Value(i)), timestampType.Unit, unit)
		if err != nil {
			return nil, err
		}
		switch typ.Kind {
		case TimestampKind:
			return Timestamp(v), nil
		case TimestampTZKind:
			return TimestampTZ(v), nil
		case TimestampNSKind:
			return TimestampNS(v), nil
		case TimestampTZNSKind:
			return TimestampTZNS(v), nil
		}
	case *array.Decimal128:
		return decimalFrom(x.Value(i).BigInt(), typ.Scale), nil
	case *array.Map:
		if typ.Key == nil || typ.Value == nil {
			break
		}
		start, end := x.ValueOffsets(i)
		out := make(MapValue, 0, end-start)
		for j := start; j < end; j++ {
			k, err := readArrow(x.Keys(), int(j), *typ.Key)
			if err != nil {
				return nil, err
			}
			v, err := readArrow(x.Items(), int(j), *typ.Value)
			if err != nil {
				return nil, err
			}
			out = append(out, MapEntry{k, v})
		}
		return out, nil
	case interface {
		ValueOffsets(int) (int64, int64)
		ListValues() arrow.Array
	}:
		if typ.Element == nil {
			break
		}
		start, end := x.ValueOffsets(i)
		out := make([]any, 0, end-start)
		for j := start; j < end; j++ {
			v, err := readArrow(x.ListValues(), int(j), *typ.Element)
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		}
		return out, nil
	case *array.Struct:
		if len(typ.Fields) != x.NumField() {
			break
		}
		out := make(StructValue, len(typ.Fields))
		for j, f := range typ.Fields {
			v, err := readArrow(x.Field(j), i, f.Type)
			if err != nil {
				return nil, err
			}
			out[j] = v
		}
		return out, nil
	}
	return nil, failure(Unsupported, "cannot read Arrow %s as %s", a.DataType(), typ)
}

func appendArrowValue[T any](value any, appendValue func(T)) error {
	typed, err := valueAs[T](value)
	if err != nil {
		return err
	}
	appendValue(typed)
	return nil
}

func appendArrow(b array.Builder, v any, typ Type) error {
	if v == nil {
		b.AppendNull()
		return nil
	}
	v, err := castValue(v, typ)
	if err != nil {
		return err
	}
	switch x := b.(type) {
	case *geoarrow.WKBBuilder:
		data, ok := spatialBytes(v, typ.Kind)
		if !ok {
			return failure(InvalidCast, "invalid spatial value %T", v)
		}
		x.Append(geoarrow.WKBBytes(data))
	case *extensions.VariantBuilder:
		return appendArrowValue(v, x.Append)
	case *array.BooleanBuilder:
		return appendArrowValue(v, x.Append)
	case *array.Int32Builder:
		return appendArrowValue(v, func(n int64) { x.Append(int32(n)) })
	case *array.Int64Builder:
		return appendArrowValue(v, x.Append)
	case *array.Float32Builder:
		return appendArrowValue(v, func(n float64) { x.Append(float32(n)) })
	case *array.Float64Builder:
		return appendArrowValue(v, x.Append)
	case *array.StringBuilder:
		return appendArrowValue(v, x.Append)
	case *array.LargeStringBuilder:
		return appendArrowValue(v, x.Append)
	case *array.BinaryBuilder:
		return appendArrowValue(v, x.Append)
	case *array.FixedSizeBinaryBuilder:
		var bytes []byte
		if typ.Kind == UUIDKind {
			name, err := valueAs[string](v)
			if err != nil {
				return err
			}
			id, err := uuid.Parse(name)
			if err != nil {
				return err
			}
			bytes = id[:]
		} else {
			bytes, err = valueAs[[]byte](v)
			if err != nil {
				return err
			}
		}
		binaryType, err := valueAs[*arrow.FixedSizeBinaryType](x.Type())
		if err != nil {
			return err
		}
		if len(bytes) != binaryType.ByteWidth {
			return failure(InvalidArgument, "fixed binary length does not match its type")
		}
		x.Append(bytes)
	case *array.Date32Builder:
		return appendArrowValue(v, func(date Date) { x.Append(arrow.Date32(date)) })
	case *array.Time64Builder:
		value, err := valueAs[Time](v)
		if err != nil {
			return err
		}
		timeType, err := valueAs[*arrow.Time64Type](x.Type())
		if err != nil {
			return err
		}
		n, err := convertTimeUnit(int64(value), arrow.Microsecond, timeType.Unit)
		if err != nil {
			return err
		}
		x.Append(arrow.Time64(n))
	case *array.TimestampBuilder:
		var n int64
		unit := arrow.Microsecond
		switch a := v.(type) {
		case Timestamp:
			n = int64(a)
		case TimestampTZ:
			n = int64(a)
		case TimestampNS:
			n, unit = int64(a), arrow.Nanosecond
		case TimestampTZNS:
			n, unit = int64(a), arrow.Nanosecond
		default:
			return failure(InvalidArgument, "invalid timestamp %T", v)
		}
		timestampType, err := valueAs[*arrow.TimestampType](x.Type())
		if err != nil {
			return err
		}
		n, err = convertTimeUnit(n, unit, timestampType.Unit)
		if err != nil {
			return err
		}
		x.Append(arrow.Timestamp(n))
	case *array.Decimal128Builder:
		return appendArrowValue(v, func(decimal Decimal) { x.Append(decimal128.FromBigInt(decimal.Unscaled())) })
	case *array.ListBuilder:
		if typ.Element == nil {
			return failure(InvalidArgument, "array element type is required")
		}
		items, err := valueAs[[]any](v)
		if err != nil {
			return err
		}
		x.Append(true)
		for _, item := range items {
			if err := appendArrow(x.ValueBuilder(), item, *typ.Element); err != nil {
				return err
			}
		}
	case *array.LargeListBuilder:
		if typ.Element == nil {
			return failure(InvalidArgument, "array element type is required")
		}
		items, err := valueAs[[]any](v)
		if err != nil {
			return err
		}
		x.Append(true)
		for _, item := range items {
			if err := appendArrow(x.ValueBuilder(), item, *typ.Element); err != nil {
				return err
			}
		}
	case *array.MapBuilder:
		if typ.Key == nil || typ.Value == nil {
			return failure(InvalidArgument, "map types are required")
		}
		items, err := valueAs[MapValue](v)
		if err != nil {
			return err
		}
		x.Append(true)
		for _, item := range items {
			if err := appendArrow(x.KeyBuilder(), item.Key, *typ.Key); err != nil {
				return err
			}
			if err := appendArrow(x.ItemBuilder(), item.Value, *typ.Value); err != nil {
				return err
			}
		}
	case *array.StructBuilder:
		fields, err := valueAs[StructValue](v)
		if err != nil {
			return err
		}
		if len(fields) != len(typ.Fields) {
			return failure(InvalidArgument, "struct field count does not match its type")
		}
		x.Append(true)
		for i, field := range fields {
			if err := appendArrow(x.FieldBuilder(i), field, typ.Fields[i].Type); err != nil {
				return err
			}
		}
	default:
		return fmt.Errorf("unsupported Arrow builder %T for %s", b, typ)
	}
	return nil
}
