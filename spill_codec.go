package icebergsql

import (
	"encoding/binary"
	"fmt"
	"math"

	"github.com/apache/arrow-go/v18/parquet/variant"
)

const (
	spillNull byte = iota
	spillFalse
	spillTrue
	spillInt
	spillFloat
	spillString
	spillBinary
	spillDecimal
	spillDate
	spillTime
	spillTimestamp
	spillTimestampTZ
	spillTimestampNS
	spillTimestampTZNS
	spillInterval
	spillArray
	spillStruct
	spillMap
	spillVariant
	spillGeometry
	spillGeography
)

func spillBytes(dst, data []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(data)))
	return append(dst, data...)
}

func encodeSpillValue(dst []byte, v any, depth int) ([]byte, error) {
	if depth > 256 {
		return nil, failure(InvalidArgument, "spill value nesting exceeds 256 levels")
	}
	number := func(tag byte, n int64) []byte {
		return binary.AppendVarint(append(dst, tag), n)
	}
	blob := func(tag byte, b []byte) []byte { return spillBytes(append(dst, tag), b) }
	switch x := v.(type) {
	case nil:
		return append(dst, spillNull), nil
	case bool:
		if x {
			return append(dst, spillTrue), nil
		}
		return append(dst, spillFalse), nil
	case int64:
		return number(spillInt, x), nil
	case float64:
		return binary.LittleEndian.AppendUint64(append(dst, spillFloat), math.Float64bits(x)), nil
	case string:
		return blob(spillString, []byte(x)), nil
	case []byte:
		return blob(spillBinary, x), nil
	case Decimal:
		return blob(spillDecimal, []byte(x.String())), nil
	case Date:
		return number(spillDate, int64(x)), nil
	case Time:
		return number(spillTime, int64(x)), nil
	case Timestamp:
		return number(spillTimestamp, int64(x)), nil
	case TimestampTZ:
		return number(spillTimestampTZ, int64(x)), nil
	case TimestampNS:
		return number(spillTimestampNS, int64(x)), nil
	case TimestampTZNS:
		return number(spillTimestampTZNS, int64(x)), nil
	case Interval:
		dst = spillBytes(append(dst, spillInterval), []byte(x.Qualifier))
		dst = binary.AppendVarint(dst, x.Months)
		dst = binary.AppendVarint(dst, x.Days)
		return binary.AppendVarint(dst, x.Microseconds), nil
	case Geometry:
		return blob(spillGeometry, x), nil
	case Geography:
		return blob(spillGeography, x), nil
	case Variant:
		dst = spillBytes(append(dst, spillVariant), x.Metadata().Bytes())
		return spillBytes(dst, x.Bytes()), nil
	case []any:
		return encodeSpillList(dst, spillArray, x, depth)
	case StructValue:
		return encodeSpillList(dst, spillStruct, []any(x), depth)
	case MapValue:
		dst = binary.AppendUvarint(append(dst, spillMap), uint64(len(x)))
		var err error
		for _, entry := range x {
			dst, err = encodeSpillValue(dst, entry.Key, depth+1)
			if err == nil {
				dst, err = encodeSpillValue(dst, entry.Value, depth+1)
			}
			if err != nil {
				return nil, err
			}
		}
		return dst, nil
	default:
		n, err := normalizeValue(v)
		if err != nil || fmt.Sprintf("%T", n) == fmt.Sprintf("%T", v) {
			return nil, failure(Unsupported, "cannot spill value of type %T", v)
		}
		return encodeSpillValue(dst, n, depth+1)
	}
}

func encodeSpillList(dst []byte, tag byte, values []any, depth int) ([]byte, error) {
	dst = binary.AppendUvarint(append(dst, tag), uint64(len(values)))
	for _, v := range values {
		var err error
		dst, err = encodeSpillValue(dst, v, depth+1)
		if err != nil {
			return nil, err
		}
	}
	return dst, nil
}

type spillDecoder struct{ data []byte }

func (d *spillDecoder) unsigned() (uint64, error) {
	n, size := binary.Uvarint(d.data)
	if size <= 0 {
		return 0, failure(InvalidOperation, "invalid spill data")
	}
	d.data = d.data[size:]
	return n, nil
}

func (d *spillDecoder) signed() (int64, error) {
	n, size := binary.Varint(d.data)
	if size <= 0 {
		return 0, failure(InvalidOperation, "invalid spill data")
	}
	d.data = d.data[size:]
	return n, nil
}

func (d *spillDecoder) blob() ([]byte, error) {
	n, err := d.unsigned()
	if err != nil || n > uint64(len(d.data)) {
		return nil, failure(InvalidOperation, "invalid spill data")
	}
	b := append([]byte(nil), d.data[:int(n)]...)
	d.data = d.data[int(n):]
	return b, nil
}

func (d *spillDecoder) value(depth int) (any, error) {
	bad := func() (any, error) { return nil, failure(InvalidOperation, "invalid spill data") }
	if depth > 256 || len(d.data) == 0 {
		return bad()
	}
	tag := d.data[0]
	d.data = d.data[1:]
	switch tag {
	case spillNull:
		return nil, nil
	case spillFalse:
		return false, nil
	case spillTrue:
		return true, nil
	case spillInt, spillDate, spillTime, spillTimestamp, spillTimestampTZ, spillTimestampNS, spillTimestampTZNS:
		n, err := d.signed()
		if err != nil {
			return nil, err
		}
		switch tag {
		case spillInt:
			return n, nil
		case spillDate:
			if n < math.MinInt32 || n > math.MaxInt32 {
				return bad()
			}
			return Date(n), nil
		case spillTime:
			return Time(n), nil
		case spillTimestamp:
			return Timestamp(n), nil
		case spillTimestampTZ:
			return TimestampTZ(n), nil
		case spillTimestampNS:
			return TimestampNS(n), nil
		default:
			return TimestampTZNS(n), nil
		}
	case spillFloat:
		if len(d.data) < 8 {
			return bad()
		}
		n := binary.LittleEndian.Uint64(d.data)
		d.data = d.data[8:]
		return math.Float64frombits(n), nil
	case spillString, spillBinary, spillDecimal, spillGeometry, spillGeography:
		b, err := d.blob()
		if err != nil {
			return nil, err
		}
		switch tag {
		case spillString:
			return string(b), nil
		case spillBinary:
			return b, nil
		case spillDecimal:
			return ParseDecimal(string(b))
		case spillGeometry:
			return Geometry(b), nil
		default:
			return Geography(b), nil
		}
	case spillInterval:
		q, err := d.blob()
		if err != nil {
			return nil, err
		}
		m, err := d.signed()
		if err != nil {
			return nil, err
		}
		days, err := d.signed()
		if err != nil {
			return nil, err
		}
		micros, err := d.signed()
		return Interval{Months: m, Days: days, Microseconds: micros, Qualifier: string(q)}, err
	case spillVariant:
		meta, err := d.blob()
		if err != nil {
			return nil, err
		}
		value, err := d.blob()
		if err != nil {
			return nil, err
		}
		return variant.New(meta, value)
	case spillArray, spillStruct, spillMap:
		n, err := d.unsigned()
		if err != nil || n > uint64(len(d.data)) {
			return bad()
		}
		if tag == spillMap {
			if n > uint64(len(d.data))/2 {
				return bad()
			}
			out := make(MapValue, int(n))
			for i := range out {
				out[i].Key, err = d.value(depth + 1)
				if err == nil {
					out[i].Value, err = d.value(depth + 1)
				}
				if err != nil {
					return nil, err
				}
			}
			return out, nil
		}
		out := make([]any, int(n))
		for i := range out {
			out[i], err = d.value(depth + 1)
			if err != nil {
				return nil, err
			}
		}
		if tag == spillStruct {
			return StructValue(out), nil
		}
		return out, nil
	default:
		return bad()
	}
}

func encodeSpillRow(row Row) ([]byte, error) {
	return encodeSpillList(nil, spillArray, row, 0)
}

func decodeSpillRow(data []byte) (Row, error) {
	d := spillDecoder{data: data}
	v, err := d.value(0)
	if err != nil || len(d.data) != 0 {
		if err != nil {
			return nil, err
		}
		return nil, failure(InvalidOperation, "invalid spill data")
	}
	row, ok := v.([]any)
	if !ok {
		return nil, failure(InvalidOperation, "invalid spill row")
	}
	return Row(row), nil
}
