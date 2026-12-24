package icebergsql

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"
)

func isNumeric(k Kind) bool {
	return k == IntKind || k == LongKind || k == FloatKind || k == DoubleKind || k == DecimalKind
}
func isInteger(k Kind) bool { return k == IntKind || k == LongKind }
func isFloat(k Kind) bool   { return k == FloatKind || k == DoubleKind }

func decimalType(t Type) Type {
	if t.Kind == DecimalKind {
		return t
	}
	if t.Kind == IntKind {
		return Type{Kind: DecimalKind, Precision: 10}
	}
	return Type{Kind: DecimalKind, Precision: 20}
}

func commonType(a, b Type) (Type, error) {
	if a.Kind == NullKind {
		return b, nil
	}
	if b.Kind == NullKind {
		return a, nil
	}
	if a.String() == b.String() {
		return a, nil
	}
	if a.Kind == BinaryKind && b.Kind == BinaryKind {
		return Type{Kind: BinaryKind}, nil
	}
	if a.Kind == IntervalKind && b.Kind == IntervalKind {
		return commonIntervalType(a, b)
	}
	if isNumeric(a.Kind) && isNumeric(b.Kind) {
		if isFloat(a.Kind) || isFloat(b.Kind) {
			if a.Kind == DoubleKind || b.Kind == DoubleKind || a.Kind == DecimalKind || b.Kind == DecimalKind || a.Kind == LongKind || b.Kind == LongKind {
				return Type{Kind: DoubleKind}, nil
			}
			return Type{Kind: FloatKind}, nil
		}
		if a.Kind == DecimalKind || b.Kind == DecimalKind {
			a, b = decimalType(a), decimalType(b)
			scale := max(a.Scale, b.Scale)
			return Type{Kind: DecimalKind, Precision: min(38, max(a.Precision-a.Scale, b.Precision-b.Scale)+scale), Scale: scale}, nil
		}
		return Type{Kind: LongKind}, nil
	}
	if a.Kind == StringKind {
		if t, ok := stringCommonType(b); ok {
			return t, nil
		}
	}
	if b.Kind == StringKind {
		if t, ok := stringCommonType(a); ok {
			return t, nil
		}
	}
	if a.Kind == DateKind && (b.Kind == TimestampKind || b.Kind == TimestampTZKind) {
		return b, nil
	}
	if b.Kind == DateKind && (a.Kind == TimestampKind || a.Kind == TimestampTZKind) {
		return a, nil
	}
	if a.Kind == TimestampKind && b.Kind == TimestampTZKind || b.Kind == TimestampKind && a.Kind == TimestampTZKind {
		return Type{Kind: TimestampTZKind}, nil
	}
	if a.Kind == ArrayKind && b.Kind == ArrayKind && a.Element != nil && b.Element != nil {
		e, err := commonType(*a.Element, *b.Element)
		return Type{Kind: ArrayKind, Element: &e}, err
	}
	return Type{}, failure(InvalidArgument, "incompatible types %s and %s", a, b)
}

func stringCommonType(other Type) (Type, bool) {
	switch other.Kind {
	case IntKind, LongKind:
		return Type{Kind: LongKind}, true
	case FloatKind, DoubleKind, DecimalKind:
		return Type{Kind: DoubleKind}, true
	case BooleanKind, DateKind, TimestampKind, TimestampTZKind, TimestampNSKind, TimestampTZNSKind:
		return other, true
	}
	return Type{}, false
}

func castValue(v any, target Type) (any, error) {
	if v == nil {
		return nil, nil
	}
	bad := func() (any, error) { return nil, failure(InvalidCast, "cannot cast %T to %s", v, target) }
	switch target.Kind {
	case NullKind:
		return bad()
	case VariantKind:
		if x, ok := v.(Variant); ok && len(x.Bytes()) != 0 {
			return x.Clone(), nil
		}
		return bad()
	case GeometryKind, GeographyKind:
		data, ok := spatialBytes(v, target.Kind)
		if !ok {
			return bad()
		}
		if _, err := decodeSpatial(data); err != nil {
			return nil, err
		}
		return spatialValue(data, target.Kind), nil
	case BooleanKind:
		switch x := v.(type) {
		case bool:
			return x, nil
		case int64:
			return x != 0, nil
		case float64:
			return x != 0, nil
		case string:
			switch strings.ToLower(strings.TrimSpace(x)) {
			case "true", "t", "yes", "y", "1":
				return true, nil
			case "false", "f", "no", "n", "0":
				return false, nil
			}
		}
	case IntKind, LongKind:
		var n int64
		switch x := v.(type) {
		case int64:
			n = x
		case bool:
			if x {
				n = 1
			}
		case float64:
			if math.IsNaN(x) || x >= 9223372036854775808.0 || x < -9223372036854775808.0 {
				return nil, failure(Overflow, "%v is out of range for %s", x, target)
			}
			n = int64(x)
		case Decimal:
			q := new(big.Int).Quo(x.Unscaled(), pow10(x.scale))
			if !q.IsInt64() {
				return nil, failure(Overflow, "%s is out of range for %s", x, target)
			}
			n = q.Int64()
		case string:
			s := strings.TrimSpace(x)
			var err error
			n, err = strconv.ParseInt(s, 10, 64)
			if err != nil {
				if _, ok := errors.AsType[*strconv.NumError](err); ok && strings.Contains(err.Error(), "out of range") {
					return nil, failure(Overflow, "%q is out of range for %s", x, target)
				}
				return nil, failure(InvalidCast, "invalid %s: %q", target, x)
			}
		default:
			return bad()
		}
		if target.Kind == IntKind && (n < math.MinInt32 || n > math.MaxInt32) {
			return nil, failure(Overflow, "%d is out of range for int", n)
		}
		return n, nil
	case FloatKind, DoubleKind:
		var n float64
		switch x := v.(type) {
		case int64:
			n = float64(x)
		case float64:
			n = x
		case Decimal:
			f, _ := new(big.Rat).SetFrac(x.Unscaled(), pow10(x.scale)).Float64()
			n = f
		case string:
			var err error
			n, err = strconv.ParseFloat(strings.TrimSpace(x), 64)
			if err != nil {
				return nil, failure(InvalidCast, "invalid %s: %q", target, x)
			}
		case bool:
			if x {
				n = 1
			}
		default:
			return bad()
		}
		if target.Kind == FloatKind {
			n = float64(float32(n))
		}
		return n, nil
	case DecimalKind:
		if target.Precision < 1 || target.Precision > 38 || target.Scale < 0 || target.Scale > target.Precision {
			return bad()
		}
		var d Decimal
		switch x := v.(type) {
		case Decimal:
			d = x
		case int64:
			d = decimalFrom(big.NewInt(x), 0)
		case string:
			var err error
			d, err = ParseDecimal(x)
			if err != nil {
				return nil, err
			}
		case float64:
			if math.IsNaN(x) || math.IsInf(x, 0) {
				return bad()
			}
			s := strconv.FormatFloat(x, 'f', -1, 64)
			var err error
			d, err = ParseDecimal(s)
			if err != nil {
				return nil, err
			}
		default:
			return bad()
		}
		n := d.scaled(target.Scale)
		if decimalDigits(n) > target.Precision {
			return nil, failure(Overflow, "%s is out of range for %s", d, target)
		}
		return decimalFrom(n, target.Scale), nil
	case StringKind:
		switch v.(type) {
		case string, bool, int64, float64, Decimal, Date, Time, Timestamp, TimestampTZ, TimestampNS, TimestampTZNS, Interval, []byte:
			return valueString(v), nil
		}
	case IntervalKind:
		switch x := v.(type) {
		case Interval:
			return castInterval(x, target.Interval)
		case string:
			s := strings.TrimSpace(x)
			if len(s) >= 11 && strings.EqualFold(s[:10], "INTERVAL '") {
				end := strings.IndexByte(s[10:], '\'')
				if end < 0 || !strings.EqualFold(strings.TrimSpace(s[11+end:]), target.Interval) {
					return bad()
				}
				s = s[10 : 10+end]
			}
			return parseQualifiedInterval(s, target.Interval, 1)
		}
	case BinaryKind:
		var data []byte
		switch x := v.(type) {
		case []byte:
			data = x
		case string:
			data = []byte(x)
		default:
			return bad()
		}
		if target.Length > 0 && len(data) != target.Length {
			return nil, failure(InvalidCast, "binary length %d does not match %s", len(data), target)
		}
		return append([]byte(nil), data...), nil
	case DateKind:
		switch x := v.(type) {
		case Date:
			return x, nil
		case string:
			return ParseDate(strings.TrimSpace(x))
		case Timestamp:
			return Date(floorDiv(int64(x), 86400000000)), nil
		case TimestampTZ:
			return Date(floorDiv(int64(x), 86400000000)), nil
		}
	case TimestampKind, TimestampTZKind, TimestampNSKind, TimestampTZNSKind:
		var micros int64
		switch x := v.(type) {
		case string:
			if target.Kind == TimestampNSKind || target.Kind == TimestampTZNSKind {
				t, err := parseNanoTime(strings.TrimSpace(x))
				if err != nil {
					return nil, err
				}
				if target.Kind == TimestampNSKind {
					return TimestampNS(t.UnixNano()), nil
				}
				return TimestampTZNS(t.UnixNano()), nil
			}
			parsed, err := ParseTimestamp(x, target.Kind == TimestampTZKind)
			if err != nil {
				return nil, err
			}
			return parsed, nil
		case Date:
			micros = int64(x) * 86400000000
		case Timestamp:
			micros = int64(x)
		case TimestampTZ:
			micros = int64(x)
		case TimestampNS:
			if target.Kind == TimestampNSKind {
				return x, nil
			}
			if target.Kind == TimestampTZNSKind {
				return TimestampTZNS(x), nil
			}
			micros = floorDiv(int64(x), 1000)
		case TimestampTZNS:
			if target.Kind == TimestampNSKind {
				return TimestampNS(x), nil
			}
			if target.Kind == TimestampTZNSKind {
				return x, nil
			}
			micros = floorDiv(int64(x), 1000)
		default:
			return bad()
		}
		switch target.Kind {
		case TimestampKind:
			return Timestamp(micros), nil
		case TimestampTZKind:
			return TimestampTZ(micros), nil
		case TimestampNSKind:
			if micros > math.MaxInt64/1000 || micros < math.MinInt64/1000 {
				return nil, failure(Overflow, "timestamp out of range")
			}
			return TimestampNS(micros * 1000), nil
		default:
			if micros > math.MaxInt64/1000 || micros < math.MinInt64/1000 {
				return nil, failure(Overflow, "timestamp out of range")
			}
			return TimestampTZNS(micros * 1000), nil
		}
	case TimeKind:
		switch x := v.(type) {
		case Time:
			return x, nil
		case string:
			t, err := time.Parse("15:04:05.999999999", strings.TrimSpace(x))
			if err != nil {
				return bad()
			}
			return Time(int64(t.Hour())*microsPerHour + int64(t.Minute())*microsPerMinute +
				int64(t.Second())*microsPerSecond + int64(t.Nanosecond()/1000)), nil
		}
	case UUIDKind:
		if s, ok := v.(string); ok && validUUID(s) {
			return strings.ToLower(s), nil
		}
	case ArrayKind:
		if a, ok := v.([]any); ok && target.Element != nil {
			out := make([]any, len(a))
			for i, x := range a {
				y, err := castValue(x, *target.Element)
				if err != nil {
					return nil, err
				}
				out[i] = y
			}
			return out, nil
		}
	case StructKind:
		if a, ok := v.(StructValue); ok && len(a) == len(target.Fields) {
			out := make(StructValue, len(a))
			for i, x := range a {
				y, err := castValue(x, target.Fields[i].Type)
				if err != nil {
					return nil, err
				}
				out[i] = y
			}
			return out, nil
		}
	case MapKind:
		if a, ok := v.(MapValue); ok && target.Key != nil && target.Value != nil {
			out := make(MapValue, len(a))
			for i, x := range a {
				k, err := castValue(x.Key, *target.Key)
				if err != nil {
					return nil, err
				}
				if k == nil {
					return nil, failure(InvalidArgument, "map keys cannot be null")
				}
				y, err := castValue(x.Value, *target.Value)
				if err != nil {
					return nil, err
				}
				out[i] = MapEntry{k, y}
			}
			return out, nil
		}
	}
	return bad()
}

func parseNanoTime(s string) (time.Time, error) {
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02 15:04:05.999999999", "2006-01-02T15:04:05.999999999", "2006-01-02"} {
		if t, err := time.Parse(layout, s); err == nil {
			if t.Year() < 1678 || t.Year() > 2261 {
				return time.Time{}, failure(Overflow, "nanosecond timestamp out of range")
			}
			return t, nil
		}
	}
	return time.Time{}, failure(InvalidCast, "invalid timestamp %q", s)
}

func validUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i, c := range s {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return false
			}
			continue
		}
		if !strings.ContainsRune("0123456789abcdefABCDEF", c) {
			return false
		}
	}
	return true
}

func floorDiv(n, d int64) int64 {
	q, r := n/d, n%d
	if r != 0 && (r < 0) != (d < 0) {
		q--
	}
	return q
}

func compareValues(a, b any, typ Type) (int, error) {
	if a == nil || b == nil {
		return 0, failure(InvalidArgument, "cannot order null without a null policy")
	}
	x, err := castValue(a, typ)
	if err != nil {
		return 0, err
	}
	y, err := castValue(b, typ)
	if err != nil {
		return 0, err
	}
	switch v := x.(type) {
	case bool:
		other, err := valueAs[bool](y)
		if err != nil {
			return 0, err
		}
		if v == other {
			return 0, nil
		}
		if !v {
			return -1, nil
		}
		return 1, nil
	case int64:
		other, err := valueAs[int64](y)
		if err != nil {
			return 0, err
		}
		return cmpInt(v, other), nil
	case float64:
		other, err := valueAs[float64](y)
		if err != nil {
			return 0, err
		}
		if math.IsNaN(v) {
			if math.IsNaN(other) {
				return 0, nil
			}
			return 1, nil
		}
		if math.IsNaN(other) {
			return -1, nil
		}
		if v < other {
			return -1, nil
		}
		if v > other {
			return 1, nil
		}
		return 0, nil
	case Decimal:
		other, err := valueAs[Decimal](y)
		if err != nil {
			return 0, err
		}
		return v.compare(other), nil
	case string:
		other, err := valueAs[string](y)
		if err != nil {
			return 0, err
		}
		return strings.Compare(v, other), nil
	case []byte:
		other, err := valueAs[[]byte](y)
		if err != nil {
			return 0, err
		}
		return bytes.Compare(v, other), nil
	case Geometry, Geography:
		a, ok := spatialBytes(x, typ.Kind)
		if !ok {
			return 0, failure(InvalidArgument, "invalid spatial value")
		}
		b, ok := spatialBytes(y, typ.Kind)
		if !ok {
			return 0, failure(InvalidArgument, "invalid spatial value")
		}
		return bytes.Compare(a, b), nil
	case Date:
		other, err := valueAs[Date](y)
		if err != nil {
			return 0, err
		}
		return cmpInt(int64(v), int64(other)), nil
	case Time:
		other, err := valueAs[Time](y)
		if err != nil {
			return 0, err
		}
		return cmpInt(int64(v), int64(other)), nil
	case Timestamp:
		other, err := valueAs[Timestamp](y)
		if err != nil {
			return 0, err
		}
		return cmpInt(int64(v), int64(other)), nil
	case TimestampTZ:
		other, err := valueAs[TimestampTZ](y)
		if err != nil {
			return 0, err
		}
		return cmpInt(int64(v), int64(other)), nil
	case TimestampNS:
		other, err := valueAs[TimestampNS](y)
		if err != nil {
			return 0, err
		}
		return cmpInt(int64(v), int64(other)), nil
	case TimestampTZNS:
		other, err := valueAs[TimestampTZNS](y)
		if err != nil {
			return 0, err
		}
		return cmpInt(int64(v), int64(other)), nil
	case Interval:
		other, err := valueAs[Interval](y)
		if err != nil {
			return 0, err
		}
		if typ.Interval == calendarQualifier {
			if c := cmpInt(v.Months, other.Months); c != 0 {
				return c, nil
			}
			if c := cmpInt(v.Days, other.Days); c != 0 {
				return c, nil
			}
			return cmpInt(v.Microseconds, other.Microseconds), nil
		}
		if first, _, _ := intervalRange(typ.Interval); first < 2 {
			return cmpInt(v.Months, other.Months), nil
		}
		return cmpInt(v.Microseconds, other.Microseconds), nil
	case []any:
		other, err := valueAs[[]any](y)
		if err != nil {
			return 0, err
		}
		if typ.Element == nil {
			return 0, failure(InvalidArgument, "array has no element type")
		}
		for i := 0; i < min(len(v), len(other)); i++ {
			if v[i] == nil && other[i] == nil {
				continue
			}
			if v[i] == nil {
				return -1, nil
			}
			if other[i] == nil {
				return 1, nil
			}
			c, err := compareValues(v[i], other[i], *typ.Element)
			if err != nil || c != 0 {
				return c, err
			}
		}
		return cmpInt(int64(len(v)), int64(len(other))), nil
	case StructValue:
		other, err := valueAs[StructValue](y)
		if err != nil {
			return 0, err
		}
		for i, f := range typ.Fields {
			if v[i] == nil && other[i] == nil {
				continue
			}
			if v[i] == nil {
				return -1, nil
			}
			if other[i] == nil {
				return 1, nil
			}
			c, err := compareValues(v[i], other[i], f.Type)
			if err != nil || c != 0 {
				return c, err
			}
		}
		return 0, nil
	}
	return 0, failure(Unsupported, "type %s is not orderable", typ)
}

func cmpInt(a, b int64) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

func typeMismatch(op string, types ...Type) error {
	s := make([]string, len(types))
	for i, t := range types {
		s[i] = fmt.Sprint(t)
	}
	return failure(InvalidArgument, "%s does not accept (%s)", op, strings.Join(s, ", "))
}
