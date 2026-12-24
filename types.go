package icebergsql

import (
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/parquet/variant"
)

// Kind identifies a SQL type.
type Kind string

const (
	NullKind          Kind = "null"
	BooleanKind       Kind = "boolean"
	IntKind           Kind = "int"
	LongKind          Kind = "bigint"
	FloatKind         Kind = "float"
	DoubleKind        Kind = "double"
	StringKind        Kind = "string"
	BinaryKind        Kind = "binary"
	DecimalKind       Kind = "decimal"
	DateKind          Kind = "date"
	TimeKind          Kind = "time"
	TimestampKind     Kind = "timestamp_ntz"
	TimestampTZKind   Kind = "timestamp"
	TimestampNSKind   Kind = "timestamp_ns"
	TimestampTZNSKind Kind = "timestamptz_ns"
	IntervalKind      Kind = "interval"
	UUIDKind          Kind = "uuid"
	VariantKind       Kind = "variant"
	GeometryKind      Kind = "geometry"
	GeographyKind     Kind = "geography"
	ArrayKind         Kind = "array"
	MapKind           Kind = "map"
	StructKind        Kind = "struct"
)

// Type describes a scalar or nested SQL type. Decimal precision is at most 38.
type Type struct {
	Kind      Kind
	Precision int
	Scale     int
	Length    int
	Interval  string
	CRS       string
	Algorithm string
	Element   *Type
	Key       *Type
	Value     *Type
	Fields    []Column
}

// Column describes a named output or table field.
type Column struct {
	Name       string
	Type       Type
	Nullable   bool
	HasDefault bool
	Default    any
}

func (t Type) String() string {
	switch t.Kind {
	case IntervalKind:
		if t.Interval == "" || t.Interval == calendarQualifier {
			return "interval"
		}
		return "interval " + t.Interval
	case DecimalKind:
		return fmt.Sprintf("decimal(%d,%d)", t.Precision, t.Scale)
	case BinaryKind:
		if t.Length > 0 {
			return fmt.Sprintf("fixed(%d)", t.Length)
		}
	case GeometryKind, GeographyKind:
		crs := strings.TrimSpace(t.CRS)
		algorithm := strings.ToLower(strings.TrimSpace(t.Algorithm))
		if crs == defaultSpatialCRS {
			crs = ""
		}
		if algorithm == "spherical" {
			algorithm = ""
		}
		if t.Kind == GeometryKind {
			algorithm = ""
		}
		if crs == "" && algorithm == "" {
			return string(t.Kind)
		}
		if crs == "" {
			crs = defaultSpatialCRS
		}
		quote := func(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
		if algorithm != "" {
			return string(t.Kind) + "(" + quote(crs) + "," + quote(algorithm) + ")"
		}
		return string(t.Kind) + "(" + quote(crs) + ")"
	case ArrayKind:
		if t.Element != nil {
			return "array<" + t.Element.String() + ">"
		}
	case MapKind:
		if t.Key != nil && t.Value != nil {
			return "map<" + t.Key.String() + "," + t.Value.String() + ">"
		}
	case StructKind:
		parts := make([]string, len(t.Fields))
		for i, f := range t.Fields {
			parts[i] = f.Name + ":" + f.Type.String()
		}
		return "struct<" + strings.Join(parts, ",") + ">"
	}
	return string(t.Kind)
}

// Row contains values in column order. Integers use int64, floating-point
// values use float64, and null is nil.
type Row []any

// Variant is a Parquet Variant value. ParseVariant constructs one from JSON.
type Variant = variant.Value

// Date is the number of days since 1970-01-01.
type Date int32

// Time is the number of microseconds since midnight.
type Time int64

// Timestamp is a wall-clock timestamp in microseconds since the Unix epoch.
type Timestamp int64

// TimestampTZ is an instant in microseconds since the Unix epoch.
type TimestampTZ int64

// TimestampNS and TimestampTZNS preserve nanosecond precision.
type TimestampNS int64
type TimestampTZNS int64

func ParseDate(s string) (Date, error) {
	t, err := time.Parse("2006-01-02", s)
	if err != nil {
		return 0, failure(InvalidCast, "invalid date %q", s)
	}
	days := t.Unix() / 86400
	if days < math.MinInt32 || days > math.MaxInt32 {
		return 0, failure(Overflow, "date out of range: %s", s)
	}
	return Date(days), nil
}

func (d Date) String() string {
	return time.Unix(int64(d)*86400, 0).UTC().Format("2006-01-02")
}

func ParseTimestamp(s string, withZone bool) (any, error) {
	s = strings.TrimSpace(s)
	var t time.Time
	var err error
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02 15:04:05.999999999Z07:00", "2006-01-02 15:04:05.999999999", "2006-01-02T15:04:05.999999999", "2006-01-02"} {
		t, err = time.Parse(layout, s)
		if err == nil {
			break
		}
	}
	if err != nil {
		return nil, failure(InvalidCast, "invalid timestamp %q", s)
	}
	if withZone {
		return TimestampTZ(t.UnixMicro()), nil
	}
	wall := time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
	return Timestamp(wall.UnixMicro()), nil
}

// Decimal stores an exact base-ten value. Its zero value is zero.
type Decimal struct {
	coefficient big.Int
	scale       int
}

func ParseDecimal(s string) (Decimal, error) {
	s = strings.TrimSpace(s)
	negative := false
	if len(s) > 0 && (s[0] == '-' || s[0] == '+') {
		negative = s[0] == '-'
		s = s[1:]
	}
	parts := strings.Split(s, ".")
	if len(parts) > 2 || len(s) == 0 {
		return Decimal{}, failure(InvalidCast, "invalid decimal")
	}
	digits := strings.Join(parts, "")
	if digits == "" {
		return Decimal{}, failure(InvalidCast, "invalid decimal")
	}
	for _, c := range digits {
		if c < '0' || c > '9' {
			return Decimal{}, failure(InvalidCast, "invalid decimal")
		}
	}
	scale := 0
	if len(parts) == 2 {
		scale = len(parts[1])
	}
	if scale > 38 {
		return Decimal{}, failure(Overflow, "decimal scale exceeds 38")
	}
	digits = strings.TrimLeft(digits, "0")
	if digits == "" {
		digits = "0"
	}
	if len(digits) > 38 {
		return Decimal{}, failure(Overflow, "decimal precision exceeds 38")
	}
	var d Decimal
	d.scale = scale
	d.coefficient.SetString(digits, 10)
	if negative {
		d.coefficient.Neg(&d.coefficient)
	}
	if decimalDigits(&d.coefficient) > 38 {
		return Decimal{}, failure(Overflow, "decimal precision exceeds 38")
	}
	return d, nil
}

func (d Decimal) Scale() int         { return d.scale }
func (d Decimal) Unscaled() *big.Int { return new(big.Int).Set(&d.coefficient) }
func (d Decimal) String() string {
	digits := new(big.Int).Abs(&d.coefficient).String()
	if d.scale > 0 {
		if len(digits) <= d.scale {
			digits = strings.Repeat("0", d.scale-len(digits)+1) + digits
		}
		at := len(digits) - d.scale
		digits = digits[:at] + "." + digits[at:]
	}
	if d.coefficient.Sign() < 0 {
		digits = "-" + digits
	}
	return digits
}

func decimalDigits(n *big.Int) int { return len(new(big.Int).Abs(n).String()) }
func pow10(n int) *big.Int         { return new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n)), nil) }

func decimalFrom(n *big.Int, scale int) Decimal {
	var d Decimal
	d.coefficient.Set(n)
	d.scale = scale
	return d
}

func (d Decimal) scaled(scale int) *big.Int {
	n := d.Unscaled()
	if scale > d.scale {
		n.Mul(n, pow10(scale-d.scale))
	}
	if scale < d.scale {
		div := pow10(d.scale - scale)
		q, r := new(big.Int), new(big.Int)
		q.QuoRem(n, div, r)
		r.Abs(r).Lsh(r, 1)
		if r.Cmp(div) >= 0 {
			if n.Sign() < 0 {
				q.Sub(q, big.NewInt(1))
			} else {
				q.Add(q, big.NewInt(1))
			}
		}
		n = q
	}
	return n
}

func (d Decimal) compare(other Decimal) int {
	scale := max(d.scale, other.scale)
	return d.scaled(scale).Cmp(other.scaled(scale))
}

// MapValue retains keys of any supported SQL type.
type MapValue []MapEntry
type MapEntry struct{ Key, Value any }

// StructValue contains fields in schema order.
type StructValue []any

func valueType(v any) Type {
	switch x := v.(type) {
	case nil:
		return Type{Kind: NullKind}
	case bool:
		return Type{Kind: BooleanKind}
	case int8, int16, int32, int:
		return Type{Kind: IntKind}
	case int64, uint, uint8, uint16, uint32, uint64:
		return Type{Kind: LongKind}
	case float32:
		return Type{Kind: FloatKind}
	case float64:
		return Type{Kind: DoubleKind}
	case string:
		return Type{Kind: StringKind}
	case []byte:
		return Type{Kind: BinaryKind}
	case Geometry:
		return Type{Kind: GeometryKind}
	case Geography:
		return Type{Kind: GeographyKind}
	case Decimal:
		return Type{Kind: DecimalKind, Precision: max(decimalDigits(&x.coefficient), x.scale), Scale: x.scale}
	case Date:
		return Type{Kind: DateKind}
	case Time:
		return Type{Kind: TimeKind}
	case Timestamp:
		return Type{Kind: TimestampKind}
	case TimestampTZ:
		return Type{Kind: TimestampTZKind}
	case TimestampNS:
		return Type{Kind: TimestampNSKind}
	case TimestampTZNS:
		return Type{Kind: TimestampTZNSKind}
	case Interval:
		return Type{Kind: IntervalKind, Interval: x.Qualifier}
	case Variant:
		return Type{Kind: VariantKind}
	default:
		return Type{}
	}
}

func normalizeValue(v any) (any, error) {
	switch x := v.(type) {
	case Variant:
		if len(x.Bytes()) == 0 {
			return nil, failure(InvalidArgument, "invalid variant")
		}
		return x.Clone(), nil
	case Geometry, Geography:
		return copyValue(v), nil
	case nil, bool, string, []byte, int64, float64, Decimal, Date, Time, Timestamp, TimestampTZ, TimestampNS, TimestampTZNS, Interval, MapValue, StructValue, []any:
		return v, nil
	case int:
		return int64(x), nil
	case int8:
		return int64(x), nil
	case int16:
		return int64(x), nil
	case int32:
		return int64(x), nil
	case uint8:
		return int64(x), nil
	case uint16:
		return int64(x), nil
	case uint32:
		return int64(x), nil
	case uint:
		if uint64(x) > math.MaxInt64 {
			return nil, failure(Overflow, "integer out of range")
		}
		return int64(x), nil
	case uint64:
		if x > math.MaxInt64 {
			return nil, failure(Overflow, "integer out of range")
		}
		return int64(x), nil
	case float32:
		return float64(x), nil
	case time.Time:
		return TimestampTZ(x.UnixMicro()), nil
	default:
		return nil, failure(InvalidArgument, "unsupported value type %T", v)
	}
}

func valueString(v any) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case bool:
		return strings.ToLower(strconv.FormatBool(x))
	case int64:
		return strconv.FormatInt(x, 10)
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64)
	case []byte:
		return string(x)
	case Timestamp:
		return time.UnixMicro(int64(x)).UTC().Format("2006-01-02 15:04:05.999999")
	case TimestampTZ:
		return time.UnixMicro(int64(x)).UTC().Format("2006-01-02 15:04:05.999999")
	default:
		return fmt.Sprint(x)
	}
}
