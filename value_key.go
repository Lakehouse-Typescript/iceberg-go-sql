package icebergsql

import (
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
)

func valueKey(v any) string {
	var b strings.Builder
	var write func(any)
	write = func(x any) {
		switch y := x.(type) {
		case nil:
			b.WriteString("n;")
		case bool:
			if y {
				b.WriteString("b1;")
			} else {
				b.WriteString("b0;")
			}
		case int64:
			b.WriteString("i" + strconv.FormatInt(y, 10) + ";")
		case float64:
			if math.IsNaN(y) {
				b.WriteString("fNaN;")
			} else if y == 0 {
				b.WriteString("f0;")
			} else {
				b.WriteString("f" + strconv.FormatUint(math.Float64bits(y), 16) + ";")
			}
		case Decimal:
			n, scale := y.Unscaled(), y.scale
			for scale > 0 && new(big.Int).Rem(n, big.NewInt(10)).Sign() == 0 {
				n.Quo(n, big.NewInt(10))
				scale--
			}
			b.WriteString("d" + n.String() + "/" + strconv.Itoa(scale) + ";")
		case string:
			b.WriteString("s" + strconv.Itoa(len(y)) + ":" + y)
		case []byte:
			b.WriteString("x" + strconv.Itoa(len(y)) + ":")
			b.Write(y)
		case Geometry:
			b.WriteString("g" + strconv.Itoa(len(y)) + ":")
			b.Write(y)
		case Geography:
			b.WriteString("h" + strconv.Itoa(len(y)) + ":")
			b.Write(y)
		case Date:
			b.WriteString("D" + strconv.FormatInt(int64(y), 10) + ";")
		case Time:
			b.WriteString("T" + strconv.FormatInt(int64(y), 10) + ";")
		case Timestamp:
			b.WriteString("t" + strconv.FormatInt(int64(y), 10) + ";")
		case TimestampTZ:
			b.WriteString("z" + strconv.FormatInt(int64(y), 10) + ";")
		case TimestampNS:
			b.WriteString("N" + strconv.FormatInt(int64(y), 10) + ";")
		case TimestampTZNS:
			b.WriteString("Z" + strconv.FormatInt(int64(y), 10) + ";")
		case Interval:
			if y.Qualifier == calendarQualifier {
				b.WriteString("C" + strconv.FormatInt(y.Months, 10) + "/" + strconv.FormatInt(y.Days, 10) + "/" + strconv.FormatInt(y.Microseconds, 10) + ";")
			} else if first, _, _ := intervalRange(y.Qualifier); first < 2 {
				b.WriteString("M" + strconv.FormatInt(y.Months, 10) + ";")
			} else {
				b.WriteString("I" + strconv.FormatInt(y.Microseconds, 10) + ";")
			}
		case []any:
			b.WriteByte('[')
			for _, v := range y {
				write(v)
			}
			b.WriteByte(']')
		case StructValue:
			b.WriteByte('{')
			for _, v := range y {
				write(v)
			}
			b.WriteByte('}')
		case Row:
			b.WriteByte('(')
			for _, v := range y {
				write(v)
			}
			b.WriteByte(')')
		case MapValue:
			b.WriteByte('m')
			for _, v := range y {
				write(v.Key)
				write(v.Value)
			}
			b.WriteByte(';')
		default:
			fmt.Fprintf(&b, "%T:%v;", x, x)
		}
	}
	write(v)
	return b.String()
}
