package icebergsql

import (
	"fmt"
	"math"
	"math/big"
	"strings"
	"time"
)

const (
	microsPerSecond int64 = 1_000_000
	microsPerMinute       = 60 * microsPerSecond
	microsPerHour         = 60 * microsPerMinute
	microsPerDay          = 24 * microsPerHour
)

// Interval represents an ANSI or calendar interval. Qualifier is a lowercase
// SQL field range or "calendar". Calendar intervals use all three components.
type Interval struct {
	Months       int64
	Days         int64
	Microseconds int64
	Qualifier    string
}

var intervalFields = map[string]int{
	"year": 0, "month": 1, "day": 2, "hour": 3, "minute": 4, "second": 5,
}

var intervalUnits = map[string]int64{
	"year": 12, "month": 1, "week": 7 * microsPerDay, "day": microsPerDay,
	"hour": microsPerHour, "minute": microsPerMinute, "second": microsPerSecond,
	"millisecond": 1000, "microsecond": 1,
}

func intervalRange(q string) (int, int, bool) {
	parts := strings.Split(strings.ToLower(q), " to ")
	if len(parts) < 1 || len(parts) > 2 {
		return 0, 0, false
	}
	first, ok := intervalFields[parts[0]]
	if !ok {
		return 0, 0, false
	}
	last := first
	if len(parts) == 2 {
		last, ok = intervalFields[parts[1]]
		if !ok || last <= first || (first < 2) != (last < 2) {
			return 0, 0, false
		}
	}
	return first, last, true
}

func intervalQualifier(first, last int) string {
	names := [...]string{"year", "month", "day", "hour", "minute", "second"}
	if first == last {
		return names[first]
	}
	return names[first] + " to " + names[last]
}

func intervalUnitQualifier(unit string) (string, bool) {
	unit = strings.TrimSuffix(strings.ToLower(unit), "s")
	switch unit {
	case "week":
		return "day", true
	case "millisecond", "microsecond":
		return "second", true
	}
	_, ok := intervalFields[unit]
	return unit, ok
}

func checkedInterval(n *big.Int, q string) (Interval, error) {
	first, _, ok := intervalRange(q)
	if !ok {
		return Interval{}, failure(InvalidArgument, "invalid interval qualifier %q", q)
	}
	if !n.IsInt64() || first < 2 && (n.Cmp(big.NewInt(math.MinInt32)) < 0 || n.Cmp(big.NewInt(math.MaxInt32)) > 0) {
		return Interval{}, failure(Overflow, "interval out of range")
	}
	out := Interval{Qualifier: q}
	if first < 2 {
		out.Months = n.Int64()
	} else {
		out.Microseconds = n.Int64()
	}
	return out, nil
}

func intervalNumber(s string, fractional bool) (*big.Rat, error) {
	if len(s) == 0 || len(s) > 80 {
		return nil, failure(InvalidCast, "invalid interval value")
	}
	d, err := ParseDecimal(s)
	if err != nil || !fractional && d.scale != 0 {
		return nil, failure(InvalidCast, "invalid interval value %q", s)
	}
	return new(big.Rat).SetFrac(d.Unscaled(), pow10(d.scale)), nil
}

func intervalFromUnits(parts []string) (Interval, error) {
	if len(parts) == 0 || len(parts)%2 != 0 {
		return Interval{}, failure(InvalidCast, "invalid interval")
	}
	first, last := 6, -1
	total := new(big.Int)
	for i := 0; i < len(parts); i += 2 {
		unit := strings.TrimSuffix(strings.ToLower(parts[i+1]), "s")
		factor, ok := intervalUnits[unit]
		q, valid := intervalUnitQualifier(unit)
		if !ok || !valid {
			return Interval{}, failure(InvalidCast, "invalid interval unit %q", unit)
		}
		field, _, _ := intervalRange(q)
		if last >= 0 && (first < 2) != (field < 2) {
			return Interval{}, failure(InvalidArgument, "year-month and day-time interval units cannot be mixed")
		}
		first, last = min(first, field), max(last, field)
		n, err := intervalNumber(parts[i], unit == "second")
		if err != nil {
			return Interval{}, err
		}
		n.Mul(n, new(big.Rat).SetInt64(factor))
		// Spark truncates fractional seconds to microseconds.
		total.Add(total, new(big.Int).Quo(n.Num(), n.Denom()))
	}
	return checkedInterval(total, intervalQualifier(first, last))
}

func parseQualifiedInterval(s, q string, sign int) (Interval, error) {
	first, last, ok := intervalRange(q)
	if !ok {
		return Interval{}, failure(InvalidCast, "invalid interval qualifier %q", q)
	}
	s = strings.TrimSpace(s)
	if strings.HasPrefix(s, "-") || strings.HasPrefix(s, "+") {
		if s[0] == '-' {
			sign = -sign
		}
		s = s[1:]
	}
	var parts []string
	switch first {
	case last:
		parts = []string{s}
	case 0:
		parts = strings.Split(s, "-")
	case 2:
		dayAndTime := strings.Fields(s)
		if len(dayAndTime) != 2 {
			return Interval{}, failure(InvalidCast, "invalid %s interval %q", q, s)
		}
		parts = append(parts, dayAndTime[0])
		parts = append(parts, strings.Split(dayAndTime[1], ":")...)
	default:
		parts = strings.Split(s, ":")
	}
	if len(parts) != last-first+1 {
		return Interval{}, failure(InvalidCast, "invalid %s interval %q", q, s)
	}
	factors := [...]int64{12, 1, microsPerDay, microsPerHour, microsPerMinute, microsPerSecond}
	total := new(big.Int)
	for i, part := range parts {
		field := first + i
		if strings.HasPrefix(part, "-") || strings.HasPrefix(part, "+") {
			return Interval{}, failure(InvalidCast, "invalid %s interval %q", q, s)
		}
		n, err := intervalNumber(part, field == 5)
		if err != nil {
			return Interval{}, err
		}
		if i > 0 {
			limit := int64(60)
			switch field {
			case 1:
				limit = 12
			case 3:
				limit = 24
			}
			if n.Cmp(new(big.Rat).SetInt64(limit)) >= 0 {
				return Interval{}, failure(InvalidCast, "invalid %s interval %q", q, s)
			}
		}
		n.Mul(n, new(big.Rat).SetInt64(factors[field]))
		total.Add(total, new(big.Int).Quo(n.Num(), n.Denom()))
	}
	if sign < 0 {
		total.Neg(total)
	}
	return checkedInterval(total, q)
}

func (v Interval) String() string {
	if v.Qualifier == calendarQualifier {
		return calendarString(v)
	}
	first, last, ok := intervalRange(v.Qualifier)
	if !ok {
		return "INTERVAL"
	}
	n := big.NewInt(v.Microseconds)
	if first < 2 {
		n.SetInt64(v.Months)
	}
	sign := ""
	if n.Sign() < 0 {
		sign = "-"
		n.Abs(n)
	}
	factors := [...]int64{12, 1, microsPerDay, microsPerHour, microsPerMinute, microsPerSecond}
	parts := make([]string, 0, last-first+1)
	for field := first; field <= last; field++ {
		factor := big.NewInt(factors[field])
		if field == 5 {
			whole, fraction := new(big.Int), new(big.Int)
			whole.QuoRem(n, factor, fraction)
			part := fmt.Sprintf("%02d", whole.Int64())
			if fraction.Sign() != 0 {
				part += "." + strings.TrimRight(fmt.Sprintf("%06d", fraction.Int64()), "0")
			}
			parts = append(parts, part)
			break
		}
		whole, remainder := new(big.Int), new(big.Int)
		whole.QuoRem(n, factor, remainder)
		part := whole.String()
		if field >= 3 {
			part = fmt.Sprintf("%02d", whole.Int64())
		}
		parts = append(parts, part)
		n = remainder
	}
	var b strings.Builder
	b.WriteString(sign)
	for i, part := range parts {
		if i > 0 {
			switch {
			case first == 0:
				b.WriteByte('-')
			case first == 2 && i == 1:
				b.WriteByte(' ')
			default:
				b.WriteByte(':')
			}
		}
		b.WriteString(part)
	}
	return "INTERVAL '" + b.String() + "' " + strings.ToUpper(v.Qualifier)
}

func commonIntervalType(a, b Type) (Type, error) {
	if a.Interval == calendarQualifier || b.Interval == calendarQualifier {
		if a.Interval == b.Interval {
			return a, nil
		}
		return Type{}, failure(InvalidArgument, "incompatible types %s and %s", a, b)
	}
	af, al, aok := intervalRange(a.Interval)
	bf, bl, bok := intervalRange(b.Interval)
	if !aok || !bok || (af < 2) != (bf < 2) {
		return Type{}, failure(InvalidArgument, "incompatible types %s and %s", a, b)
	}
	return Type{Kind: IntervalKind, Interval: intervalQualifier(min(af, bf), max(al, bl))}, nil
}

func castInterval(v Interval, q string) (Interval, error) {
	if v.Qualifier == calendarQualifier && q == calendarQualifier {
		return v, nil
	}
	from, _, ok := intervalRange(v.Qualifier)
	to, end, valid := intervalRange(q)
	if !ok || !valid || (from < 2) != (to < 2) {
		return Interval{}, failure(InvalidCast, "cannot cast interval %s to %s", v.Qualifier, q)
	}
	n := v.Microseconds
	factor := [...]int64{12, 1, microsPerDay, microsPerHour, microsPerMinute, 1}
	if to < 2 {
		n = v.Months
	}
	n = n / factor[end] * factor[end]
	return checkedInterval(big.NewInt(n), q)
}

func intervalBinary(op string, a, b Interval, t Type) (Interval, error) {
	if a.Qualifier == calendarQualifier && b.Qualifier == calendarQualifier {
		return calendarBinary(op, a, b)
	}
	if a.Qualifier == calendarQualifier || b.Qualifier == calendarQualifier {
		return Interval{}, failure(InvalidArgument, "incompatible intervals")
	}
	af, _, aok := intervalRange(a.Qualifier)
	bf, _, bok := intervalRange(b.Qualifier)
	if !aok || !bok || (af < 2) != (bf < 2) {
		return Interval{}, failure(InvalidArgument, "incompatible intervals")
	}
	x, y := a.Microseconds, b.Microseconds
	if af < 2 {
		x, y = a.Months, b.Months
	}
	n := big.NewInt(x)
	if op == "+" {
		n.Add(n, big.NewInt(y))
	} else {
		n.Sub(n, big.NewInt(y))
	}
	return checkedInterval(n, t.Interval)
}

func negateInterval(v Interval) (Interval, error) {
	if v.Qualifier == calendarQualifier {
		return calendarBinary("-", Interval{}, v)
	}
	first, _, ok := intervalRange(v.Qualifier)
	if !ok {
		return Interval{}, failure(InvalidArgument, "invalid interval")
	}
	n := big.NewInt(v.Microseconds)
	if first < 2 {
		n.SetInt64(v.Months)
	}
	return checkedInterval(n.Neg(n), v.Qualifier)
}

func scaleInterval(v Interval, factor any, divide bool) (Interval, error) {
	if v.Qualifier == calendarQualifier {
		return scaleCalendar(v, factor, divide)
	}
	first, _, ok := intervalRange(v.Qualifier)
	if !ok {
		return Interval{}, failure(InvalidArgument, "invalid interval")
	}
	n := v.Microseconds
	q := "day to second"
	if first < 2 {
		n, q = v.Months, "year to month"
	}
	r, err := asRat(factor)
	if err != nil {
		return Interval{}, err
	}
	result := new(big.Rat).SetInt64(n)
	if divide {
		if r.Sign() == 0 {
			return Interval{}, failure(DivisionByZero, "division by zero")
		}
		result.Quo(result, r)
	} else {
		result.Mul(result, r)
	}
	return checkedInterval(roundRat(result, 0), q)
}

func isTimestamp(k Kind) bool {
	return k == TimestampKind || k == TimestampTZKind || k == TimestampNSKind || k == TimestampTZNSKind
}

func intervalArithmeticType(op string, a, b Type) (Type, bool, error) {
	ai, bi := a.Kind == IntervalKind, b.Kind == IntervalKind
	if a.Kind == NullKind || b.Kind == NullKind {
		if ai || bi {
			t := a
			if bi {
				t = b
			}
			switch {
			case op == "+" || op == "-":
				return t, true, nil
			case op == "*" || op == "/" && ai:
				if t.Interval == calendarQualifier {
					return t, true, nil
				}
				first, _, ok := intervalRange(t.Interval)
				if !ok {
					return Type{}, true, failure(InvalidArgument, "invalid interval")
				}
				t.Interval = "day to second"
				if first < 2 {
					t.Interval = "year to month"
				}
				return t, true, nil
			default:
				return Type{}, true, typeMismatch(op, a, b)
			}
		}
		if a.Kind == DateKind && b.Kind == NullKind && (op == "+" || op == "-") ||
			a.Kind == NullKind && b.Kind == DateKind && op == "+" {
			return Type{Kind: DateKind}, true, nil
		}
		if op == "-" && a.Kind == NullKind && b.Kind == DateKind {
			return Type{Kind: IntervalKind, Interval: "day"}, true, nil
		}
		if op == "-" && (isTimestamp(a.Kind) && b.Kind == NullKind || a.Kind == NullKind && isTimestamp(b.Kind)) {
			return Type{Kind: IntervalKind, Interval: "day to second"}, true, nil
		}
	}
	if !ai && !bi && a.Kind != DateKind && b.Kind != DateKind && !isTimestamp(a.Kind) && !isTimestamp(b.Kind) {
		return Type{}, false, nil
	}
	if ai && bi && (op == "+" || op == "-") {
		t, err := commonIntervalType(a, b)
		return t, true, err
	}
	if op == "*" && (ai && isNumeric(b.Kind) || bi && isNumeric(a.Kind)) || op == "/" && ai && isNumeric(b.Kind) {
		q := a.Interval
		if bi {
			q = b.Interval
		}
		if q == calendarQualifier {
			return Type{Kind: IntervalKind, Interval: q}, true, nil
		}
		first, _, ok := intervalRange(q)
		if !ok {
			return Type{}, true, failure(InvalidArgument, "invalid interval")
		}
		if first < 2 {
			q = "year to month"
		} else {
			q = "day to second"
		}
		return Type{Kind: IntervalKind, Interval: q}, true, nil
	}
	if op == "+" && ai && (b.Kind == DateKind || isTimestamp(b.Kind)) {
		a, b, bi = b, a, ai
	}
	if (op == "+" || op == "-") && (a.Kind == DateKind || isTimestamp(a.Kind)) && bi {
		if b.Interval == calendarQualifier {
			return a, true, nil
		}
		first, last, ok := intervalRange(b.Interval)
		if !ok {
			return Type{}, true, failure(InvalidArgument, "invalid interval")
		}
		if a.Kind == DateKind && first >= 2 && last > 2 {
			return Type{Kind: TimestampTZKind}, true, nil
		}
		return a, true, nil
	}
	if op == "-" && a.Kind == DateKind && b.Kind == DateKind {
		return Type{Kind: IntervalKind, Interval: "day"}, true, nil
	}
	if op == "-" && (isTimestamp(a.Kind) && (isTimestamp(b.Kind) || b.Kind == DateKind) || a.Kind == DateKind && isTimestamp(b.Kind)) {
		return Type{Kind: IntervalKind, Interval: "day to second"}, true, nil
	}
	if op == "+" && isInteger(a.Kind) && b.Kind == DateKind {
		return b, true, nil
	}
	if (op == "+" || op == "-") && a.Kind == DateKind && isInteger(b.Kind) {
		return a, true, nil
	}
	return Type{}, true, typeMismatch(op, a, b)
}

func intervalArithmetic(op string, a, b any, t Type) (any, error) {
	if x, ok := a.(Interval); ok {
		if y, ok := b.(Interval); ok {
			return intervalBinary(op, x, y, t)
		}
		if op == "*" || op == "/" {
			return scaleInterval(x, b, op == "/")
		}
		if op == "+" {
			return addTemporalInterval(b, x, false, t)
		}
	}
	if y, ok := b.(Interval); ok {
		if op == "*" {
			return scaleInterval(y, a, false)
		}
		return addTemporalInterval(a, y, op == "-", t)
	}
	if t.Kind == IntervalKind {
		x, err := temporalTime(a)
		if err != nil {
			return nil, err
		}
		y, err := temporalTime(b)
		if err != nil {
			return nil, err
		}
		n := new(big.Int).Sub(big.NewInt(x.Unix()), big.NewInt(y.Unix()))
		n.Mul(n, big.NewInt(microsPerSecond))
		n.Add(n, big.NewInt(int64(x.Nanosecond()/1000-y.Nanosecond()/1000)))
		return checkedInterval(n, t.Interval)
	}
	if d, ok := b.(Date); ok && op == "+" {
		a, b = d, a
	}
	d, ok := a.(Date)
	if !ok {
		return nil, failure(InvalidArgument, "invalid date arithmetic")
	}
	n, err := castAs[int64](b, Type{Kind: LongKind})
	if err != nil {
		return nil, err
	}
	days := big.NewInt(n)
	if op == "-" {
		days.Neg(days)
	}
	days.Add(days, big.NewInt(int64(d)))
	if !days.IsInt64() || days.Int64() < math.MinInt32 || days.Int64() > math.MaxInt32 {
		return nil, failure(Overflow, "date out of range")
	}
	return Date(days.Int64()), nil
}

func addTemporalInterval(value any, v Interval, subtract bool, typ Type) (any, error) {
	t, err := temporalTime(value)
	if err != nil {
		return nil, err
	}
	first, _, ok := intervalRange(v.Qualifier)
	calendar := v.Qualifier == calendarQualifier
	if !ok && !calendar {
		return nil, failure(InvalidArgument, "invalid interval")
	}
	if calendar && typ.Kind == DateKind && v.Microseconds != 0 {
		return nil, failure(InvalidArgument, "date addition requires zero interval microseconds")
	}
	if first < 2 || calendar {
		months := v.Months
		if subtract {
			months = -months
		}
		y, m, day := t.Date()
		total := int64(y)*12 + int64(m) - 1 + months
		year := floorDiv(total, 12)
		month := time.Month(total - year*12 + 1)
		// Clamp to the last day of the target month.
		last := time.Date(int(year), month+1, 0, 0, 0, 0, 0, time.UTC).Day()
		t = time.Date(int(year), month, min(day, last), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
		if calendar {
			days := v.Days
			if subtract {
				days = -days
			}
			t = t.AddDate(0, 0, int(days))
		}
	}
	if first >= 2 || calendar {
		n := big.NewInt(v.Microseconds)
		if subtract {
			n.Neg(n)
		}
		n.Mul(n, big.NewInt(1000))
		n.Add(n, big.NewInt(int64(t.Nanosecond())))
		seconds, nanos := new(big.Int), new(big.Int)
		seconds.DivMod(n, big.NewInt(1_000_000_000), nanos)
		seconds.Add(seconds, big.NewInt(t.Unix()))
		if !seconds.IsInt64() {
			return nil, failure(Overflow, "timestamp out of range")
		}
		t = time.Unix(seconds.Int64(), nanos.Int64()).UTC()
	}
	if typ.Kind == DateKind {
		days := floorDiv(t.Unix(), 86400)
		if days < math.MinInt32 || days > math.MaxInt32 {
			return nil, failure(Overflow, "date out of range")
		}
		return Date(days), nil
	}
	n := new(big.Int).Mul(big.NewInt(t.Unix()), big.NewInt(1_000_000_000))
	n.Add(n, big.NewInt(int64(t.Nanosecond())))
	if typ.Kind == TimestampKind || typ.Kind == TimestampTZKind {
		n.Div(n, big.NewInt(1000))
	}
	if !n.IsInt64() {
		return nil, failure(Overflow, "timestamp out of range")
	}
	switch typ.Kind {
	case TimestampKind:
		return Timestamp(n.Int64()), nil
	case TimestampTZKind:
		return TimestampTZ(n.Int64()), nil
	case TimestampNSKind:
		return TimestampNS(n.Int64()), nil
	case TimestampTZNSKind:
		return TimestampTZNS(n.Int64()), nil
	}
	return nil, failure(InvalidArgument, "invalid temporal type %s", typ)
}

func intervalFieldValue(field string, v Interval) (any, error) {
	if v.Qualifier == calendarQualifier {
		switch field {
		case "YEAR":
			return v.Months / 12, nil
		case "MONTH":
			return v.Months % 12, nil
		case "DAY":
			n := v.Days + v.Microseconds/microsPerDay
			if n < math.MinInt32 || n > math.MaxInt32 {
				return nil, failure(Overflow, "interval days out of range")
			}
			return n, nil
		case "HOUR":
			return v.Microseconds % microsPerDay / microsPerHour, nil
		case "MINUTE":
			return v.Microseconds % microsPerHour / microsPerMinute, nil
		case "SECOND":
			return decimalFrom(big.NewInt(v.Microseconds%microsPerMinute), 6), nil
		default:
			return nil, failure(InvalidArgument, "cannot extract %s from interval", field)
		}
	}
	first, last, ok := intervalRange(v.Qualifier)
	if !ok {
		return nil, failure(InvalidArgument, "invalid interval")
	}
	index, ok := intervalFields[strings.ToLower(field)]
	if !ok || index < first || index > last {
		return nil, failure(InvalidArgument, "cannot extract %s from %s", field, v.Qualifier)
	}
	if first < 2 {
		switch field {
		case "YEAR":
			return v.Months / 12, nil
		case "MONTH":
			return v.Months % 12, nil
		default:
			return nil, failure(InvalidArgument, "cannot extract %s from %s", field, v.Qualifier)
		}
	}
	n := v.Microseconds
	switch field {
	case "DAY":
		return n / microsPerDay, nil
	case "HOUR":
		return n / microsPerHour % 24, nil
	case "MINUTE":
		return n / microsPerMinute % 60, nil
	case "SECOND":
		return decimalFrom(big.NewInt(n%microsPerMinute), 6), nil
	default:
		return nil, failure(InvalidArgument, "cannot extract %s from %s", field, v.Qualifier)
	}
}
