package icebergsql

import (
	"math"
	"strings"
	"time"
	"unicode/utf8"
)

func bindSparkExtra(name string, args []boundExpr) (boundExpr, error) {
	arity := func(lo, hi int) error {
		if len(args) < lo || len(args) > hi {
			return failure(InvalidArgument, "%s expects %d to %d arguments", name, lo, hi)
		}
		return nil
	}
	strict := func(t Type, fn func(*execution, []any) (any, error)) boundExpr {
		return boundExpr{t, func(e *execution, row Row) (any, error) {
			values := make([]any, len(args))
			for i, arg := range args {
				v, err := arg.eval(e, row)
				if err != nil || v == nil {
					return nil, err
				}
				values[i] = v
			}
			return fn(e, values)
		}}
	}
	kind := func(k Kind) Type { return Type{Kind: k} }
	switch name {
	case "ISNAN":
		if err := arity(1, 1); err != nil {
			return boundExpr{}, err
		}
		if !isNumeric(args[0].typ.Kind) && args[0].typ.Kind != NullKind {
			return boundExpr{}, failure(InvalidArgument, "%s requires a number", name)
		}
		return boundExpr{kind(BooleanKind), func(e *execution, row Row) (any, error) {
			v, err := args[0].eval(e, row)
			if err != nil || v == nil {
				return false, err
			}
			n, err := castAs[float64](v, kind(DoubleKind))
			if err != nil {
				return nil, err
			}
			return math.IsNaN(n), nil
		}}, nil
	case "PMOD", "TRY_DIVIDE":
		if err := arity(2, 2); err != nil {
			return boundExpr{}, err
		}
		op := "%"
		if name == "TRY_DIVIDE" {
			op = "/"
		}
		t, err := arithmeticType(op, args[0].typ, args[1].typ)
		if err != nil {
			return boundExpr{}, err
		}
		return strict(t, func(_ *execution, v []any) (any, error) {
			var result any
			var err error
			if t.Kind == IntervalKind {
				result, err = intervalArithmetic(op, v[0], v[1], t)
			} else {
				result, err = numericBinary(op, v[0], v[1], t)
			}
			if name == "TRY_DIVIDE" && (IsCode(err, Overflow) || IsCode(err, DivisionByZero)) {
				return nil, nil
			}
			if err != nil || name != "PMOD" || result == nil {
				return result, err
			}
			zero, err := compareValues(result, int64(0), t)
			if err != nil {
				return nil, err
			}
			divisor, err := compareValues(v[1], int64(0), t)
			if err != nil {
				return nil, err
			}
			if zero < 0 && divisor > 0 {
				return numericBinary("+", result, v[1], t)
			}
			return result, nil
		}), nil
	case "ARRAY_REMOVE":
		if err := arity(2, 2); err != nil {
			return boundExpr{}, err
		}
		t := args[0].typ
		if t.Kind == NullKind {
			return strict(t, func(_ *execution, _ []any) (any, error) { return nil, nil }), nil
		}
		if t.Kind != ArrayKind || t.Element == nil {
			return boundExpr{}, failure(InvalidArgument, "%s requires an array", name)
		}
		elem, err := commonType(*t.Element, args[1].typ)
		if err != nil {
			return boundExpr{}, err
		}
		t.Element = &elem
		return strict(t, func(e *execution, v []any) (any, error) {
			a, ok := v[0].([]any)
			if !ok {
				return nil, failure(InvalidArgument, "%s requires an array", name)
			}
			out := make([]any, 0, len(a))
			for _, item := range a {
				if item == nil {
					out = append(out, nil)
					continue
				}
				c, err := compareValues(item, v[1], elem)
				if err != nil {
					return nil, err
				}
				if c != 0 {
					item, err = castValue(item, elem)
					if err != nil {
						return nil, err
					}
					out = append(out, item)
				}
			}
			return out, nil
		}), nil
	case "SEQUENCE":
		if err := arity(2, 3); err != nil {
			return boundExpr{}, err
		}
		elem, err := commonType(args[0].typ, args[1].typ)
		if err != nil {
			return boundExpr{}, err
		}
		temporal := elem.Kind == DateKind || isTimestamp(elem.Kind)
		if !temporal && !isNumeric(elem.Kind) && elem.Kind != NullKind {
			return boundExpr{}, failure(InvalidArgument, "%s requires numeric or temporal endpoints", name)
		}
		if len(args) == 3 && args[2].typ.Kind != NullKind {
			if temporal && args[2].typ.Kind != IntervalKind || !temporal && !isNumeric(args[2].typ.Kind) {
				return boundExpr{}, failure(InvalidArgument, "%s has an invalid step type", name)
			}
		}
		return strict(Type{Kind: ArrayKind, Element: &elem}, func(e *execution, v []any) (any, error) {
			return sequenceValues(e, elem, v, temporal)
		}), nil
	case "ASCII", "CHR":
		if err := arity(1, 1); err != nil {
			return boundExpr{}, err
		}
		if name == "ASCII" {
			return strict(kind(IntKind), func(_ *execution, v []any) (any, error) {
				s, err := castAs[string](v[0], kind(StringKind))
				if err != nil {
					return nil, err
				}
				r, _ := utf8.DecodeRuneInString(s)
				if s == "" {
					r = 0
				}
				return int64(r), nil
			}), nil
		}
		return strict(kind(StringKind), func(_ *execution, v []any) (any, error) {
			n, err := castAs[int64](v[0], kind(IntKind))
			if err != nil {
				return nil, err
			}
			if n < 0 {
				return "", nil
			}
			return string(rune(n & 0xff)), nil
		}), nil
	case "LOCATE", "POSITION":
		hi := 2
		if name == "LOCATE" {
			hi = 3
		}
		if err := arity(2, hi); err != nil {
			return boundExpr{}, err
		}
		return strict(kind(IntKind), func(_ *execution, v []any) (any, error) {
			needle, err := castAs[string](v[0], kind(StringKind))
			if err != nil {
				return nil, err
			}
			input, err := castAs[string](v[1], kind(StringKind))
			if err != nil {
				return nil, err
			}
			start := int64(1)
			if len(v) == 3 {
				n, err := castAs[int64](v[2], kind(IntKind))
				if err != nil {
					return nil, err
				}
				start = n
			}
			if start < 1 {
				return int64(0), nil
			}
			if needle == "" {
				return int64(1), nil
			}
			runes := []rune(input)
			if start > int64(len(runes)) {
				return int64(0), nil
			}
			offset := strings.Index(string(runes[start-1:]), needle)
			if offset < 0 {
				return int64(0), nil
			}
			return start + int64(utf8.RuneCountInString(string(runes[start-1:])[:offset])), nil
		}), nil
	case "DATEADD":
		if err := arity(2, 2); err != nil {
			return boundExpr{}, err
		}
		return strict(kind(DateKind), func(_ *execution, v []any) (any, error) {
			return dateScalar("DATE_ADD", v)
		}), nil
	case "ADD_MONTHS", "LAST_DAY", "MAKE_DATE", "MONTHS_BETWEEN", "NEXT_DAY":
		lo, hi := 1, 1
		switch name {
		case "ADD_MONTHS", "NEXT_DAY":
			lo, hi = 2, 2
		case "MAKE_DATE":
			lo, hi = 3, 3
		case "MONTHS_BETWEEN":
			lo, hi = 2, 3
		}
		if err := arity(lo, hi); err != nil {
			return boundExpr{}, err
		}
		t := kind(DateKind)
		if name == "MONTHS_BETWEEN" {
			t = kind(DoubleKind)
		}
		return strict(t, func(_ *execution, v []any) (any, error) {
			return sparkDateExtra(name, v)
		}), nil
	case "DATE_FORMAT", "TO_DATE", "TO_TIMESTAMP":
		if err := arity(2, 2); err != nil {
			return boundExpr{}, err
		}
		t := kind(StringKind)
		switch name {
		case "TO_DATE":
			t = kind(DateKind)
		case "TO_TIMESTAMP":
			t = kind(TimestampTZKind)
		}
		return strict(t, func(e *execution, v []any) (any, error) {
			pattern, err := castAs[string](v[1], kind(StringKind))
			if err != nil {
				return nil, err
			}
			if name == "DATE_FORMAT" {
				t, err := temporalTime(v[0])
				if err != nil {
					return nil, err
				}
				out, err := formatSparkTime(t, pattern)
				if err != nil {
					return nil, err
				}
				return out, e.checkValue(out)
			}
			layout, err := sparkTimeLayout(pattern)
			if err != nil {
				return nil, err
			}
			source, err := castAs[string](v[0], kind(StringKind))
			if err != nil {
				return nil, err
			}
			parsed, err := time.ParseInLocation(layout, source, time.UTC)
			if err != nil {
				return nil, failure(InvalidCast, "invalid date or timestamp %q for pattern %q", source, pattern)
			}
			parsed = parsed.UTC()
			if name == "TO_DATE" {
				return dateFromTime(parsed)
			}
			return TimestampTZ(parsed.UnixMicro()), nil
		}), nil
	}
	return boundExpr{}, failure(Unsupported, "function %s is unsupported", name)
}

func sequenceValues(e *execution, elem Type, values []any, temporal bool) (any, error) {
	start, err := castValue(values[0], elem)
	if err != nil {
		return nil, err
	}
	stop, err := castValue(values[1], elem)
	if err != nil {
		return nil, err
	}
	order, err := compareValues(start, stop, elem)
	if err != nil {
		return nil, err
	}
	direction := int64(1)
	if order > 0 {
		direction = -1
	}
	var step any = direction
	if temporal {
		step = Interval{Microseconds: direction * microsPerDay, Qualifier: "day"}
	}
	if len(values) == 3 {
		step = values[2]
	}
	sign := 0
	var intervalStep Interval
	if temporal {
		intervalStep, err = valueAs[Interval](step)
		if err != nil {
			return nil, err
		}
		iv := intervalStep
		if iv.Qualifier == calendarQualifier {
			sign = calendarSign(iv)
		} else if first, _, valid := intervalRange(iv.Qualifier); !valid {
			return nil, failure(InvalidArgument, "invalid sequence interval")
		} else if first < 2 {
			sign = cmpInt(iv.Months, 0)
		} else {
			sign = cmpInt(iv.Microseconds, 0)
		}
	} else if !temporal {
		sign, err = compareValues(step, int64(0), elem)
		if err != nil {
			return nil, err
		}
	}
	if sign == 0 || order < 0 && sign < 0 || order > 0 && sign > 0 {
		return nil, failure(InvalidArgument, "SEQUENCE step must be nonzero and move toward the end")
	}
	lease := e.lease()
	defer lease.close()
	out := make([]any, 0)
	current := start
	for {
		if len(out) >= 1_000_000 {
			return nil, failure(LimitExceeded, "SEQUENCE exceeds 1000000 elements")
		}
		if err := lease.add(16 + estimateValue(current, 0)); err != nil {
			return nil, err
		}
		out = append(out, current)
		c, err := compareValues(current, stop, elem)
		if err != nil {
			return nil, err
		}
		if c == 0 {
			break
		}
		if len(out)%1024 == 0 {
			if err := e.ctx.Err(); err != nil {
				return nil, err
			}
		}
		var next any
		if temporal {
			iv := intervalStep
			if iv.Qualifier == calendarQualifier {
				iv, err = scaleCalendar(iv, int64(len(out)), false)
				if err == nil {
					next, err = addTemporalInterval(start, iv, false, elem)
				}
			} else if first, _, _ := intervalRange(iv.Qualifier); first < 2 {
				if iv.Months != 0 && (iv.Months > math.MaxInt64/int64(len(out)) || iv.Months < math.MinInt64/int64(len(out))) {
					return nil, failure(Overflow, "sequence interval out of range")
				}
				iv.Months *= int64(len(out))
				next, err = addTemporalInterval(start, iv, false, elem)
			} else {
				next, err = addTemporalInterval(current, iv, false, elem)
			}
		} else {
			next, err = numericBinary("+", current, step, elem)
		}
		if err != nil {
			return nil, err
		}
		progress, err := compareValues(next, current, elem)
		if err != nil || progress == 0 || progress != sign {
			return nil, failure(InvalidArgument, "SEQUENCE step does not advance")
		}
		c, err = compareValues(next, stop, elem)
		if err != nil {
			return nil, err
		}
		if direction > 0 && c > 0 || direction < 0 && c < 0 {
			break
		}
		current = next
	}
	return out, nil
}

func dateFromTime(t time.Time) (Date, error) {
	d := floorDiv(t.Unix(), 86400)
	if d < math.MinInt32 || d > math.MaxInt32 {
		return 0, failure(Overflow, "date out of range")
	}
	return Date(d), nil
}

func sparkDateExtra(name string, v []any) (any, error) {
	integer := func(n any) (int64, error) {
		return castAs[int64](n, Type{Kind: IntKind})
	}
	if name == "MAKE_DATE" {
		y, err := integer(v[0])
		if err != nil {
			return nil, err
		}
		m, err := integer(v[1])
		if err != nil {
			return nil, err
		}
		d, err := integer(v[2])
		if err != nil {
			return nil, err
		}
		if y < 1 || y > 9999 || m < 1 || m > 12 || d < 1 || d > 31 {
			return nil, failure(InvalidCast, "invalid date %d-%d-%d", y, m, d)
		}
		t := time.Date(int(y), time.Month(m), int(d), 0, 0, 0, 0, time.UTC)
		if int64(t.Month()) != m || int64(t.Day()) != d {
			return nil, failure(InvalidCast, "invalid date %d-%d-%d", y, m, d)
		}
		return dateFromTime(t)
	}
	t, err := temporalTime(v[0])
	if err != nil {
		return nil, err
	}
	switch name {
	case "ADD_MONTHS":
		n, err := integer(v[1])
		if err != nil {
			return nil, err
		}
		return addTemporalInterval(v[0], Interval{Months: n, Qualifier: "month"}, false, Type{Kind: DateKind})
	case "LAST_DAY":
		y, m, _ := t.Date()
		return dateFromTime(time.Date(y, m+1, 0, 0, 0, 0, 0, time.UTC))
	case "NEXT_DAY":
		day, err := castAs[string](v[1], Type{Kind: StringKind})
		if err != nil {
			return nil, err
		}
		r := []rune(strings.ToUpper(day))
		if len(r) < 2 {
			return nil, nil
		}
		days := map[string]int{"SU": 0, "MO": 1, "TU": 2, "WE": 3, "TH": 4, "FR": 5, "SA": 6}
		target, ok := days[string(r[:2])]
		if !ok {
			return nil, nil
		}
		distance := (target - int(t.Weekday()) + 7) % 7
		if distance == 0 {
			distance = 7
		}
		return dateFromTime(t.AddDate(0, 0, distance))
	case "MONTHS_BETWEEN":
		u, err := temporalTime(v[1])
		if err != nil {
			return nil, err
		}
		difference := (t.Year()-u.Year())*12 + int(t.Month()-u.Month())
		last := func(d time.Time) bool {
			return d.Day() == time.Date(d.Year(), d.Month()+1, 0, 0, 0, 0, 0, time.UTC).Day()
		}
		result := float64(difference)
		if t.Day() != u.Day() && (!last(t) || !last(u)) {
			seconds := func(d time.Time) float64 {
				return float64(d.Day()*86400+d.Hour()*3600+d.Minute()*60+d.Second()) + float64(d.Nanosecond())/1e9
			}
			result += (seconds(t) - seconds(u)) / (31 * 86400)
		}
		if len(v) < 3 || v[2] != false {
			result = math.Floor(result*1e8+0.5) / 1e8
		}
		return result, nil
	}
	return nil, failure(Unsupported, "date function %s", name)
}
