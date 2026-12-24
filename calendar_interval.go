package icebergsql

import (
	"fmt"
	"math"
	"math/big"
	"strings"
)

const calendarQualifier = "calendar"

func checkedCalendar(months, days, micros *big.Int) (Interval, error) {
	for _, n := range []*big.Int{months, days} {
		if !n.IsInt64() || n.Int64() < math.MinInt32 || n.Int64() > math.MaxInt32 {
			return Interval{}, failure(Overflow, "calendar interval out of range")
		}
	}
	if !micros.IsInt64() {
		return Interval{}, failure(Overflow, "calendar interval out of range")
	}
	return Interval{Months: months.Int64(), Days: days.Int64(), Microseconds: micros.Int64(), Qualifier: calendarQualifier}, nil
}

func calendarString(v Interval) string {
	var parts []string
	unit := func(n int64, name string) {
		if n != 0 {
			parts = append(parts, fmt.Sprintf("%d %s", n, name))
		}
	}
	unit(v.Months/12, "years")
	unit(v.Months%12, "months")
	unit(v.Days, "days")
	unit(v.Microseconds/microsPerHour, "hours")
	unit(v.Microseconds%microsPerHour/microsPerMinute, "minutes")
	if n := v.Microseconds % microsPerMinute; n != 0 {
		s := strings.TrimRight(strings.TrimRight(decimalFrom(big.NewInt(n), 6).String(), "0"), ".")
		parts = append(parts, s+" seconds")
	}
	if len(parts) == 0 {
		return "0 seconds"
	}
	return strings.Join(parts, " ")
}

func calendarBinary(op string, a, b Interval) (Interval, error) {
	combine := func(x, y int64) *big.Int {
		n := big.NewInt(x)
		if op == "+" {
			return n.Add(n, big.NewInt(y))
		}
		return n.Sub(n, big.NewInt(y))
	}
	return checkedCalendar(combine(a.Months, b.Months), combine(a.Days, b.Days), combine(a.Microseconds, b.Microseconds))
}

func calendarSign(v Interval) int {
	n := new(big.Int).Mul(big.NewInt(v.Months), big.NewInt(31*microsPerDay))
	n.Add(n, new(big.Int).Mul(big.NewInt(v.Days), big.NewInt(microsPerDay)))
	n.Add(n, big.NewInt(v.Microseconds))
	return n.Sign()
}

func scaleCalendar(v Interval, factor any, divide bool) (Interval, error) {
	r, err := asRat(factor)
	if err != nil {
		return Interval{}, err
	}
	f, _ := r.Float64()
	if divide {
		if f == 0 {
			return Interval{}, failure(DivisionByZero, "division by zero")
		}
		f = 1 / f
	}
	m, d, u := float64(v.Months)*f, float64(v.Days)*f, float64(v.Microseconds)*f
	if math.IsNaN(m) || math.IsNaN(d) || math.IsNaN(u) || m < math.MinInt32 || m >= float64(math.MaxInt32)+1 || d < math.MinInt32 || d >= float64(math.MaxInt32)+1 {
		return Interval{}, failure(Overflow, "calendar interval out of range")
	}
	months, days := int64(m), int64(d)
	u = math.Floor(u + float64(microsPerDay)*(d-float64(days)) + 0.5)
	if math.IsInf(u, 0) || u < -0x1p63 || u >= 0x1p63 {
		return Interval{}, failure(Overflow, "calendar interval out of range")
	}
	return Interval{Months: months, Days: days, Microseconds: int64(u), Qualifier: calendarQualifier}, nil
}

func bindMakeInterval(args []boundExpr) (boundExpr, error) {
	if len(args) > 7 {
		return boundExpr{}, failure(InvalidArgument, "MAKE_INTERVAL expects 0 to 7 arguments")
	}
	for i, a := range args {
		if a.typ.Kind == NullKind || i < 6 && isInteger(a.typ.Kind) || i == 6 && isNumeric(a.typ.Kind) {
			continue
		}
		return boundExpr{}, failure(InvalidArgument, "invalid MAKE_INTERVAL component %d", i+1)
	}
	return boundExpr{Type{Kind: IntervalKind, Interval: calendarQualifier}, func(e *execution, row Row) (any, error) {
		var parts [6]int64
		var micros = new(big.Int)
		for i, arg := range args {
			v, err := arg.eval(e, row)
			if err != nil || v == nil {
				return nil, err
			}
			if i < 6 {
				n, err := castAs[int64](v, Type{Kind: IntKind})
				if err != nil {
					return nil, err
				}
				parts[i] = n
			} else {
				r, err := asRat(v)
				if err != nil {
					return nil, err
				}
				micros = roundRat(r, 6)
			}
		}
		component := func(a, multiplier, b int64) *big.Int {
			return new(big.Int).Add(new(big.Int).Mul(big.NewInt(a), big.NewInt(multiplier)), big.NewInt(b))
		}
		months := component(parts[0], 12, parts[1])
		days := component(parts[2], 7, parts[3])
		micros.Add(micros, component(parts[4], microsPerHour, 0))
		micros.Add(micros, component(parts[5], microsPerMinute, 0))
		return checkedCalendar(months, days, micros)
	}}, nil
}
