package icebergsql

import (
	"math"
	"math/big"
	"strings"
)

func arithmeticType(op string, a, b Type) (Type, error) {
	if t, handled, err := intervalArithmeticType(op, a, b); handled {
		return t, err
	}
	if a.Kind == NullKind {
		a = b
	}
	if b.Kind == NullKind {
		b = a
	}
	if a.Kind == StringKind && isNumeric(b.Kind) {
		a, _ = stringCommonType(b)
		b = a
	}
	if b.Kind == StringKind && isNumeric(a.Kind) {
		b, _ = stringCommonType(a)
		a = b
	}
	if !isNumeric(a.Kind) || !isNumeric(b.Kind) {
		if a.Kind == NullKind && b.Kind == NullKind {
			return Type{Kind: NullKind}, nil
		}
		return Type{}, typeMismatch(op, a, b)
	}
	t, err := commonType(a, b)
	if err != nil {
		return Type{}, err
	}
	if op == "DIV" {
		return Type{Kind: LongKind}, nil
	}
	if t.Kind == DecimalKind {
		a, b = decimalType(a), decimalType(b)
		p, s := 0, 0
		switch op {
		case "+", "-":
			s = max(a.Scale, b.Scale)
			p = max(a.Precision-a.Scale, b.Precision-b.Scale) + s + 1
		case "*":
			p, s = a.Precision+b.Precision+1, a.Scale+b.Scale
		case "/":
			s = max(6, a.Scale+b.Precision+1)
			p = a.Precision - a.Scale + b.Scale + s
		case "%":
			s = max(a.Scale, b.Scale)
			p = min(a.Precision-a.Scale, b.Precision-b.Scale) + s
		}
		if p > 38 {
			s = max(38-(p-s), min(s, 6))
			p = 38
		}
		return Type{Kind: DecimalKind, Precision: max(p, 1), Scale: min(s, 38)}, nil
	}
	if op == "/" && isInteger(t.Kind) {
		return Type{Kind: DoubleKind}, nil
	}
	return t, nil
}

func asRat(v any) (*big.Rat, error) {
	switch x := v.(type) {
	case int64:
		return new(big.Rat).SetInt64(x), nil
	case Decimal:
		return new(big.Rat).SetFrac(x.Unscaled(), pow10(x.scale)), nil
	case float64:
		r := new(big.Rat).SetFloat64(x)
		if r == nil {
			return nil, failure(InvalidCast, "invalid number")
		}
		return r, nil
	case string:
		r, ok := new(big.Rat).SetString(strings.TrimSpace(x))
		if !ok {
			return nil, failure(InvalidCast, "invalid number %q", x)
		}
		return r, nil
	}
	return nil, failure(InvalidCast, "invalid number %T", v)
}
func roundRat(r *big.Rat, scale int) *big.Int {
	n := new(big.Int).Mul(r.Num(), pow10(scale))
	q, rem := new(big.Int), new(big.Int)
	q.QuoRem(n, r.Denom(), rem)
	rem.Abs(rem).Lsh(rem, 1)
	if rem.Cmp(r.Denom()) >= 0 {
		if n.Sign() < 0 {
			q.Sub(q, big.NewInt(1))
		} else {
			q.Add(q, big.NewInt(1))
		}
	}
	return q
}
func numericBinary(op string, a, b any, t Type) (any, error) {
	if t.Kind == NullKind {
		return nil, nil
	}
	if t.Kind == DecimalKind {
		x, err := asRat(a)
		if err != nil {
			return nil, err
		}
		y, err := asRat(b)
		if err != nil {
			return nil, err
		}
		z := new(big.Rat)
		switch op {
		case "+":
			z.Add(x, y)
		case "-":
			z.Sub(x, y)
		case "*":
			z.Mul(x, y)
		case "/":
			if y.Sign() == 0 {
				return nil, failure(DivisionByZero, "division by zero")
			}
			z.Quo(x, y)
		case "%":
			if y.Sign() == 0 {
				return nil, failure(DivisionByZero, "division by zero")
			}
			q := new(big.Rat).Quo(x, y)
			n := new(big.Int).Quo(q.Num(), q.Denom())
			z.Sub(x, new(big.Rat).Mul(new(big.Rat).SetInt(n), y))
		}
		n := roundRat(z, t.Scale)
		if decimalDigits(n) > t.Precision {
			return nil, failure(Overflow, "decimal overflow for %s", t)
		}
		return decimalFrom(n, t.Scale), nil
	}
	if isFloat(t.Kind) {
		f, err := castAs[float64](a, Type{Kind: DoubleKind})
		if err != nil {
			return nil, err
		}
		g, err := castAs[float64](b, Type{Kind: DoubleKind})
		if err != nil {
			return nil, err
		}
		var z float64
		switch op {
		case "+":
			z = f + g
		case "-":
			z = f - g
		case "*":
			z = f * g
		case "/", "%":
			if g == 0 {
				return nil, failure(DivisionByZero, "division by zero")
			}
			if op == "/" {
				z = f / g
			} else {
				z = math.Mod(f, g)
			}
		}
		if t.Kind == FloatKind {
			z = float64(float32(z))
		}
		return z, nil
	}
	x, err := asRat(a)
	if err != nil {
		return nil, err
	}
	y, err := asRat(b)
	if err != nil {
		return nil, err
	}
	z := new(big.Rat)
	switch op {
	case "+":
		z.Add(x, y)
	case "-":
		z.Sub(x, y)
	case "*":
		z.Mul(x, y)
	case "DIV":
		if y.Sign() == 0 {
			return nil, failure(DivisionByZero, "division by zero")
		}
		z.Quo(x, y)
	case "%":
		if y.Sign() == 0 {
			return nil, failure(DivisionByZero, "division by zero")
		}
		q := new(big.Rat).Quo(x, y)
		n := new(big.Int).Quo(q.Num(), q.Denom())
		z.Sub(x, new(big.Rat).Mul(new(big.Rat).SetInt(n), y))
	}
	n := new(big.Int).Quo(z.Num(), z.Denom())
	if !n.IsInt64() {
		return nil, failure(Overflow, "integer overflow")
	}
	return castValue(n.Int64(), t)
}
