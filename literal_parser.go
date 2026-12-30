package icebergsql

import (
	"strconv"
	"strings"
)

func (p *parser) numericLiteral(t token) *expression {
	s, suffix := t.text, ""
	upper := strings.ToUpper(s)
	for _, candidate := range []string{"BD", "L", "F", "D"} {
		if strings.HasSuffix(upper, candidate) {
			suffix, s = candidate, s[:len(s)-len(candidate)]
			break
		}
	}
	if suffix == "F" || suffix == "D" || suffix == "" && strings.ContainsAny(s, "eE") {
		bits, kind := 64, DoubleKind
		if suffix == "F" {
			bits, kind = 32, FloatKind
		}
		n, err := strconv.ParseFloat(s, bits)
		if err != nil {
			p.fail("floating point literal out of range")
		}
		return &expression{kind: "literal", value: n, typ: Type{Kind: kind}}
	}
	if suffix == "BD" || suffix == "" && strings.Contains(s, ".") {
		exponent := 0
		if at := strings.IndexAny(s, "eE"); at >= 0 {
			var err error
			exponent, err = strconv.Atoi(s[at+1:])
			if err != nil || exponent < -38 || exponent > 38 {
				p.fail("decimal exponent out of range")
			}
			s = s[:at]
		}
		d, err := ParseDecimal(s)
		if err != nil {
			panic(parseFailure{err})
		}
		scale := d.scale - exponent
		if scale < 0 {
			n := d.Unscaled()
			if n.Sign() != 0 && decimalDigits(n)-scale > 38 {
				p.fail("decimal precision exceeds 38")
			}
			n.Mul(n, pow10(-scale))
			d = decimalFrom(n, 0)
		} else {
			if scale > 38 {
				p.fail("decimal scale exceeds 38")
			}
			d.scale = scale
		}
		return &expression{kind: "literal", value: d, typ: valueType(d)}
	}
	if strings.ContainsAny(s, ".eE") {
		p.fail("invalid integer literal")
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		if suffix == "" {
			d, decimalErr := ParseDecimal(s)
			if decimalErr == nil {
				return &expression{kind: "literal", value: d, typ: valueType(d)}
			}
		}
		p.fail("integer literal out of range")
	}
	kind := IntKind
	if suffix == "L" || n > 2147483647 {
		kind = LongKind
	}
	return &expression{kind: "literal", value: n, typ: Type{Kind: kind}}
}

func (p *parser) intervalLiteral() *expression {
	sign := 1
	if p.matchSymbol("-") {
		sign = -1
	} else {
		p.matchSymbol("+")
	}
	t := p.take()
	if t.kind != tokenNumber && t.kind != tokenString {
		p.fail("expected interval value")
	}
	partsInString := strings.Fields(t.text)
	hasUnit := false
	if len(partsInString) > 1 {
		_, hasUnit = intervalUnitQualifier(partsInString[1])
	}
	if t.kind == tokenString && hasUnit {
		parts := partsInString
		if sign < 0 {
			parts[0] = negateIntervalText(parts[0])
		}
		v, err := intervalFromUnits(parts)
		if err != nil {
			panic(parseFailure{err})
		}
		return &expression{kind: "literal", value: v, typ: valueType(v)}
	}
	if t.kind == tokenString && p.peek().kind == tokenWord {
		if q, ok := intervalUnitQualifier(p.peek().text); ok {
			unit := strings.TrimSuffix(strings.ToLower(p.take().text), "s")
			if p.matchKeyword("TO") {
				q += " to " + strings.ToLower(p.identifier())
			}
			if unit == "year" || unit == "month" || unit == "day" || unit == "hour" || unit == "minute" || unit == "second" {
				if _, _, ok := intervalRange(q); !ok {
					p.fail("invalid interval qualifier %s", q)
				}
				v, err := parseQualifiedInterval(t.text, q, sign)
				if err != nil {
					panic(parseFailure{err})
				}
				// A quoted value followed by another unit value uses multi-unit syntax.
				if !p.intervalPairAhead() {
					return &expression{kind: "literal", value: v, typ: valueType(v)}
				}
				parts := []string{t.text, unit}
				if sign < 0 {
					parts[0] = negateIntervalText(parts[0])
				}
				parts = p.intervalPairs(parts)
				v, err = intervalFromUnits(parts)
				if err != nil {
					panic(parseFailure{err})
				}
				return &expression{kind: "literal", value: v, typ: valueType(v)}
			}
			parts := []string{t.text, unit}
			if sign < 0 {
				parts[0] = negateIntervalText(parts[0])
			}
			parts = p.intervalPairs(parts)
			v, err := intervalFromUnits(parts)
			if err != nil {
				panic(parseFailure{err})
			}
			return &expression{kind: "literal", value: v, typ: valueType(v)}
		}
	}
	if p.peek().kind != tokenWord {
		p.fail("expected interval unit")
	}
	value := t.text
	if sign < 0 {
		value = negateIntervalText(value)
	}
	parts := []string{value, p.take().text}
	parts = p.intervalPairs(parts)
	v, err := intervalFromUnits(parts)
	if err != nil {
		panic(parseFailure{err})
	}
	return &expression{kind: "literal", value: v, typ: valueType(v)}
}

func negateIntervalText(s string) string {
	if strings.HasPrefix(s, "-") {
		return s[1:]
	}
	return "-" + strings.TrimPrefix(s, "+")
}

func (p *parser) intervalPairAhead() bool {
	i := 0
	if p.look(i).symbol("+") || p.look(i).symbol("-") {
		i++
	}
	if p.look(i).kind != tokenNumber && p.look(i).kind != tokenString {
		return false
	}
	_, ok := intervalUnitQualifier(p.look(i + 1).text)
	return p.look(i+1).kind == tokenWord && ok
}

func (p *parser) intervalPairs(parts []string) []string {
	for p.intervalPairAhead() {
		sign := 1
		if p.matchSymbol("-") {
			sign = -1
		} else {
			p.matchSymbol("+")
		}
		value := p.take().text
		if sign < 0 {
			value = negateIntervalText(value)
		}
		parts = append(parts, value, p.take().text)
	}
	return parts
}
