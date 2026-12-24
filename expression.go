package icebergsql

import (
	"context"
	"fmt"
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type field struct {
	Column
	qualifier []string
	aliases   [][]string
	hidden    bool
	ordinal   int
}

func (f field) hasQualifier(path []string) bool {
	if len(path) == 0 {
		return false
	}
	match := func(q []string) bool { return len(q) >= len(path) && samePath(q[len(q)-len(path):], path) }
	if match(f.qualifier) {
		return true
	}
	for _, q := range f.aliases {
		if match(q) {
			return true
		}
	}
	return false
}

type scope struct {
	fields []field
	parent *scope
}
type execution struct {
	ctx       context.Context
	params    []any
	now       time.Time
	outer     []Row
	budget    *queryBudget
	recursive map[*recursiveSource][]Row
	profile   *executionProfile
}

func (e *execution) nested(row Row) *execution {
	outer := make([]Row, 0, len(e.outer)+1)
	outer = append(outer, row)
	outer = append(outer, e.outer...)
	copy := *e
	copy.outer = outer
	return &copy
}

type boundExpr struct {
	typ  Type
	eval func(*execution, Row) (any, error)
}
type bindContext struct {
	scope        *scope
	ctes         map[string]*plan
	replacements map[*expression]boundExpr
	groups       map[string]boundExpr
}

func slot(index int, typ Type) boundExpr {
	return boundExpr{typ: typ, eval: func(_ *execution, r Row) (any, error) {
		if index >= len(r) {
			return nil, failure(InvalidOperation, "missing row slot %d", index)
		}
		return r[index], nil
	}}
}
func equalName(a, b string) bool { return strings.EqualFold(a, b) }
func samePath(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !equalName(a[i], b[i]) {
			return false
		}
	}
	return true
}

func resolveColumn(s *scope, path []string) (boundExpr, error) {
	if len(path) == 0 {
		return boundExpr{}, failure(UnknownColumn, "empty column")
	}
	for depth := 0; s != nil; s, depth = s.parent, depth+1 {
		index, used, count := -1, 0, 0
		for i, f := range s.fields {
			for n := len(path) - 1; n >= 1; n-- {
				if f.hasQualifier(path[:n]) && equalName(f.Name, path[n]) {
					if n+1 > used {
						index, used, count = i, n+1, 1
					} else if n+1 == used {
						count++
					}
					break
				}
			}
		}
		if count == 0 {
			for i, f := range s.fields {
				if !f.hidden && equalName(f.Name, path[0]) {
					index, used, count = i, 1, count+1
				}
			}
		}
		if count == 0 {
			continue
		}
		if count > 1 {
			return boundExpr{}, failure(AmbiguousColumn, "ambiguous column %s", strings.Join(path, "."))
		}
		typ := s.fields[index].Type
		var nested []int
		for _, name := range path[used:] {
			if typ.Kind != StructKind {
				return boundExpr{}, failure(UnknownColumn, "%s has no field %s", typ, name)
			}
			found := -1
			for j, f := range typ.Fields {
				if equalName(f.Name, name) {
					if found >= 0 {
						return boundExpr{}, failure(AmbiguousColumn, "ambiguous field %s", name)
					}
					found = j
				}
			}
			if found < 0 {
				return boundExpr{}, failure(UnknownColumn, "field %s not found", name)
			}
			nested = append(nested, found)
			typ = typ.Fields[found].Type
		}
		idx, level := index, depth
		return boundExpr{typ: typ, eval: func(e *execution, r Row) (any, error) {
			if level > 0 {
				if level > len(e.outer) {
					return nil, failure(InvalidOperation, "missing outer row")
				}
				r = e.outer[level-1]
			}
			if idx >= len(r) {
				return nil, failure(InvalidOperation, "missing column value")
			}
			v := r[idx]
			for _, n := range nested {
				if v == nil {
					return nil, nil
				}
				switch a := v.(type) {
				case StructValue:
					if n >= len(a) {
						return nil, failure(InvalidArgument, "invalid struct width")
					}
					v = a[n]
				case []any:
					if n >= len(a) {
						return nil, failure(InvalidArgument, "invalid struct width")
					}
					v = a[n]
				default:
					return nil, failure(InvalidArgument, "invalid struct value %T", v)
				}
			}
			return v, nil
		}}, nil
	}
	return boundExpr{}, failure(UnknownColumn, "column %s not found", strings.Join(path, "."))
}

func (p *planner) bind(x *expression, b bindContext) (boundExpr, error) {
	bound, err := p.bindExpression(x, b)
	if err != nil {
		return boundExpr{}, err
	}
	eval := bound.eval
	bound.eval = func(e *execution, row Row) (any, error) {
		v, err := eval(e, row)
		if err == nil {
			err = e.checkValue(v)
		}
		return v, err
	}
	return bound, nil
}

func (p *planner) bindExpression(x *expression, b bindContext) (boundExpr, error) {
	if x == nil {
		return boundExpr{}, failure(InvalidArgument, "missing expression")
	}
	if v, ok := b.replacements[x]; ok {
		return v, nil
	}
	if len(b.groups) > 0 {
		if v, ok := b.groups[expressionKey(x)]; ok {
			return v, nil
		}
	}
	switch x.kind {
	case "slot":
		index, err := valueAs[int](x.value)
		if err != nil {
			return boundExpr{}, err
		}
		return slot(index, x.typ), nil
	case "literal":
		return boundExpr{typ: x.typ, eval: func(_ *execution, _ Row) (any, error) { return x.value, nil }}, nil
	case "parameter":
		n, err := valueAs[int](x.value)
		if err != nil {
			return boundExpr{}, err
		}
		if n < 1 || n > len(p.params) {
			return boundExpr{}, failure(MissingParameter, "parameter %d is missing", n)
		}
		return boundExpr{typ: p.paramTypes[n-1], eval: func(e *execution, _ Row) (any, error) { return e.params[n-1], nil }}, nil
	case "column":
		return resolveColumn(b.scope, x.path)
	case "current":
		column, err := resolveColumn(b.scope, []string{x.name})
		if err == nil || !IsCode(err, UnknownColumn) {
			return column, err
		}
		return p.bindScalar(&expression{kind: "call", name: x.name}, b)
	case "star":
		return boundExpr{}, failure(InvalidArgument, "star is not a scalar expression")
	case "subquery", "exists":
		q, err := p.planQuery(x.query, b.scope, b.ctes)
		if err != nil {
			return boundExpr{}, err
		}
		if x.kind == "subquery" && len(q.fields) != 1 {
			return boundExpr{}, failure(InvalidArgument, "scalar subquery must return one column")
		}
		typ := Type{Kind: BooleanKind}
		if x.kind == "subquery" {
			typ = q.fields[0].Type
		}
		return boundExpr{typ: typ, eval: func(e *execution, r Row) (value any, err error) {
			it, err := q.run(e.nested(r))
			if err != nil {
				return nil, err
			}
			defer closeValueRows(it, &value, &err)
			first, err := it.Next()
			if isEOF(err) {
				if x.kind == "exists" {
					return false, nil
				}
				return nil, nil
			}
			if err != nil {
				return nil, err
			}
			if x.kind == "exists" {
				return true, nil
			}
			firstValue := copyValue(first[0])
			if _, err = it.Next(); err == nil {
				return nil, failure(InvalidOperation, "scalar subquery returned multiple rows")
			} else if !isEOF(err) {
				return nil, err
			}
			return firstValue, nil
		}}, nil
	case "cast":
		a, err := p.bind(x.args[0], b)
		if err != nil {
			return boundExpr{}, err
		}
		if x.typ.Kind == DateKind && (isNumeric(a.typ.Kind) || a.typ.Kind == BooleanKind) {
			return boundExpr{}, typeMismatch("cast", a.typ, x.typ)
		}
		return boundExpr{typ: x.typ, eval: func(e *execution, r Row) (any, error) {
			v, err := a.eval(e, r)
			if err != nil {
				return nil, err
			}
			v, err = castValue(v, x.typ)
			if err != nil && x.name == "TRY_CAST" && (IsCode(err, InvalidCast) || IsCode(err, Overflow)) {
				return nil, nil
			}
			return v, err
		}}, nil
	case "unary", "binary", "test", "between", "in", "index", "case":
		return p.bindOperation(x, b)
	case "call":
		return p.bindScalar(x, b)
	default:
		return boundExpr{}, failure(Unsupported, "expression %s is unsupported", x.kind)
	}
}

func (p *planner) bindArgs(xs []*expression, b bindContext) ([]boundExpr, error) {
	out := make([]boundExpr, len(xs))
	for i, x := range xs {
		a, err := p.bind(x, b)
		if err != nil {
			return nil, err
		}
		out[i] = a
	}
	return out, nil
}

func requireBoolean(t Type) error {
	if t.Kind != BooleanKind && t.Kind != NullKind {
		return typeMismatch("boolean expression", t)
	}
	return nil
}

func booleanExpression(a boundExpr) (boundExpr, error) {
	if a.typ.Kind == StringKind {
		return boundExpr{Type{Kind: BooleanKind}, func(e *execution, r Row) (any, error) {
			v, err := a.eval(e, r)
			if err != nil {
				return nil, err
			}
			return castValue(v, Type{Kind: BooleanKind})
		}}, nil
	}
	return a, requireBoolean(a.typ)
}
func (p *planner) bindOperation(x *expression, b bindContext) (boundExpr, error) {
	args, err := p.bindArgs(x.args, b)
	if err != nil {
		return boundExpr{}, err
	}
	switch x.kind {
	case "unary":
		a := args[0]
		if x.name == "NOT" {
			a, err = booleanExpression(a)
			if err != nil {
				return boundExpr{}, err
			}
			return boundExpr{Type{Kind: BooleanKind}, func(e *execution, r Row) (any, error) {
				v, err := a.eval(e, r)
				if err != nil || v == nil {
					return v, err
				}
				value, err := valueAs[bool](v)
				if err != nil {
					return nil, err
				}
				return !value, nil
			}}, nil
		}
		if !isNumeric(a.typ.Kind) && a.typ.Kind != NullKind && a.typ.Kind != IntervalKind {
			return boundExpr{}, typeMismatch(x.name, a.typ)
		}
		return boundExpr{a.typ, func(e *execution, r Row) (any, error) {
			v, err := a.eval(e, r)
			if err != nil || v == nil || x.name == "+" {
				return v, err
			}
			if iv, ok := v.(Interval); ok {
				return negateInterval(iv)
			}
			return numericBinary("-", int64(0), v, a.typ)
		}}, nil
	case "test":
		a := args[0]
		if x.name != "IS NULL" && x.name != "IS NOT NULL" {
			if err := requireBoolean(a.typ); err != nil {
				return boundExpr{}, err
			}
		}
		return boundExpr{Type{Kind: BooleanKind}, func(e *execution, r Row) (any, error) {
			v, err := a.eval(e, r)
			if err != nil {
				return nil, err
			}
			match := false
			switch x.name {
			case "IS NULL", "IS NOT NULL", "IS UNKNOWN", "IS NOT UNKNOWN":
				match = v == nil
			case "IS TRUE", "IS NOT TRUE":
				match = v == true
			case "IS FALSE", "IS NOT FALSE":
				match = v == false
			}
			if strings.HasPrefix(x.name, "IS NOT ") {
				match = !match
			}
			return match, nil
		}}, nil
	case "binary":
		return bindBinary(x.name, args)
	case "between":
		t, err := commonType(args[0].typ, args[1].typ)
		if err != nil {
			return boundExpr{}, err
		}
		t, err = commonType(t, args[2].typ)
		if err != nil {
			return boundExpr{}, err
		}
		return boundExpr{Type{Kind: BooleanKind}, func(e *execution, r Row) (any, error) {
			v := make([]any, 3)
			for i, a := range args {
				n, err := a.eval(e, r)
				if err != nil {
					return nil, err
				}
				v[i] = n
			}
			var result any
			if v[0] != nil && v[1] != nil && v[2] != nil {
				lo, err := compareValues(v[0], v[1], t)
				if err != nil {
					return nil, err
				}
				hi, err := compareValues(v[0], v[2], t)
				if err != nil {
					return nil, err
				}
				result = lo >= 0 && hi <= 0
			} else if v[0] != nil && v[1] != nil {
				c, err := compareValues(v[0], v[1], t)
				if err != nil {
					return nil, err
				}
				if c < 0 {
					result = false
				}
			} else if v[0] != nil && v[2] != nil {
				c, err := compareValues(v[0], v[2], t)
				if err != nil {
					return nil, err
				}
				if c > 0 {
					result = false
				}
			}
			if x.name == "NOT BETWEEN" && result != nil {
				value, err := valueAs[bool](result)
				if err != nil {
					return nil, err
				}
				return !value, nil
			}
			return result, nil
		}}, nil
	case "in":
		var sub *plan
		t := args[0].typ
		for _, a := range args[1:] {
			t, err = commonType(t, a.typ)
			if err != nil {
				return boundExpr{}, err
			}
		}
		if x.query != nil {
			sub, err = p.planQuery(x.query, b.scope, b.ctes)
			if err != nil {
				return boundExpr{}, err
			}
			if len(sub.fields) != 1 {
				return boundExpr{}, failure(InvalidArgument, "IN subquery must return one column")
			}
			t, err = commonType(t, sub.fields[0].Type)
			if err != nil {
				return boundExpr{}, err
			}
		}
		return boundExpr{Type{Kind: BooleanKind}, func(e *execution, r Row) (value any, err error) {
			v, err := args[0].eval(e, r)
			if err != nil {
				return nil, err
			}
			if v == nil {
				if sub == nil {
					return nil, nil
				}
				it, openErr := sub.run(e.nested(r))
				if openErr != nil {
					return nil, openErr
				}
				defer closeValueRows(it, &value, &err)
				_, nextErr := it.Next()
				if isEOF(nextErr) {
					return x.name == "NOT IN", nil
				}
				return nil, nextErr
			}
			found, unknown := false, false
			check := func(w any) error {
				if w == nil {
					unknown = true
					return nil
				}
				c, err := compareValues(v, w, t)
				if err == nil && c == 0 {
					found = true
				}
				return err
			}
			for _, a := range args[1:] {
				w, err := a.eval(e, r)
				if err != nil {
					return nil, err
				}
				if err = check(w); err != nil {
					return nil, err
				}
				if found {
					break
				}
			}
			if sub != nil && !found {
				it, openErr := sub.run(e.nested(r))
				if openErr != nil {
					return nil, openErr
				}
				defer closeValueRows(it, &value, &err)
				for {
					row, err := it.Next()
					if isEOF(err) {
						break
					}
					if err != nil {
						return nil, err
					}
					if err = check(row[0]); err != nil {
						return nil, err
					}
					if found {
						break
					}
				}
			}
			if found {
				return x.name != "NOT IN", nil
			}
			if unknown {
				return nil, nil
			}
			return x.name == "NOT IN", nil
		}}, nil
	case "index":
		return bindIndex(args)
	case "case":
		return bindCase(x, args)
	}
	return boundExpr{}, failure(Unsupported, "unsupported expression")
}

func bindCase(x *expression, args []boundExpr) (boundExpr, error) {
	start := 0
	if x.name == "simple" {
		start = 1
	}
	typ := Type{Kind: NullKind}
	for i := start + 1; i < len(args)-1; i += 2 {
		if start == 0 {
			var err error
			args[i-1], err = booleanExpression(args[i-1])
			if err != nil {
				return boundExpr{}, err
			}
		}
		var err error
		typ, err = commonType(typ, args[i].typ)
		if err != nil {
			return boundExpr{}, err
		}
	}
	var err error
	typ, err = commonType(typ, args[len(args)-1].typ)
	if err != nil {
		return boundExpr{}, err
	}
	return boundExpr{typ, func(e *execution, r Row) (any, error) {
		var base any
		if start == 1 {
			var err error
			base, err = args[0].eval(e, r)
			if err != nil {
				return nil, err
			}
		}
		for i := start; i < len(args)-1; i += 2 {
			cond, err := args[i].eval(e, r)
			if err != nil {
				return nil, err
			}
			match := cond == true
			if start == 1 {
				match = false
				if base != nil && cond != nil {
					ct, err := commonType(args[0].typ, args[i].typ)
					if err != nil {
						return nil, err
					}
					c, err := compareValues(base, cond, ct)
					if err != nil {
						return nil, err
					}
					match = c == 0
				}
			}
			if match {
				v, err := args[i+1].eval(e, r)
				if err != nil {
					return nil, err
				}
				return castValue(v, typ)
			}
		}
		v, err := args[len(args)-1].eval(e, r)
		if err != nil {
			return nil, err
		}
		return castValue(v, typ)
	}}, nil
}

func bindBinary(op string, args []boundExpr) (boundExpr, error) {
	a, b := args[0], args[1]
	if op == "AND" || op == "OR" {
		var err error
		a, err = booleanExpression(a)
		if err != nil {
			return boundExpr{}, err
		}
		b, err = booleanExpression(b)
		if err != nil {
			return boundExpr{}, err
		}
		return boundExpr{Type{Kind: BooleanKind}, func(e *execution, r Row) (any, error) {
			x, err := a.eval(e, r)
			if err != nil {
				return nil, err
			}
			if op == "AND" && x == false {
				return false, nil
			}
			if op == "OR" && x == true {
				return true, nil
			}
			y, err := b.eval(e, r)
			if err != nil {
				return nil, err
			}
			if op == "AND" {
				if y == false {
					return false, nil
				}
				if x == nil || y == nil {
					return nil, nil
				}
				return true, nil
			}
			if y == true {
				return true, nil
			}
			if x == nil || y == nil {
				return nil, nil
			}
			return false, nil
		}}, nil
	}
	switch op {
	case "=", "!=", "<>", "<", "<=", ">", ">=", "<=>", "IS DISTINCT FROM", "IS NOT DISTINCT FROM":
		t, err := commonType(a.typ, b.typ)
		if err != nil {
			return boundExpr{}, err
		}
		return boundExpr{Type{Kind: BooleanKind}, func(e *execution, r Row) (any, error) {
			x, err := a.eval(e, r)
			if err != nil {
				return nil, err
			}
			y, err := b.eval(e, r)
			if err != nil {
				return nil, err
			}
			if x == nil || y == nil {
				if op == "<=>" || op == "IS NOT DISTINCT FROM" {
					return x == nil && y == nil, nil
				}
				if op == "IS DISTINCT FROM" {
					return (x == nil) != (y == nil), nil
				}
				return nil, nil
			}
			c, err := compareValues(x, y, t)
			if err != nil {
				return nil, err
			}
			switch op {
			case "=", "<=>", "IS NOT DISTINCT FROM":
				return c == 0, nil
			case "!=", "<>", "IS DISTINCT FROM":
				return c != 0, nil
			case "<":
				return c < 0, nil
			case "<=":
				return c <= 0, nil
			case ">":
				return c > 0, nil
			default:
				return c >= 0, nil
			}
		}}, nil
	case "LIKE", "NOT LIKE", "ILIKE", "NOT ILIKE", "RLIKE", "NOT RLIKE", "REGEXP", "NOT REGEXP":
		return bindPattern(op, args)
	case "||":
		if a.typ.Kind != StringKind && a.typ.Kind != NullKind || b.typ.Kind != StringKind && b.typ.Kind != NullKind {
			return boundExpr{}, typeMismatch(op, a.typ, b.typ)
		}
		return boundExpr{Type{Kind: StringKind}, func(e *execution, r Row) (any, error) {
			x, err := a.eval(e, r)
			if err != nil || x == nil {
				return nil, err
			}
			y, err := b.eval(e, r)
			if err != nil || y == nil {
				return nil, err
			}
			left, err := valueAs[string](x)
			if err != nil {
				return nil, err
			}
			right, err := valueAs[string](y)
			if err != nil {
				return nil, err
			}
			if err := e.checkStringSize(int64(len(left)), 1, int64(len(right))); err != nil {
				return nil, err
			}
			return left + right, nil
		}}, nil
	case "+", "-", "*", "/", "%", "DIV":
		t, err := arithmeticType(op, a.typ, b.typ)
		if err != nil {
			return boundExpr{}, err
		}
		return boundExpr{t, func(e *execution, r Row) (any, error) {
			x, err := a.eval(e, r)
			if err != nil || x == nil {
				return nil, err
			}
			y, err := b.eval(e, r)
			if err != nil || y == nil {
				return nil, err
			}
			if a.typ.Kind == IntervalKind || b.typ.Kind == IntervalKind || a.typ.Kind == DateKind || b.typ.Kind == DateKind || isTimestamp(a.typ.Kind) || isTimestamp(b.typ.Kind) {
				return intervalArithmetic(op, x, y, t)
			}
			return numericBinary(op, x, y, t)
		}}, nil
	}
	return boundExpr{}, failure(Unsupported, "operator %s is unsupported", op)
}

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

func bindIndex(args []boundExpr) (boundExpr, error) {
	a, b := args[0], args[1]
	var typ Type
	switch a.typ.Kind {
	case ArrayKind:
		if a.typ.Element == nil {
			return boundExpr{}, failure(InvalidArgument, "array has no element type")
		}
		if !isInteger(b.typ.Kind) && b.typ.Kind != NullKind {
			return boundExpr{}, typeMismatch("array index", b.typ)
		}
		typ = *a.typ.Element
	case MapKind:
		if a.typ.Value == nil {
			return boundExpr{}, failure(InvalidArgument, "map has no value type")
		}
		typ = *a.typ.Value
	default:
		return boundExpr{}, typeMismatch("index", a.typ, b.typ)
	}
	return boundExpr{typ, func(e *execution, r Row) (any, error) {
		v, err := a.eval(e, r)
		if err != nil || v == nil {
			return nil, err
		}
		k, err := b.eval(e, r)
		if err != nil || k == nil {
			return nil, err
		}
		if arr, ok := v.([]any); ok {
			i, err := castAs[int64](k, Type{Kind: LongKind})
			if err != nil {
				return nil, err
			}
			if i < 0 || i >= int64(len(arr)) {
				return nil, failure(InvalidArgument, "array index %d out of bounds", i)
			}
			return arr[i], nil
		}
		if m, ok := v.(MapValue); ok {
			for _, entry := range m {
				c, err := compareValues(entry.Key, k, *a.typ.Key)
				if err != nil {
					return nil, err
				}
				if c == 0 {
					return entry.Value, nil
				}
			}
			return nil, nil
		}
		return nil, failure(InvalidArgument, "invalid indexed value %T", v)
	}}, nil
}

func bindPattern(op string, args []boundExpr) (boundExpr, error) {
	for _, a := range args {
		if a.typ.Kind != StringKind && a.typ.Kind != NullKind {
			return boundExpr{}, typeMismatch(op, a.typ)
		}
	}
	return boundExpr{Type{Kind: BooleanKind}, func(e *execution, r Row) (any, error) {
		values := make([]string, len(args))
		for i, a := range args {
			v, err := a.eval(e, r)
			if err != nil || v == nil {
				return nil, err
			}
			values[i], err = valueAs[string](v)
			if err != nil {
				return nil, err
			}
		}
		text, pattern := values[0], values[1]
		if op == "LIKE" || op == "NOT LIKE" || op == "ILIKE" || op == "NOT ILIKE" {
			escape := '\\'
			if len(values) == 3 {
				runes := []rune(values[2])
				if len(runes) != 1 {
					return nil, failure(InvalidArgument, "LIKE escape must be one character")
				}
				escape = runes[0]
			}
			var re strings.Builder
			re.WriteString("(?s)^")
			if strings.Contains(op, "ILIKE") {
				re.Reset()
				re.WriteString("(?is)^")
			}
			escaped := false
			for _, c := range pattern {
				if escaped {
					re.WriteString(regexp.QuoteMeta(string(c)))
					escaped = false
					continue
				}
				if c == escape {
					escaped = true
					continue
				}
				switch c {
				case '%':
					re.WriteString(".*")
				case '_':
					re.WriteByte('.')
				default:
					re.WriteString(regexp.QuoteMeta(string(c)))
				}
			}
			if escaped {
				return nil, failure(InvalidArgument, "LIKE pattern ends with escape")
			}
			re.WriteByte('$')
			pattern = re.String()
		}
		compiled, err := regexp.Compile(pattern)
		if err != nil {
			return nil, failure(InvalidArgument, "invalid regular expression: %v", err)
		}
		match := compiled.MatchString(text)
		if strings.HasPrefix(op, "NOT ") {
			match = !match
		}
		return match, nil
	}}, nil
}

// expressionKey identifies equivalent syntax for grouping and ordering.
func expressionKey(x *expression) string {
	if x == nil {
		return ""
	}
	var b strings.Builder
	b.WriteString(x.kind)
	b.WriteByte(':')
	b.WriteString(strings.ToUpper(x.name))
	b.WriteByte(':')
	for _, s := range x.path {
		b.WriteString(strconv.Quote(strings.ToLower(s)))
		b.WriteByte('.')
	}
	if x.value != nil {
		fmt.Fprintf(&b, "%T:%v", x.value, x.value)
	}
	if x.kind == "cast" {
		b.WriteString(x.typ.String())
	}
	if x.distinct {
		b.WriteString(":distinct")
	}
	for _, a := range x.args {
		b.WriteByte('(')
		b.WriteString(expressionKey(a))
		b.WriteByte(')')
	}
	if x.filter != nil {
		b.WriteString("filter(")
		b.WriteString(expressionKey(x.filter))
		b.WriteByte(')')
	}
	return b.String()
}
