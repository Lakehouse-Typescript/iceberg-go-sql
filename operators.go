package icebergsql

import (
	"strings"
)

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
