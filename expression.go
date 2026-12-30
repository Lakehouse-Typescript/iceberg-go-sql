package icebergsql

import (
	"context"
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
