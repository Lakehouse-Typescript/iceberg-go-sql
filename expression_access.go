package icebergsql

import (
	"regexp"
	"strings"
)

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
