package icebergsql

import (
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

func (p *planner) bindScalar(x *expression, b bindContext) (boundExpr, error) {
	if x.window != nil || aggregateNames[x.name] {
		return boundExpr{}, failure(InvalidOperation, "%s requires an aggregate or window context", x.name)
	}
	args, err := p.bindArgs(x.args, b)
	if err != nil {
		return boundExpr{}, err
	}
	name := x.name
	switch name {
	case "CURRENT_CATALOG", "CURRENT_DATABASE", "CURRENT_SCHEMA":
		if len(args) != 0 {
			return boundExpr{}, failure(InvalidArgument, "%s expects no arguments", name)
		}
		if p.names == nil {
			return boundExpr{}, failure(InvalidOperation, "%s requires a session", name)
		}
		catalog, namespace := p.names.catalogContext()
		value := catalog
		if name != "CURRENT_CATALOG" {
			value = strings.Join(namespace, ".")
		}
		return boundExpr{Type{Kind: StringKind}, func(*execution, Row) (any, error) { return value, nil }}, nil
	case "MAKE_INTERVAL":
		return bindMakeInterval(args)
	case "TYPEOF":
		if len(args) != 1 {
			return boundExpr{}, failure(InvalidArgument, "TYPEOF expects one argument")
		}
		name := args[0].typ.String()
		if args[0].typ.Kind == NullKind {
			name = "void"
		}
		return boundExpr{Type{Kind: StringKind}, func(*execution, Row) (any, error) { return name, nil }}, nil
	case "PARSE_JSON", "GET_JSON_OBJECT", "FROM_JSON", "TO_JSON", "VARIANT_GET", "TRY_VARIANT_GET":
		return p.bindJSONScalar(x, args)
	case "ST_GEOMFROMTEXT", "ST_GEOMETRYFROMTEXT", "ST_GEOGFROMTEXT", "ST_GEOGRAPHYFROMTEXT",
		"ST_GEOMFROMWKB", "ST_GEOMETRYFROMWKB", "ST_GEOGFROMWKB", "ST_GEOGRAPHYFROMWKB",
		"ST_POINT", "ST_ASTEXT", "ST_ASBINARY", "ST_ISEMPTY", "ST_INTERSECTS",
		"ST_CONTAINS", "ST_WITHIN", "ST_EQUALS", "ST_DISTANCE":
		return bindSpatialScalar(name, args)
	case "HASH", "XXHASH64", "MD5", "SHA", "SHA1", "SHA2", "CRC32":
		return p.bindHashScalar(name, args)
	case "ARRAY_REMOVE", "ISNAN", "PMOD", "TRY_DIVIDE", "SEQUENCE",
		"ASCII", "CHR", "LOCATE", "POSITION", "ADD_MONTHS", "DATE_FORMAT",
		"DATEADD", "LAST_DAY", "MAKE_DATE", "MONTHS_BETWEEN", "NEXT_DAY":
		return bindSparkExtra(name, args)
	case "ARRAY_DISTINCT", "ARRAY_UNION", "ARRAY_INTERSECT", "ARRAY_EXCEPT", "ARRAYS_OVERLAP":
		return bindArraySet(name, args)
	case "FROM_UTC_TIMESTAMP", "TO_UTC_TIMESTAMP":
		return bindZoneConversion(name, args)
	}
	if (name == "TO_DATE" || name == "TO_TIMESTAMP") && len(args) == 2 {
		return bindSparkExtra(name, args)
	}
	arity := func(lo, hi int) error {
		if len(args) < lo || hi >= 0 && len(args) > hi {
			return failure(InvalidArgument, "%s expects %d to %d arguments", name, lo, hi)
		}
		return nil
	}
	kind := func(k Kind) Type { return Type{Kind: k} }
	common := func(start int) (Type, error) {
		t := kind(NullKind)
		for _, a := range args[start:] {
			var err error
			t, err = commonType(t, a.typ)
			if err != nil {
				return Type{}, err
			}
		}
		return t, nil
	}
	strictWithExecution := func(typ Type, fn func(*execution, []any) (any, error)) boundExpr {
		return boundExpr{typ, func(e *execution, r Row) (any, error) {
			values := make([]any, len(args))
			for i, a := range args {
				v, err := a.eval(e, r)
				if err != nil || v == nil {
					return nil, err
				}
				values[i] = v
			}
			return fn(e, values)
		}}
	}
	strict := func(typ Type, fn func([]any) (any, error)) boundExpr {
		return strictWithExecution(typ, func(_ *execution, values []any) (any, error) {
			return fn(values)
		})
	}
	switch name {
	case "COALESCE", "NVL", "IFNULL":
		if err := arity(1, -1); err != nil {
			return boundExpr{}, err
		}
		t, err := common(0)
		if err != nil {
			return boundExpr{}, err
		}
		return boundExpr{t, func(e *execution, r Row) (any, error) {
			for _, a := range args {
				v, err := a.eval(e, r)
				if err != nil {
					return nil, err
				}
				if v != nil {
					return castValue(v, t)
				}
			}
			return nil, nil
		}}, nil
	case "IF":
		if err := arity(3, 3); err != nil {
			return boundExpr{}, err
		}
		args[0], err = booleanExpression(args[0])
		if err != nil {
			return boundExpr{}, err
		}
		t, err := commonType(args[1].typ, args[2].typ)
		if err != nil {
			return boundExpr{}, err
		}
		return boundExpr{t, func(e *execution, r Row) (any, error) {
			cond, err := args[0].eval(e, r)
			if err != nil {
				return nil, err
			}
			i := 2
			if cond == true {
				i = 1
			}
			v, err := args[i].eval(e, r)
			if err != nil {
				return nil, err
			}
			return castValue(v, t)
		}}, nil
	case "NVL2":
		if err := arity(3, 3); err != nil {
			return boundExpr{}, err
		}
		t, err := commonType(args[1].typ, args[2].typ)
		if err != nil {
			return boundExpr{}, err
		}
		return boundExpr{t, func(e *execution, r Row) (any, error) {
			v, err := args[0].eval(e, r)
			if err != nil {
				return nil, err
			}
			i := 1
			if v == nil {
				i = 2
			}
			v, err = args[i].eval(e, r)
			if err != nil {
				return nil, err
			}
			return castValue(v, t)
		}}, nil
	case "NANVL":
		if err := arity(2, 2); err != nil {
			return boundExpr{}, err
		}
		t, err := commonType(args[0].typ, args[1].typ)
		if err != nil {
			return boundExpr{}, err
		}
		if !isFloat(t.Kind) && t.Kind != NullKind {
			return boundExpr{}, failure(InvalidArgument, "NANVL requires floating-point arguments")
		}
		return boundExpr{t, func(e *execution, r Row) (any, error) {
			v, err := args[0].eval(e, r)
			if err != nil || v == nil {
				return nil, err
			}
			n, err := castAs[float64](v, t)
			if err != nil {
				return nil, err
			}
			if math.IsNaN(n) {
				v, err = args[1].eval(e, r)
				if err != nil {
					return nil, err
				}
				return castValue(v, t)
			}
			return n, nil
		}}, nil
	case "NULLIFZERO", "ZEROIFNULL":
		if err := arity(1, 1); err != nil {
			return boundExpr{}, err
		}
		t := args[0].typ
		if t.Kind == NullKind && name == "ZEROIFNULL" {
			t = kind(IntKind)
		}
		if !isNumeric(t.Kind) && t.Kind != NullKind {
			return boundExpr{}, failure(InvalidArgument, "%s requires a numeric argument", name)
		}
		return boundExpr{t, func(e *execution, r Row) (any, error) {
			v, err := args[0].eval(e, r)
			if err != nil {
				return nil, err
			}
			if v == nil {
				if name == "ZEROIFNULL" {
					return castValue(int64(0), t)
				}
				return nil, nil
			}
			if name == "NULLIFZERO" {
				c, err := compareValues(v, int64(0), t)
				if err != nil || c == 0 {
					return nil, err
				}
			}
			return v, nil
		}}, nil
	case "NULLIF":
		if err := arity(2, 2); err != nil {
			return boundExpr{}, err
		}
		t, err := commonType(args[0].typ, args[1].typ)
		if err != nil {
			return boundExpr{}, err
		}
		return boundExpr{args[0].typ, func(e *execution, r Row) (any, error) {
			a, err := args[0].eval(e, r)
			if err != nil || a == nil {
				return nil, err
			}
			b, err := args[1].eval(e, r)
			if err != nil {
				return nil, err
			}
			if b == nil {
				return a, nil
			}
			c, err := compareValues(a, b, t)
			if err != nil || c == 0 {
				return nil, err
			}
			return a, nil
		}}, nil
	case "GREATEST", "LEAST":
		if err := arity(2, -1); err != nil {
			return boundExpr{}, err
		}
		t, err := common(0)
		if err != nil {
			return boundExpr{}, err
		}
		return boundExpr{t, func(e *execution, r Row) (any, error) {
			var best any
			for _, a := range args {
				v, err := a.eval(e, r)
				if err != nil {
					return nil, err
				}
				if v == nil {
					continue
				}
				if best != nil {
					c, err := compareValues(v, best, t)
					if err != nil {
						return nil, err
					}
					if name == "GREATEST" && c <= 0 || name == "LEAST" && c >= 0 {
						continue
					}
				}
				best, err = castValue(v, t)
				if err != nil {
					return nil, err
				}
			}
			return best, nil
		}}, nil
	case "CURRENT_DATE", "CURRENT_TIMESTAMP", "NOW", "CURRENT_TIMESTAMP_NTZ", "LOCALTIMESTAMP":
		if err := arity(0, 0); err != nil {
			return boundExpr{}, err
		}
		t := kind(TimestampTZKind)
		switch name {
		case "CURRENT_DATE":
			t = kind(DateKind)
		case "CURRENT_TIMESTAMP_NTZ", "LOCALTIMESTAMP":
			t = kind(TimestampKind)
		}
		return boundExpr{t, func(e *execution, _ Row) (any, error) {
			switch t.Kind {
			case DateKind:
				return Date(floorDiv(e.now.UnixMicro(), 86400000000)), nil
			case TimestampKind:
				return Timestamp(e.now.UnixMicro()), nil
			default:
				return TimestampTZ(e.now.UnixMicro()), nil
			}
		}}, nil
	case "ARRAY":
		t, err := common(0)
		if err != nil {
			return boundExpr{}, err
		}
		return boundExpr{Type{Kind: ArrayKind, Element: &t}, func(e *execution, r Row) (any, error) {
			out := make([]any, len(args))
			for i, a := range args {
				v, err := a.eval(e, r)
				if err != nil {
					return nil, err
				}
				out[i], err = castValue(v, t)
				if err != nil {
					return nil, err
				}
			}
			return out, nil
		}}, nil
	case "STRUCT", "NAMED_STRUCT":
		fields := make([]Column, 0, len(args))
		if name == "NAMED_STRUCT" && len(args)%2 != 0 {
			return boundExpr{}, failure(InvalidArgument, "named_struct requires name and value pairs")
		}
		step := 1
		if name == "NAMED_STRUCT" {
			step = 2
		}
		for i := 0; i < len(args); i += step {
			colName, idx := "col"+strconv.Itoa(i+1), i
			if step == 2 {
				v, ok := x.args[i].value.(string)
				if !ok || x.args[i].kind != "literal" {
					return boundExpr{}, failure(InvalidArgument, "named_struct field names must be string literals")
				}
				colName, idx = v, i+1
			} else if x.args[i].kind == "column" {
				colName = x.args[i].path[len(x.args[i].path)-1]
			}
			fields = append(fields, Column{Name: colName, Type: args[idx].typ, Nullable: true})
		}
		return boundExpr{Type{Kind: StructKind, Fields: fields}, func(e *execution, r Row) (any, error) {
			out := make(StructValue, 0, len(fields))
			for i := 0; i < len(args); i += step {
				j := i
				if step == 2 {
					j++
				}
				v, err := args[j].eval(e, r)
				if err != nil {
					return nil, err
				}
				out = append(out, v)
			}
			return out, nil
		}}, nil
	case "MAP":
		if len(args)%2 != 0 {
			return boundExpr{}, failure(InvalidArgument, "map requires key and value pairs")
		}
		kt, vt := kind(NullKind), kind(NullKind)
		for i := 0; i < len(args); i += 2 {
			kt, err = commonType(kt, args[i].typ)
			if err != nil {
				return boundExpr{}, err
			}
			vt, err = commonType(vt, args[i+1].typ)
			if err != nil {
				return boundExpr{}, err
			}
		}
		return boundExpr{Type{Kind: MapKind, Key: &kt, Value: &vt}, func(e *execution, r Row) (any, error) {
			out := make(MapValue, 0, len(args)/2)
			for i := 0; i < len(args); i += 2 {
				k, err := args[i].eval(e, r)
				if err != nil {
					return nil, err
				}
				if k == nil {
					return nil, failure(InvalidArgument, "map keys cannot be null")
				}
				k, err = castValue(k, kt)
				if err != nil {
					return nil, err
				}
				for _, entry := range out {
					c, err := compareValues(k, entry.Key, kt)
					if err != nil {
						return nil, err
					}
					if c == 0 {
						return nil, failure(InvalidArgument, "duplicate map key")
					}
				}
				v, err := args[i+1].eval(e, r)
				if err != nil {
					return nil, err
				}
				v, err = castValue(v, vt)
				if err != nil {
					return nil, err
				}
				out = append(out, MapEntry{k, v})
			}
			return out, nil
		}}, nil
	case "ARRAY_LENGTH":
		if err := arity(2, 2); err != nil {
			return boundExpr{}, err
		}
		if args[0].typ.Kind != ArrayKind && args[0].typ.Kind != NullKind || !isInteger(args[1].typ.Kind) && args[1].typ.Kind != NullKind {
			return boundExpr{}, failure(InvalidArgument, "ARRAY_LENGTH expects an array and an integer dimension")
		}
		return strict(kind(IntKind), func(v []any) (any, error) {
			a, ok := v[0].([]any)
			dimension, valid := v[1].(int64)
			if !ok || !valid || dimension < math.MinInt32 || dimension > math.MaxInt32 {
				return nil, failure(InvalidArgument, "ARRAY_LENGTH expects an array and a 32-bit integer dimension")
			}
			if dimension != 1 || len(a) == 0 {
				return nil, nil
			}
			return int64(len(a)), nil
		}), nil
	case "SIZE", "CARDINALITY", "ARRAY_SIZE":
		if err := arity(1, 1); err != nil {
			return boundExpr{}, err
		}
		return strict(kind(IntKind), func(v []any) (any, error) {
			switch a := v[0].(type) {
			case []any:
				return int64(len(a)), nil
			case MapValue:
				return int64(len(a)), nil
			default:
				return nil, failure(InvalidArgument, "%s requires an array or map", name)
			}
		}), nil
	case "ELEMENT_AT", "TRY_ELEMENT_AT":
		if err := arity(2, 2); err != nil {
			return boundExpr{}, err
		}
		t := args[0].typ
		var out Type
		switch t.Kind {
		case ArrayKind:
			if t.Element == nil {
				return boundExpr{}, failure(InvalidArgument, "missing array element type")
			}
			out = *t.Element
		case MapKind:
			if t.Value == nil {
				return boundExpr{}, failure(InvalidArgument, "missing map value type")
			}
			out = *t.Value
		default:
			return boundExpr{}, typeMismatch(name, t, args[1].typ)
		}
		return strict(out, func(v []any) (any, error) {
			if a, ok := v[0].([]any); ok {
				n, err := castAs[int64](v[1], kind(LongKind))
				if err != nil {
					return nil, err
				}
				if n == 0 {
					return nil, failure(InvalidArgument, "element_at index cannot be zero")
				}
				i := n - 1
				if n < 0 {
					i = int64(len(a)) + n
				}
				if i < 0 || i >= int64(len(a)) {
					if name == "TRY_ELEMENT_AT" {
						return nil, nil
					}
					return nil, failure(InvalidArgument, "array index %d out of bounds", n)
				}
				return a[i], nil
			}
			if m, ok := v[0].(MapValue); ok {
				for _, entry := range m {
					c, err := compareValues(entry.Key, v[1], *t.Key)
					if err != nil {
						return nil, err
					}
					if c == 0 {
						return entry.Value, nil
					}
				}
			}
			return nil, nil
		}), nil
	case "ARRAY_CONTAINS":
		if err := arity(2, 2); err != nil {
			return boundExpr{}, err
		}
		if args[0].typ.Element == nil {
			return boundExpr{}, typeMismatch(name, args[0].typ)
		}
		t, err := commonType(*args[0].typ.Element, args[1].typ)
		if err != nil {
			return boundExpr{}, err
		}
		return strict(kind(BooleanKind), func(v []any) (any, error) {
			a, ok := v[0].([]any)
			if !ok {
				return nil, failure(InvalidArgument, "array_contains requires an array")
			}
			unknown := false
			for _, item := range a {
				if item == nil {
					unknown = true
					continue
				}
				c, err := compareValues(item, v[1], t)
				if err != nil {
					return nil, err
				}
				if c == 0 {
					return true, nil
				}
			}
			if unknown {
				return nil, nil
			}
			return false, nil
		}), nil
	case "REPEAT", "LPAD", "RPAD", "LEFT", "RIGHT", "SPLIT_PART", "SUBSTRING_INDEX", "TRANSLATE", "INITCAP", "REGEXP_EXTRACT", "REGEXP_EXTRACT_ALL", "REGEXP_SUBSTR", "REGEXP_INSTR", "REGEXP_COUNT", "REGEXP_LIKE", "REGEXP", "RLIKE":
		lo, hi := 2, 2
		switch name {
		case "LPAD", "RPAD":
			lo, hi = 2, 3
		case "SPLIT_PART", "SUBSTRING_INDEX", "TRANSLATE":
			lo, hi = 3, 3
		case "INITCAP":
			lo, hi = 1, 1
		case "REGEXP_EXTRACT", "REGEXP_EXTRACT_ALL":
			lo, hi = 2, 3
		}
		if err := arity(lo, hi); err != nil {
			return boundExpr{}, err
		}
		t := kind(StringKind)
		switch name {
		case "REGEXP_INSTR", "REGEXP_COUNT":
			t = kind(IntKind)
		case "REGEXP_LIKE", "REGEXP", "RLIKE":
			t = kind(BooleanKind)
		case "REGEXP_EXTRACT_ALL":
			elem := kind(StringKind)
			t = Type{Kind: ArrayKind, Element: &elem}
		}
		return strictWithExecution(t, func(e *execution, v []any) (any, error) { return extraStringScalar(e, name, v) }), nil
	case "LOWER", "LCASE", "UPPER", "UCASE", "TRIM", "LTRIM", "RTRIM", "REVERSE", "LENGTH", "CHAR_LENGTH", "CHARACTER_LENGTH", "OCTET_LENGTH":
		if err := arity(1, 1); err != nil {
			return boundExpr{}, err
		}
		t := kind(StringKind)
		if name == "LENGTH" || name == "CHAR_LENGTH" || name == "CHARACTER_LENGTH" || name == "OCTET_LENGTH" {
			t = kind(IntKind)
		}
		if name == "REVERSE" && args[0].typ.Kind == ArrayKind {
			t = args[0].typ
		}
		return strict(t, func(v []any) (any, error) {
			if a, ok := v[0].([]any); ok && name == "REVERSE" {
				out := append([]any(nil), a...)
				for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
					out[i], out[j] = out[j], out[i]
				}
				return out, nil
			}
			if b, ok := v[0].([]byte); ok && (name == "LENGTH" || name == "OCTET_LENGTH") {
				return int64(len(b)), nil
			}
			s, ok := v[0].(string)
			if !ok {
				return nil, failure(InvalidArgument, "%s requires a string", name)
			}
			switch name {
			case "LOWER", "LCASE":
				return strings.ToLower(s), nil
			case "UPPER", "UCASE":
				return strings.ToUpper(s), nil
			case "TRIM":
				return strings.Trim(s, " "), nil
			case "LTRIM":
				return strings.TrimLeft(s, " "), nil
			case "RTRIM":
				return strings.TrimRight(s, " "), nil
			case "REVERSE":
				r := []rune(s)
				for i, j := 0, len(r)-1; i < j; i, j = i+1, j-1 {
					r[i], r[j] = r[j], r[i]
				}
				return string(r), nil
			case "OCTET_LENGTH":
				return int64(len(s)), nil
			default:
				return int64(utf8.RuneCountInString(s)), nil
			}
		}), nil
	case "CONCAT", "CONCAT_WS":
		minArgs := 1
		if err := arity(minArgs, -1); err != nil {
			return boundExpr{}, err
		}
		if name == "CONCAT" {
			var collection Kind
			for _, arg := range args {
				if arg.typ.Kind == ArrayKind || arg.typ.Kind == BinaryKind {
					collection = arg.typ.Kind
					break
				}
			}
			if collection != "" {
				t := kind(NullKind)
				for _, arg := range args {
					if arg.typ.Kind != collection && arg.typ.Kind != NullKind {
						return boundExpr{}, failure(InvalidArgument, "CONCAT requires compatible arguments")
					}
					var err error
					t, err = commonType(t, arg.typ)
					if err != nil {
						return boundExpr{}, err
					}
				}
				return strictWithExecution(t, func(e *execution, v []any) (any, error) {
					if collection == BinaryKind {
						var out []byte
						for _, x := range v {
							b, err := valueAs[[]byte](x)
							if err != nil {
								return nil, err
							}
							if err := e.checkStringSize(int64(len(out)), 1, int64(len(b))); err != nil {
								return nil, err
							}
							out = append(out, b...)
						}
						return out, nil
					}
					lease := e.lease()
					defer lease.close()
					var out []any
					for _, x := range v {
						a, err := valueAs[[]any](x)
						if err != nil {
							return nil, err
						}
						if err := lease.add(estimateValue(a, 0)); err != nil {
							return nil, err
						}
						converted, err := castAs[[]any](a, t)
						if err != nil {
							return nil, err
						}
						out = append(out, converted...)
					}
					return out, nil
				}), nil
			}
		}
		return boundExpr{kind(StringKind), func(e *execution, r Row) (any, error) {
			sep := ""
			start := 0
			if name == "CONCAT_WS" {
				v, err := args[0].eval(e, r)
				if err != nil || v == nil {
					return nil, err
				}
				var ok bool
				sep, ok = v.(string)
				if !ok {
					return nil, failure(InvalidArgument, "separator must be a string")
				}
				start = 1
			}
			var parts []string
			for _, a := range args[start:] {
				v, err := a.eval(e, r)
				if err != nil {
					return nil, err
				}
				if v == nil {
					if name == "CONCAT" {
						return nil, nil
					}
					continue
				}
				switch y := v.(type) {
				case string:
					parts = append(parts, y)
				case []any:
					if name != "CONCAT_WS" {
						return nil, failure(Unsupported, "array concat requires an array result")
					}
					for _, item := range y {
						if item != nil {
							parts = append(parts, valueString(item))
						}
					}
				default:
					parts = append(parts, valueString(y))
				}
			}
			return checkedJoin(e, parts, sep)
		}}, nil
	case "SUBSTRING", "SUBSTR":
		if err := arity(2, 3); err != nil {
			return boundExpr{}, err
		}
		return strict(kind(StringKind), func(v []any) (any, error) {
			s, ok := v[0].(string)
			if !ok {
				return nil, failure(InvalidArgument, "substring requires a string")
			}
			pos, err := castAs[int64](v[1], kind(LongKind))
			if err != nil {
				return nil, err
			}
			r := []rune(s)
			if pos > 0 {
				pos--
			} else if pos < 0 {
				pos += int64(len(r))
			}
			end := int64(len(r))
			if len(v) == 3 {
				length, err := castAs[int64](v[2], kind(LongKind))
				if err != nil {
					return nil, err
				}
				if length <= 0 {
					return "", nil
				}
				if pos <= math.MaxInt64-length {
					end = min(end, pos+length)
				}
			}
			pos = max(int64(0), min(pos, int64(len(r))))
			end = max(pos, end)
			return string(r[pos:end]), nil
		}), nil
	case "STARTSWITH", "STARTS_WITH", "ENDSWITH", "ENDS_WITH", "CONTAINS", "INSTR", "REPLACE", "SPLIT", "REGEXP_REPLACE":
		lo, hi := 2, 2
		if name == "REPLACE" || name == "REGEXP_REPLACE" {
			lo, hi = 2, 3
			if name == "REGEXP_REPLACE" {
				lo, hi = 3, 4
			}
		}
		if name == "SPLIT" {
			hi = 3
		}
		if err := arity(lo, hi); err != nil {
			return boundExpr{}, err
		}
		t := kind(BooleanKind)
		if name == "INSTR" {
			t = kind(IntKind)
		}
		if name == "REPLACE" || name == "REGEXP_REPLACE" {
			t = kind(StringKind)
		}
		if name == "SPLIT" {
			element := kind(StringKind)
			t = Type{Kind: ArrayKind, Element: &element}
		}
		return strictWithExecution(t, func(e *execution, v []any) (any, error) {
			a, err := castAs[string](v[0], kind(StringKind))
			if err != nil {
				return nil, err
			}
			b, err := castAs[string](v[1], kind(StringKind))
			if err != nil {
				return nil, err
			}
			switch name {
			case "STARTSWITH", "STARTS_WITH":
				return strings.HasPrefix(a, b), nil
			case "ENDSWITH", "ENDS_WITH":
				return strings.HasSuffix(a, b), nil
			case "CONTAINS":
				return strings.Contains(a, b), nil
			case "INSTR":
				i := strings.Index(a, b)
				if i < 0 {
					return int64(0), nil
				}
				return int64(utf8.RuneCountInString(a[:i]) + 1), nil
			case "REPLACE":
				c := ""
				if len(v) == 3 {
					replacement, ok := v[2].(string)
					if !ok {
						return nil, failure(InvalidArgument, "replace requires strings")
					}
					c = replacement
				}
				if b == "" {
					return a, nil
				}
				if len(c) > len(b) {
					if err := e.checkStringSize(int64(len(a)), int64(strings.Count(a, b)), int64(len(c)-len(b))); err != nil {
						return nil, err
					}
				}
				return strings.ReplaceAll(a, b, c), nil
			case "SPLIT":
				re, err := regexp.Compile(b)
				if err != nil {
					return nil, failure(InvalidArgument, "invalid regular expression: %v", err)
				}
				limit := -1
				if len(v) == 3 {
					n, err := castAs[int64](v[2], kind(IntKind))
					if err != nil {
						return nil, err
					}
					if n > 0 {
						limit = int(n)
					}
				}
				parts := re.Split(a, limit)
				out := make([]any, len(parts))
				for i := range parts {
					out[i] = parts[i]
				}
				return out, nil
			default:
				c, ok := v[2].(string)
				if !ok {
					return nil, failure(InvalidArgument, "regexp_replace requires strings")
				}
				re, err := regexp.Compile(b)
				if err != nil {
					return nil, failure(InvalidArgument, "invalid regular expression: %v", err)
				}
				if len(v) == 4 {
					position, err := castAs[int64](v[3], kind(IntKind))
					if err != nil {
						return nil, err
					}
					if position < 1 {
						return nil, failure(InvalidArgument, "regexp_replace position must be positive")
					}
					runes := []rune(a)
					if position > int64(len(runes)) {
						return a, nil
					}
					i := int(position - 1)
					rest, err := checkedRegexReplace(e, re, string(runes[i:]), c)
					if err != nil {
						return nil, err
					}
					return checkedJoin(e, []string{string(runes[:i]), rest}, "")
				}
				return checkedRegexReplace(e, re, a, c)
			}
		}), nil
	case "ABS", "FLOOR", "CEIL", "CEILING", "ROUND", "BROUND", "SQRT", "POW", "POWER", "SIGN", "SIGNUM":
		lo, hi := 1, 1
		if name == "ROUND" || name == "BROUND" || name == "FLOOR" || name == "CEIL" || name == "CEILING" {
			hi = 2
		}
		if name == "POW" || name == "POWER" {
			lo, hi = 2, 2
		}
		if err := arity(lo, hi); err != nil {
			return boundExpr{}, err
		}
		t := args[0].typ
		if !isNumeric(t.Kind) && t.Kind != NullKind {
			return boundExpr{}, typeMismatch(name, t)
		}
		if name == "SQRT" || name == "POW" || name == "POWER" {
			t = kind(DoubleKind)
		}
		floorCeil := name == "FLOOR" || name == "CEIL" || name == "CEILING"
		rounding := floorCeil || name == "ROUND" || name == "BROUND"
		scale := int64(0)
		if rounding && len(args) == 2 {
			if !foldableScale(x.args[1]) || args[1].typ.Kind != IntKind && args[1].typ.Kind != NullKind {
				return boundExpr{}, failure(InvalidArgument, "%s requires a constant integer scale", name)
			}
			v, err := args[1].eval(&execution{ctx: p.ctx, params: p.params, now: p.now}, nil)
			if err != nil {
				return boundExpr{}, err
			}
			if v == nil {
				if floorCeil {
					return boundExpr{}, failure(InvalidArgument, "%s requires a nonnull scale", name)
				}
			} else {
				scale, err = valueAs[int64](v)
				if err != nil {
					return boundExpr{}, err
				}
			}
		}
		if floorCeil && len(args) == 1 {
			if t.Kind == DecimalKind {
				if t.Scale != 0 {
					t = Type{Kind: DecimalKind, Precision: min(38, t.Precision-t.Scale+1)}
				}
			} else if t.Kind != NullKind {
				t = kind(LongKind)
			}
		} else if floorCeil && len(args) == 2 && t.Kind != NullKind {
			t = roundingDecimalType(roundInputDecimalType(t), scale)
		} else if (name == "ROUND" || name == "BROUND") && t.Kind == DecimalKind {
			t = roundingDecimalType(t, scale)
		}
		return strict(t, func(v []any) (any, error) { return numericScalar(name, v, t) }), nil
	case "DATE_PART", "DATEPART":
		if err := arity(2, 2); err != nil {
			return boundExpr{}, err
		}
		if x.args[0].kind != "literal" {
			return boundExpr{}, failure(InvalidArgument, "%s requires a literal field", name)
		}
		field, ok := x.args[0].value.(string)
		if !ok {
			return boundExpr{}, failure(InvalidArgument, "%s requires a string field", name)
		}
		field, ok = temporalField(field)
		if !ok {
			return boundExpr{}, failure(InvalidArgument, "unsupported date field")
		}
		t := kind(IntKind)
		if field == "SECOND" {
			t = Type{Kind: DecimalKind, Precision: 8, Scale: 6}
		}
		return strict(t, func(v []any) (any, error) { return extractTemporal(field, v[1]) }), nil
	case "DATE_TRUNC", "TRUNC":
		if err := arity(2, 2); err != nil {
			return boundExpr{}, err
		}
		t := kind(TimestampTZKind)
		if name == "TRUNC" {
			t = kind(DateKind)
		}
		return strict(t, func(v []any) (any, error) {
			format, source := v[0], v[1]
			if name == "TRUNC" {
				format, source = v[1], v[0]
			}
			return truncateTemporal(format, source, name == "TRUNC")
		}), nil
	case "YEAR", "MONTH", "DAY", "DAYOFMONTH", "HOUR", "MINUTE", "SECOND", "DAYOFWEEK", "DAYOFYEAR", "QUARTER", "WEEKDAY", "WEEKOFYEAR", "DATE_ADD", "DATE_SUB", "DATEDIFF", "DATE_DIFF", "TO_DATE", "TO_TIMESTAMP":
		lo, hi := 1, 1
		if name == "DATE_ADD" || name == "DATE_SUB" || name == "DATEDIFF" || name == "DATE_DIFF" {
			lo, hi = 2, 2
		}
		if err := arity(lo, hi); err != nil {
			return boundExpr{}, err
		}
		t := kind(IntKind)
		if name == "DATE_ADD" || name == "DATE_SUB" || name == "TO_DATE" {
			t = kind(DateKind)
		}
		if name == "TO_TIMESTAMP" {
			t = kind(TimestampTZKind)
		}
		return strict(t, func(v []any) (any, error) { return dateScalar(name, v) }), nil
	default:
		return boundExpr{}, failure(Unsupported, "function %s is unsupported", name)
	}
}

func foldableScale(x *expression) bool {
	switch x.kind {
	case "literal", "parameter":
		return true
	case "unary", "binary", "cast":
		for _, a := range x.args {
			if !foldableScale(a) {
				return false
			}
		}
		return true
	}
	return false
}

func roundInputDecimalType(t Type) Type {
	switch t.Kind {
	case DecimalKind:
		return t
	case FloatKind:
		return Type{Kind: DecimalKind, Precision: 14, Scale: 7}
	case DoubleKind:
		return Type{Kind: DecimalKind, Precision: 30, Scale: 15}
	default:
		return decimalType(t)
	}
}

func roundingDecimalType(t Type, scale int64) Type {
	scale = max(int64(-38), min(int64(38), scale))
	integral := t.Precision - t.Scale + 1
	if scale < 0 {
		return Type{Kind: DecimalKind, Precision: min(38, max(integral, int(-scale)+1))}
	}
	s := min(t.Scale, int(scale))
	return Type{Kind: DecimalKind, Precision: min(38, integral+s), Scale: s}
}

func numericScalar(name string, v []any, t Type) (any, error) {
	if name == "ABS" {
		c, err := compareValues(v[0], int64(0), t)
		if err != nil {
			return nil, err
		}
		if c < 0 {
			return numericBinary("-", int64(0), v[0], t)
		}
		return v[0], nil
	}
	if name == "SIGN" || name == "SIGNUM" {
		c, err := compareValues(v[0], int64(0), t)
		if err != nil {
			return nil, err
		}
		return castValue(int64(c), t)
	}
	if name == "ROUND" || name == "BROUND" || (name == "FLOOR" || name == "CEIL" || name == "CEILING") && (len(v) == 2 || t.Kind == DecimalKind) {
		scale := int64(0)
		if len(v) > 1 {
			n, err := castAs[int64](v[1], Type{Kind: LongKind})
			if err != nil {
				return nil, err
			}
			scale = n
		}
		scale = max(int64(-38), min(int64(38), scale))
		value := v[0]
		if f, ok := value.(float64); ok {
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return castValue(f, t)
			}
			value = strconv.FormatFloat(f, 'g', -1, 64)
		}
		r, err := asRat(value)
		if err != nil {
			return nil, err
		}
		factor := new(big.Rat).SetInt(pow10(int(abs64(scale))))
		if scale >= 0 {
			r.Mul(r, factor)
		} else {
			r.Quo(r, factor)
		}
		n := new(big.Int)
		switch name {
		case "FLOOR", "CEIL", "CEILING":
			rem := new(big.Int)
			n.QuoRem(r.Num(), r.Denom(), rem)
			if rem.Sign() != 0 {
				if name == "FLOOR" && r.Sign() < 0 {
					n.Sub(n, big.NewInt(1))
				} else if name != "FLOOR" && r.Sign() > 0 {
					n.Add(n, big.NewInt(1))
				}
			}
		case "BROUND":
			rem := new(big.Int)
			n.QuoRem(r.Num(), r.Denom(), rem)
			rem.Abs(rem).Lsh(rem, 1)
			c := rem.Cmp(r.Denom())
			if c > 0 || c == 0 && n.Bit(0) == 1 {
				if r.Sign() < 0 {
					n.Sub(n, big.NewInt(1))
				} else {
					n.Add(n, big.NewInt(1))
				}
			}
		default:
			n = roundRat(r, 0)
		}
		res := new(big.Rat).SetInt(n)
		if scale >= 0 {
			res.Quo(res, factor)
		} else {
			res.Mul(res, factor)
		}
		if t.Kind == DecimalKind {
			return castValue(decimalFrom(roundRat(res, t.Scale), t.Scale), t)
		}
		if isInteger(t.Kind) {
			return castValue(decimalFrom(new(big.Int).Quo(res.Num(), res.Denom()), 0), t)
		}
		f, _ := res.Float64()
		return castValue(f, t)
	}
	x, err := castAs[float64](v[0], Type{Kind: DoubleKind})
	if err != nil {
		return nil, err
	}
	switch name {
	case "SQRT":
		return math.Sqrt(x), nil
	case "POW", "POWER":
		y, err := castAs[float64](v[1], Type{Kind: DoubleKind})
		if err != nil {
			return nil, err
		}
		return math.Pow(x, y), nil
	case "FLOOR", "CEIL", "CEILING":
		if name == "FLOOR" {
			x = math.Floor(x)
		} else {
			x = math.Ceil(x)
		}
		return castValue(x, t)
	}
	return nil, failure(Unsupported, "numeric function %s", name)
}
func abs64(x int64) int64 {
	if x < 0 {
		return -x
	}
	return x
}

func dateScalar(name string, v []any) (any, error) {
	if name == "TO_DATE" {
		return castValue(v[0], Type{Kind: DateKind})
	}
	if name == "TO_TIMESTAMP" {
		return castValue(v[0], Type{Kind: TimestampTZKind})
	}
	t, err := temporalTime(v[0])
	if err != nil {
		return nil, err
	}
	if name == "DATE_ADD" || name == "DATE_SUB" || name == "DATEDIFF" || name == "DATE_DIFF" {
		if name == "DATEDIFF" || name == "DATE_DIFF" {
			other, err := castAs[Date](v[1], Type{Kind: DateKind})
			if err != nil {
				return nil, err
			}
			return int64(floorDiv(t.Unix(), 86400)) - int64(other), nil
		}
		days, err := castAs[int64](v[1], Type{Kind: IntKind})
		if err != nil {
			return nil, err
		}
		if name == "DATE_SUB" {
			days = -days
		}
		result := floorDiv(t.Unix(), 86400) + days
		if result < math.MinInt32 || result > math.MaxInt32 {
			return nil, failure(Overflow, "date out of range")
		}
		return Date(result), nil
	}
	switch name {
	case "YEAR":
		return int64(t.Year()), nil
	case "MONTH":
		return int64(t.Month()), nil
	case "DAY", "DAYOFMONTH":
		return int64(t.Day()), nil
	case "HOUR":
		return int64(t.Hour()), nil
	case "MINUTE":
		return int64(t.Minute()), nil
	case "SECOND":
		return int64(t.Second()), nil
	case "DAYOFWEEK":
		return int64(t.Weekday()) + 1, nil
	case "DAYOFYEAR":
		return int64(t.YearDay()), nil
	case "QUARTER":
		return int64((int(t.Month())-1)/3 + 1), nil
	case "WEEKDAY":
		return int64((int(t.Weekday()) + 6) % 7), nil
	case "WEEKOFYEAR":
		_, week := t.ISOWeek()
		return int64(week), nil
	}
	return nil, failure(Unsupported, "date function %s", name)
}
