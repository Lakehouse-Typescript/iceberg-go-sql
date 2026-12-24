package icebergsql

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/apache/arrow-go/v18/parquet/variant"
)

const maxJSONDepth = 256

type jsonMember struct {
	name  string
	value any
}

type jsonObject []jsonMember

func (o jsonObject) get(name string) (any, bool) {
	for _, f := range o {
		if f.name == name {
			return f.value, true
		}
	}
	return nil, false
}

// decodeJSON preserves object order and numeric precision.
func decodeJSON(s string) (any, error) {
	d := json.NewDecoder(strings.NewReader(s))
	d.UseNumber()
	var read func(int) (any, error)
	read = func(depth int) (any, error) {
		if depth > maxJSONDepth {
			return nil, fmt.Errorf("JSON nesting exceeds %d", maxJSONDepth)
		}
		t, err := d.Token()
		if err != nil {
			return nil, err
		}
		switch t {
		case json.Delim('{'):
			var obj jsonObject
			index := make(map[string]int)
			for d.More() {
				key, err := d.Token()
				if err != nil {
					return nil, err
				}
				name, ok := key.(string)
				if !ok {
					return nil, fmt.Errorf("invalid JSON field")
				}
				v, err := read(depth + 1)
				if err != nil {
					return nil, err
				}
				if i, exists := index[name]; exists {
					obj[i].value = v
				} else {
					index[name] = len(obj)
					obj = append(obj, jsonMember{name, v})
				}
			}
			end, err := d.Token()
			if err != nil || end != json.Delim('}') {
				return nil, fmt.Errorf("invalid JSON object")
			}
			return obj, nil
		case json.Delim('['):
			var a []any
			for d.More() {
				v, err := read(depth + 1)
				if err != nil {
					return nil, err
				}
				a = append(a, v)
			}
			end, err := d.Token()
			if err != nil || end != json.Delim(']') {
				return nil, fmt.Errorf("invalid JSON array")
			}
			return a, nil
		default:
			if _, delim := t.(json.Delim); delim {
				return nil, fmt.Errorf("unexpected JSON delimiter")
			}
			return t, nil
		}
	}
	v, err := read(0)
	if err != nil {
		return nil, err
	}
	if _, err = d.Token(); !isEOF(err) {
		return nil, fmt.Errorf("unexpected data after JSON value")
	}
	return v, nil
}

// ParseVariant parses a JSON document into a Parquet Variant value.
func ParseVariant(s string) (Variant, error) {
	if _, err := decodeJSON(s); err != nil {
		return Variant{}, failure(InvalidCast, "invalid JSON: %v", err)
	}
	v, err := variant.ParseJSON(s, false)
	if err != nil {
		return Variant{}, failure(InvalidCast, "invalid variant: %v", err)
	}
	return v, nil
}

func jsonQuote(s string) string {
	var b bytes.Buffer
	e := json.NewEncoder(&b)
	e.SetEscapeHTML(false)
	_ = e.Encode(s)
	return strings.TrimSuffix(b.String(), "\n")
}

func documentJSON(v any) string {
	switch x := v.(type) {
	case nil:
		return "null"
	case bool:
		return strconv.FormatBool(x)
	case string:
		return jsonQuote(x)
	case json.Number:
		return x.String()
	case []any:
		parts := make([]string, len(x))
		for i, item := range x {
			parts[i] = documentJSON(item)
		}
		return "[" + strings.Join(parts, ",") + "]"
	case jsonObject:
		parts := make([]string, len(x))
		for i, f := range x {
			parts[i] = jsonQuote(f.name) + ":" + documentJSON(f.value)
		}
		return "{" + strings.Join(parts, ",") + "}"
	}
	return "null"
}

type jsonPathStep struct {
	field    string
	index    int
	isField  bool
	wildcard bool
}

func parseJSONPath(s string, wildcard bool) ([]jsonPathStep, error) {
	bad := func() ([]jsonPathStep, error) { return nil, failure(InvalidArgument, "invalid JSON path %q", s) }
	if len(s) == 0 || s[0] != '$' {
		return bad()
	}
	var steps []jsonPathStep
	for i := 1; i < len(s); {
		if len(steps) >= maxJSONDepth {
			return bad()
		}
		switch s[i] {
		case '.':
			i++
			start := i
			for i < len(s) && s[i] != '.' && s[i] != '[' {
				i++
			}
			if start == i || s[start:i] == "*" {
				return bad()
			}
			steps = append(steps, jsonPathStep{field: s[start:i], isField: true})
		case '[':
			i++
			if i >= len(s) {
				return bad()
			}
			if s[i] == '\'' || s[i] == '"' {
				quote := s[i]
				i++
				var field strings.Builder
				for i < len(s) && s[i] != quote {
					if s[i] != '\\' {
						field.WriteByte(s[i])
						i++
						continue
					}
					i++
					if i >= len(s) {
						return bad()
					}
					switch s[i] {
					case 'b':
						field.WriteByte('\b')
					case 'f':
						field.WriteByte('\f')
					case 'n':
						field.WriteByte('\n')
					case 'r':
						field.WriteByte('\r')
					case 't':
						field.WriteByte('\t')
					case 'u':
						if i+4 >= len(s) {
							return bad()
						}
						n, err := strconv.ParseUint(s[i+1:i+5], 16, 16)
						if err != nil {
							return bad()
						}
						field.WriteRune(rune(n))
						i += 4
					default:
						field.WriteByte(s[i])
					}
					i++
				}
				if i+1 >= len(s) || s[i] != quote || s[i+1] != ']' {
					return bad()
				}
				i += 2
				steps = append(steps, jsonPathStep{field: field.String(), isField: true})
			} else if wildcard && i+1 < len(s) && s[i] == '*' && s[i+1] == ']' {
				i += 2
				steps = append(steps, jsonPathStep{wildcard: true})
			} else {
				start := i
				for i < len(s) && s[i] >= '0' && s[i] <= '9' {
					i++
				}
				if i == start || i >= len(s) || s[i] != ']' {
					return bad()
				}
				n, err := strconv.Atoi(s[start:i])
				if err != nil {
					return bad()
				}
				i++
				steps = append(steps, jsonPathStep{index: n})
			}
		default:
			return bad()
		}
	}
	return steps, nil
}

func jsonObjectAtPath(doc any, steps []jsonPathStep) (any, bool) {
	current := []any{doc}
	wildcard := false
	for _, step := range steps {
		var next []any
		wildcard = wildcard || step.wildcard
		for _, v := range current {
			switch {
			case step.wildcard:
				if a, ok := v.([]any); ok {
					next = append(next, a...)
				}
			case step.isField:
				if obj, ok := v.(jsonObject); ok {
					if item, found := obj.get(step.field); found {
						next = append(next, item)
					}
				}
			default:
				if a, ok := v.([]any); ok && step.index < len(a) {
					next = append(next, a[step.index])
				}
			}
		}
		current = next
		if len(current) == 0 {
			return nil, false
		}
	}
	if wildcard && len(current) > 1 {
		return current, true
	}
	return current[0], true
}

func parseSQLType(s string) (typ Type, err error) {
	if len(s) > 1<<16 {
		return Type{}, failure(InvalidArgument, "SQL type is too long")
	}
	tokens, err := lex(s)
	if err != nil {
		return Type{}, err
	}
	p := &parser{sql: s, tokens: tokens}
	defer func() {
		if r := recover(); r != nil {
			if f, ok := r.(parseFailure); ok {
				typ, err = Type{}, f.err
			} else {
				panic(r)
			}
		}
	}()
	typ = p.dataType()
	if p.peek().kind != tokenEOF {
		p.fail("unexpected token %q", p.peek().text)
	}
	return typ, nil
}

func parseJSONSchema(s string) (Type, error) {
	if len(s) > 1<<16 {
		return Type{}, failure(InvalidArgument, "JSON schema is too long")
	}
	lower := strings.ToLower(strings.TrimSpace(s))
	for _, prefix := range []string{"struct", "array", "map"} {
		if strings.HasPrefix(lower, prefix) && strings.HasPrefix(strings.TrimSpace(lower[len(prefix):]), "<") {
			return parseSQLType(s)
		}
	}
	stmt, err := parse("CREATE TABLE _json_schema (" + s + ")")
	if err != nil {
		return Type{}, err
	}
	ddl, ok := stmt.(*ddlStatement)
	if !ok || len(ddl.columns) == 0 || ddl.query != nil {
		return Type{}, failure(InvalidArgument, "invalid JSON schema")
	}
	if err := validateColumns(ddl.columns); err != nil {
		return Type{}, err
	}
	return Type{Kind: StructKind, Fields: ddl.columns}, nil
}

func jsonToSQL(v any, typ Type) (any, error) {
	if v == nil {
		return nil, nil
	}
	switch typ.Kind {
	case VariantKind:
		return ParseVariant(documentJSON(v))
	case StructKind:
		obj, ok := v.(jsonObject)
		if !ok {
			return nil, failure(InvalidCast, "expected JSON object for %s", typ)
		}
		out := make(StructValue, len(typ.Fields))
		for i, f := range typ.Fields {
			item, _ := obj.get(f.Name)
			value, err := jsonToSQL(item, f.Type)
			if err != nil {
				return nil, err
			}
			out[i] = value
		}
		return out, nil
	case ArrayKind:
		a, ok := v.([]any)
		if !ok || typ.Element == nil {
			return nil, failure(InvalidCast, "expected JSON array for %s", typ)
		}
		out := make([]any, len(a))
		for i, item := range a {
			value, err := jsonToSQL(item, *typ.Element)
			if err != nil {
				return nil, err
			}
			out[i] = value
		}
		return out, nil
	case MapKind:
		obj, ok := v.(jsonObject)
		if !ok || typ.Key == nil || typ.Value == nil {
			return nil, failure(InvalidCast, "expected JSON object for %s", typ)
		}
		out := make(MapValue, 0, len(obj))
		for _, f := range obj {
			key, err := castValue(f.name, *typ.Key)
			if err != nil {
				return nil, err
			}
			value, err := jsonToSQL(f.value, *typ.Value)
			if err != nil {
				return nil, err
			}
			out = append(out, MapEntry{key, value})
		}
		return out, nil
	}
	if n, ok := v.(json.Number); ok {
		if i, err := n.Int64(); err == nil {
			v = i
		} else if d, err := ParseDecimal(n.String()); err == nil {
			v = d
		} else if f, err := n.Float64(); err == nil {
			v = f
		} else {
			return nil, failure(InvalidCast, "invalid JSON number %s", n)
		}
	}
	if typ.Kind == BinaryKind {
		if s, ok := v.(string); ok {
			b, err := base64.StdEncoding.DecodeString(s)
			if err != nil {
				return nil, failure(InvalidCast, "invalid base64 value")
			}
			return b, nil
		}
	}
	return castValue(v, typ)
}

func sqlJSON(v any, typ Type) (string, error) {
	if v == nil {
		return "null", nil
	}
	switch x := v.(type) {
	case Variant:
		b, err := x.MarshalJSON()
		return string(b), err
	case string:
		return jsonQuote(x), nil
	case bool, int64:
		return valueString(x), nil
	case float64:
		b, err := json.Marshal(x)
		return string(b), err
	case Decimal:
		return x.String(), nil
	case []byte:
		return jsonQuote(base64.StdEncoding.EncodeToString(x)), nil
	case Date, Time, Timestamp, TimestampTZ, TimestampNS, TimestampTZNS:
		return jsonQuote(valueString(x)), nil
	case []any:
		if typ.Element == nil {
			break
		}
		parts := make([]string, len(x))
		for i, item := range x {
			s, err := sqlJSON(item, *typ.Element)
			if err != nil {
				return "", err
			}
			parts[i] = s
		}
		return "[" + strings.Join(parts, ",") + "]", nil
	case StructValue:
		if len(x) != len(typ.Fields) {
			break
		}
		var parts []string
		for i, item := range x {
			if item == nil {
				continue
			}
			s, err := sqlJSON(item, typ.Fields[i].Type)
			if err != nil {
				return "", err
			}
			parts = append(parts, jsonQuote(typ.Fields[i].Name)+":"+s)
		}
		return "{" + strings.Join(parts, ",") + "}", nil
	case MapValue:
		if typ.Value == nil {
			break
		}
		parts := make([]string, 0, len(x))
		for _, entry := range x {
			s, err := sqlJSON(entry.Value, *typ.Value)
			if err != nil {
				return "", err
			}
			parts = append(parts, jsonQuote(valueString(entry.Key))+":"+s)
		}
		return "{" + strings.Join(parts, ",") + "}", nil
	}
	return "", failure(InvalidArgument, "cannot serialize %T as %s", v, typ)
}

func (p *planner) bindJSONScalar(x *expression, args []boundExpr) (boundExpr, error) {
	name := x.name
	arity := func(lo, hi int) error {
		if len(args) < lo || len(args) > hi {
			return failure(InvalidArgument, "%s expects %d to %d arguments", name, lo, hi)
		}
		return nil
	}
	stringArg := func(i int) error {
		if args[i].typ.Kind != StringKind && args[i].typ.Kind != NullKind {
			return failure(InvalidArgument, "%s requires a string argument", name)
		}
		return nil
	}
	literalType := func(i int, schema bool) (Type, error) {
		if x.args[i].kind != "literal" {
			return Type{}, failure(InvalidArgument, "%s requires a string literal type", name)
		}
		s, ok := x.args[i].value.(string)
		if !ok {
			return Type{}, failure(InvalidArgument, "%s requires a string literal type", name)
		}
		if schema {
			return parseJSONSchema(s)
		}
		return parseSQLType(s)
	}
	var typ Type
	switch name {
	case "PARSE_JSON":
		if err := arity(1, 1); err != nil {
			return boundExpr{}, err
		}
		if err := stringArg(0); err != nil {
			return boundExpr{}, err
		}
		typ = Type{Kind: VariantKind}
	case "GET_JSON_OBJECT":
		if err := arity(2, 2); err != nil {
			return boundExpr{}, err
		}
		for i := range args {
			if err := stringArg(i); err != nil {
				return boundExpr{}, err
			}
		}
		typ = Type{Kind: StringKind}
	case "FROM_JSON":
		if err := arity(2, 2); err != nil {
			return boundExpr{}, err
		}
		for i := range args {
			if err := stringArg(i); err != nil {
				return boundExpr{}, err
			}
		}
		var err error
		typ, err = literalType(1, true)
		if err != nil {
			return boundExpr{}, err
		}
	case "VARIANT_GET", "TRY_VARIANT_GET":
		if err := arity(2, 3); err != nil {
			return boundExpr{}, err
		}
		if args[0].typ.Kind != VariantKind && args[0].typ.Kind != NullKind {
			return boundExpr{}, failure(InvalidArgument, "%s requires a variant", name)
		}
		if err := stringArg(1); err != nil {
			return boundExpr{}, err
		}
		typ = Type{Kind: VariantKind}
		if len(args) == 3 {
			if err := stringArg(2); err != nil {
				return boundExpr{}, err
			}
			var err error
			typ, err = literalType(2, false)
			if err != nil {
				return boundExpr{}, err
			}
		}
	case "TO_JSON":
		if err := arity(1, 1); err != nil {
			return boundExpr{}, err
		}
		switch args[0].typ.Kind {
		case VariantKind, StructKind, ArrayKind, MapKind, NullKind:
		default:
			return boundExpr{}, failure(InvalidArgument, "TO_JSON requires a complex value")
		}
		typ = Type{Kind: StringKind}
	}
	return boundExpr{typ, func(e *execution, row Row) (any, error) {
		values := make([]any, len(args))
		for i, a := range args {
			v, err := a.eval(e, row)
			if err != nil || v == nil {
				return nil, err
			}
			if err := e.checkValue(v); err != nil {
				return nil, err
			}
			values[i] = v
		}
		switch name {
		case "PARSE_JSON":
			source, err := valueAs[string](values[0])
			if err != nil {
				return nil, err
			}
			v, err := ParseVariant(source)
			if err == nil {
				err = e.checkValue(v)
			}
			return v, err
		case "GET_JSON_OBJECT":
			path, err := valueAs[string](values[1])
			if err != nil {
				return nil, err
			}
			source, err := valueAs[string](values[0])
			if err != nil {
				return nil, err
			}
			steps, err := parseJSONPath(path, true)
			if err != nil {
				return nil, nil
			}
			doc, err := decodeJSON(source)
			if err != nil {
				return nil, nil
			}
			v, found := jsonObjectAtPath(doc, steps)
			if !found || v == nil {
				return nil, nil
			}
			if s, ok := v.(string); ok {
				return s, nil
			}
			s := documentJSON(v)
			return s, e.checkValue(s)
		case "FROM_JSON":
			source, err := valueAs[string](values[0])
			if err != nil {
				return nil, err
			}
			doc, err := decodeJSON(source)
			if err != nil {
				return nil, nil
			}
			v, err := jsonToSQL(doc, typ)
			if err != nil {
				return nil, nil
			}
			return v, nil
		case "VARIANT_GET", "TRY_VARIANT_GET":
			pathText, err := valueAs[string](values[1])
			if err != nil {
				return nil, err
			}
			source, err := valueAs[Variant](values[0])
			if err != nil {
				return nil, err
			}
			steps, err := parseJSONPath(pathText, false)
			if err != nil {
				return nil, err
			}
			var path variant.VariantPath
			for _, step := range steps {
				if step.isField {
					path = path.Field(step.field)
				} else {
					path = path.Index(step.index)
				}
			}
			v, found, err := source.GetByPath(path)
			if err != nil || !found {
				return nil, nil
			}
			if typ.Kind == VariantKind {
				return v.Clone(), nil
			}
			b, err := v.MarshalJSON()
			if err == nil {
				var doc any
				doc, err = decodeJSON(string(b))
				if err == nil {
					vSQL, castErr := jsonToSQL(doc, typ)
					if castErr == nil {
						return vSQL, nil
					}
					err = castErr
				}
			}
			if name == "TRY_VARIANT_GET" {
				return nil, nil
			}
			return nil, failure(InvalidCast, "cannot cast variant to %s: %v", typ, err)
		case "TO_JSON":
			s, err := sqlJSON(values[0], args[0].typ)
			if err != nil {
				return nil, err
			}
			return s, e.checkValue(s)
		}
		return nil, failure(Unsupported, "unknown JSON function %s", name)
	}}, nil
}
