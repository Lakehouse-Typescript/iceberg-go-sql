package icebergsql

type generatorLayout struct {
	kind       string
	typ        Type
	width      int
	ordinality bool
	outer      bool
}

func generatorFields(g *generatorSpec, typ Type) ([]field, generatorLayout, error) {
	l := generatorLayout{kind: g.name, typ: typ, ordinality: g.ordinality, outer: g.outer}
	var cols []Column
	switch g.name {
	case "UNNEST", "EXPLODE", "POSEXPLODE", "INLINE":
	default:
		return nil, l, failure(Unsupported, "generator %s is unsupported", g.name)
	}
	if g.name == "POSEXPLODE" {
		cols = append(cols, Column{Name: "pos", Type: Type{Kind: IntKind}, Nullable: g.outer})
	}
	switch typ.Kind {
	case ArrayKind:
		if typ.Element == nil {
			return nil, l, failure(InvalidArgument, "array element type is missing")
		}
		if g.name == "INLINE" {
			if typ.Element.Kind != StructKind {
				return nil, l, failure(InvalidArgument, "INLINE requires an array of structs")
			}
			cols = append(cols, typ.Element.Fields...)
			for i := range cols {
				cols[i].Nullable = true
			}
		} else {
			name := "col"
			if g.name == "UNNEST" {
				name = "element"
			}
			cols = append(cols, Column{Name: name, Type: *typ.Element, Nullable: true})
		}
	case MapKind:
		if typ.Key == nil || typ.Value == nil || g.name == "INLINE" {
			return nil, l, failure(InvalidArgument, "%s requires a compatible collection", g.name)
		}
		cols = append(cols, Column{Name: "key", Type: *typ.Key, Nullable: g.outer}, Column{Name: "value", Type: *typ.Value, Nullable: true})
	default:
		return nil, l, failure(InvalidArgument, "%s requires an array or map, got %s", g.name, typ)
	}
	if g.ordinality {
		cols = append(cols, Column{Name: "ordinality", Type: Type{Kind: LongKind}, Nullable: g.outer})
	}
	l.width = len(cols)
	return fieldsOf(cols, nil), l, nil
}

func (p *planner) generatorPlan(input *plan, rel *relation, on *expression, outer *scope, ctes map[string]*plan) (*plan, error) {
	if rel == nil || rel.generator == nil {
		return nil, failure(InvalidOperation, "missing lateral generator")
	}
	g := rel.generator
	if len(g.args) != 1 {
		return nil, failure(InvalidArgument, "%s expects one argument", g.name)
	}
	b := bindContext{scope: &scope{fields: input.fields, parent: outer}, ctes: ctes}
	x, err := p.bind(g.args[0], b)
	if err != nil {
		return nil, err
	}
	generated, layout, err := generatorFields(g, x.typ)
	if err != nil {
		return nil, err
	}
	if len(rel.columns) > len(generated) {
		return nil, failure(InvalidArgument, "too many generator column aliases")
	}
	for i := range generated {
		if rel.alias != "" {
			generated[i].qualifier = []string{rel.alias}
		}
		if i < len(rel.columns) {
			generated[i].Name = rel.columns[i]
		}
	}
	fields := append(append([]field(nil), input.fields...), generated...)
	var condition *boundExpr
	if on != nil {
		v, err := p.bind(on, bindContext{scope: &scope{fields: fields, parent: outer}, ctes: ctes})
		if err != nil {
			return nil, err
		}
		if err = requireBoolean(v.typ); err != nil {
			return nil, err
		}
		condition = &v
	}
	return &plan{fields: fields, label: "Generate", detail: g.name, children: []*plan{input}, open: func(e *execution) (RowIterator, error) {
		it, err := input.run(e)
		if err != nil {
			return nil, err
		}
		return &generatorRows{input: it, env: e, expr: x, layout: layout, condition: condition}, nil
	}}, nil
}

type generatorRows struct {
	input      RowIterator
	env        *execution
	expr       boundExpr
	layout     generatorLayout
	condition  *boundExpr
	row        Row
	value      any
	pos, count int
	matched    bool
}

func (r *generatorRows) generated(i int) (Row, error) {
	out := make(Row, 0, r.layout.width)
	if r.layout.kind == "POSEXPLODE" {
		out = append(out, int64(i))
	}
	switch v := r.value.(type) {
	case []any:
		if r.layout.kind == "INLINE" {
			if v[i] == nil {
				out = append(out, make(Row, len(r.layout.typ.Element.Fields))...)
			} else if fields, ok := v[i].(StructValue); ok {
				out = append(out, fields...)
			} else {
				return nil, failure(InvalidArgument, "invalid struct value %T", v[i])
			}
		} else {
			out = append(out, v[i])
		}
	case MapValue:
		out = append(out, v[i].Key, v[i].Value)
	default:
		return nil, failure(InvalidArgument, "invalid generator value %T", r.value)
	}
	if r.layout.ordinality {
		out = append(out, int64(i+1))
	}
	return out, nil
}

func (r *generatorRows) Next() (Row, error) {
	for {
		if err := r.env.ctx.Err(); err != nil {
			return nil, err
		}
		for r.row != nil && r.pos < r.count {
			part, err := r.generated(r.pos)
			if err != nil {
				return nil, err
			}
			r.pos++
			out := append(append(make(Row, 0, len(r.row)+len(part)), r.row...), part...)
			if r.condition != nil {
				v, err := r.condition.eval(r.env, out)
				if err != nil {
					return nil, err
				}
				if v != true {
					continue
				}
			}
			r.matched = true
			return out, nil
		}
		if r.row != nil && r.layout.outer && !r.matched {
			out := append(append(make(Row, 0, len(r.row)+r.layout.width), r.row...), make(Row, r.layout.width)...)
			r.row = nil
			return out, nil
		}
		row, err := r.input.Next()
		if err != nil {
			return nil, err
		}
		v, err := r.expr.eval(r.env, row)
		if err != nil {
			return nil, err
		}
		r.row = append(make(Row, 0, len(row)), row...)
		r.value, r.pos, r.count, r.matched = v, 0, 0, false
		switch a := v.(type) {
		case nil:
		case []any:
			r.count = len(a)
		case MapValue:
			r.count = len(a)
		default:
			return nil, failure(InvalidArgument, "invalid generator value %T", v)
		}
	}
}
func (r *generatorRows) Close() error { return r.input.Close() }

func expandGenerators(s *selectCore) (*selectCore, error) {
	copy := *s
	copy.items = append([]selectItem(nil), s.items...)
	found := false
	for i, item := range s.items {
		x := item.expr
		if x.kind != "call" || (x.name != "EXPLODE" && x.name != "POSEXPLODE" && x.name != "INLINE") {
			if len(item.aliases) > 0 {
				return nil, failure(InvalidArgument, "multiple aliases require a generator")
			}
			continue
		}
		if found {
			return nil, failure(InvalidArgument, "only one generator is allowed in a SELECT list")
		}
		if len(x.args) != 1 || x.window != nil || x.distinct || x.filter != nil {
			return nil, failure(InvalidArgument, "invalid generator expression")
		}
		found = true
		name := "_generated"
		cols := append([]string(nil), item.aliases...)
		if item.alias != "" {
			cols = []string{item.alias}
		}
		right := &relation{alias: name, columns: cols, generator: &generatorSpec{name: x.name, args: x.args}}
		copy.from = &relation{left: copy.from, right: right, join: "lateral"}
		copy.items[i] = selectItem{expr: &expression{kind: "star", path: []string{name}}}
	}
	return &copy, nil
}
