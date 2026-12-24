package icebergsql

import (
	"strings"
)

func (p *planner) execute(stmt statement, e *execution) (*ExecResult, error) {
	switch s := stmt.(type) {
	case *useStatement:
		return p.useNamespace(s, e)
	case *insertStatement:
		return p.insertRows(s, e)
	case *updateStatement:
		return p.updateRows(s, e)
	case *deleteStatement:
		return p.deleteRows(s, e)
	case *mergeStatement:
		return p.mergeRows(s, e)
	case *ddlStatement:
		return p.executeDDL(s, e)
	case *callStatement:
		if _, err := p.callProcedure(s, e); err != nil {
			return nil, err
		}
		return &ExecResult{Operation: "call"}, nil
	case *query:
		return nil, failure(InvalidOperation, "use Query or Stream for SELECT")
	}
	return nil, failure(Unsupported, "unsupported statement")
}

func (p *planner) writable(name []string) (WritableTable, Table, error) {
	t, err := p.resolve(name, nil)
	if err != nil {
		return nil, nil, err
	}
	w, ok := t.source.(WritableTable)
	if !ok {
		return nil, nil, failure(InvalidOperation, "table %s is read only", qualifiedName(name))
	}
	return w, t.snapshot, nil
}

func targetColumns(cols []Column, names []string, width int) ([]int, error) {
	if names == nil {
		if width != len(cols) {
			return nil, failure(InvalidArgument, "write has %d values for %d columns", width, len(cols))
		}
		out := make([]int, width)
		for i := range out {
			out[i] = i
		}
		return out, nil
	}
	if len(names) != width {
		return nil, failure(InvalidArgument, "write has %d values for %d target columns", width, len(names))
	}
	out := make([]int, len(names))
	seen := make(map[int]bool)
	for i, n := range names {
		index := -1
		for j, c := range cols {
			if equalName(c.Name, n) {
				index = j
				break
			}
		}
		if index < 0 {
			return nil, failure(UnknownColumn, "column %s not found", n)
		}
		if seen[index] {
			return nil, failure(InvalidArgument, "duplicate target column %s", n)
		}
		seen[index] = true
		out[i] = index
	}
	return out, nil
}

func alignRow(cols []Column, indices []int, values Row) (Row, error) {
	if len(indices) != len(values) {
		return nil, failure(InvalidArgument, "write row width differs from target")
	}
	row := make(Row, len(cols))
	for i, c := range cols {
		if c.HasDefault {
			row[i] = copyValue(c.Default)
		}
	}
	for i, j := range indices {
		row[j] = values[i]
	}
	out, err := validateRows(cols, []Row{row})
	if err != nil {
		return nil, err
	}
	return out[0], nil
}

func (p *planner) insertRows(s *insertStatement, e *execution) (*ExecResult, error) {
	w, snapshot, err := p.writable(s.target)
	if err != nil {
		return nil, err
	}
	cols := snapshot.Columns()
	query, err := insertDefaults(s.source, cols, s.columns)
	if err != nil {
		return nil, err
	}
	src, err := p.planQuery(query, nil, nil)
	if err != nil {
		return nil, err
	}
	indices, err := targetColumns(cols, s.columns, len(src.fields))
	if err != nil {
		return nil, err
	}
	it, err := src.run(e)
	if err != nil {
		return nil, err
	}
	closer := &rowCloser{rows: it}
	defer func() { _ = closer.Close() }()
	mode, op := AppendRows, "insert"
	if s.overwrite {
		mode, op = ReplaceRows, "overwrite"
		if p.overwriteMode == DynamicPartitionOverwrite {
			mode = ReplacePartitions
		}
	}
	if err := e.ctx.Err(); err != nil {
		return nil, err
	}
	first, err := it.Next()
	if isEOF(err) {
		if err := closer.Close(); err != nil {
			return nil, err
		}
		if mode == ReplaceRows {
			if err := w.Apply(e.ctx, snapshot, TableChange{Mode: mode}); err != nil {
				return nil, err
			}
		}
		return &ExecResult{Operation: op}, nil
	}
	if err != nil {
		return nil, err
	}
	first = copyRow(first)
	produce := func(emit func(Row) error, _ bool) (int64, error) {
		var count int64
		row := first
		for {
			if err := e.ctx.Err(); err != nil {
				return count, err
			}
			n, err := alignRow(cols, indices, row)
			if err != nil {
				return count, err
			}
			if err := emit(n); err != nil {
				return count, err
			}
			count++
			row, err = it.Next()
			if isEOF(err) {
				return count, closer.Close()
			}
			if err != nil {
				return count, err
			}
		}
	}
	count, err := applyProducedRows(e, w, snapshot, mode, nil, mode == ReplaceRows, produce)
	if err != nil {
		return nil, err
	}
	return &ExecResult{Operation: op, RowsAffected: count}, nil
}

type boundAssignment struct {
	index int
	path  []int
	value boundExpr
	typ   Type
}

func bindAssignments(p *planner, as []assignment, cols []Column, qualifier *scope, b bindContext) ([]boundAssignment, error) {
	out := make([]boundAssignment, len(as))
	seen := make(map[string]bool)
	for i, a := range as {
		path := a.column
		if len(path) > 1 {
			for n := len(path) - 1; n >= 1; n-- {
				matched := false
				for _, f := range qualifier.fields {
					if f.hasQualifier(path[:n]) {
						matched = true
						break
					}
				}
				if matched {
					path = path[n:]
					break
				}
			}
		}
		index := -1
		for j, c := range cols {
			if equalName(c.Name, path[0]) {
				index = j
				break
			}
		}
		if index < 0 {
			return nil, failure(UnknownColumn, "target column %s not found", path[0])
		}
		key := strings.ToLower(strings.Join(path, "."))
		for old := range seen {
			if old == key || strings.HasPrefix(old, key+".") || strings.HasPrefix(key, old+".") {
				return nil, failure(InvalidArgument, "conflicting assignment to %s", key)
			}
		}
		seen[key] = true
		col := cols[index]
		typ := col.Type
		var nested []int
		for _, part := range path[1:] {
			if typ.Kind != StructKind {
				return nil, failure(InvalidArgument, "%s is not a struct", part)
			}
			j := -1
			for k, f := range typ.Fields {
				if equalName(f.Name, part) {
					j = k
					break
				}
			}
			if j < 0 {
				return nil, failure(UnknownColumn, "field %s not found", part)
			}
			nested = append(nested, j)
			col = typ.Fields[j]
			typ = col.Type
		}
		value := a.value
		if isDefaultExpression(value) {
			value = defaultExpression(col)
		}
		v, err := p.bind(value, b)
		if err != nil {
			return nil, err
		}
		out[i] = boundAssignment{index, nested, v, typ}
	}
	return out, nil
}
func applyAssignments(e *execution, row, environment Row, as []boundAssignment, cols []Column) (Row, error) {
	out := copyRow(row)
	for _, a := range as {
		v, err := a.value.eval(e, environment)
		if err != nil {
			return nil, err
		}
		v, err = castValue(v, a.typ)
		if err != nil {
			return nil, err
		}
		if len(a.path) == 0 {
			out[a.index] = v
		} else {
			if err := setStructField(out[a.index], a.path, v); err != nil {
				return nil, err
			}
		}
	}
	for i, c := range cols {
		if out[i] == nil && !c.Nullable {
			return nil, failure(InvalidArgument, "column %s is required", c.Name)
		}
	}
	return out, nil
}
func setStructField(v any, path []int, value any) error {
	var fields []any
	switch x := v.(type) {
	case StructValue:
		fields = []any(x)
	case []any:
		fields = x
	case nil:
		return failure(InvalidArgument, "cannot update a field of a null struct")
	default:
		return failure(InvalidArgument, "invalid struct value %T", v)
	}
	if len(path) == 0 || path[0] >= len(fields) {
		return failure(InvalidArgument, "invalid struct field")
	}
	if len(path) == 1 {
		fields[path[0]] = value
		return nil
	}
	return setStructField(fields[path[0]], path[1:], value)
}

func (p *planner) mutationTarget(r *relation, e *execution) (WritableTable, Table, *plan, bindContext, *scope, error) {
	w, s, err := p.writable(r.name)
	if err != nil {
		return nil, nil, nil, bindContext{}, nil, err
	}
	plan, err := p.planRelation(r, nil, nil)
	if err != nil {
		return nil, nil, nil, bindContext{}, nil, err
	}
	sc := &scope{fields: plan.fields}
	return w, s, plan, bindContext{scope: sc}, sc, nil
}
func (p *planner) updateRows(s *updateStatement, e *execution) (*ExecResult, error) {
	w, snapshot, input, b, sc, err := p.mutationTarget(s.target, e)
	if err != nil {
		return nil, err
	}
	cols := snapshot.Columns()
	as, err := bindAssignments(p, s.assignments, cols, sc, b)
	if err != nil {
		return nil, err
	}
	var pred *boundExpr
	if s.where != nil {
		x, err := p.bind(s.where, b)
		if err != nil {
			return nil, err
		}
		if err = requireBoolean(x.typ); err != nil {
			return nil, err
		}
		pred = &x
	}
	filter := p.filteredMutation(w, input, s.where)
	transform := func(row Row) (Row, bool, error) {
		if pred != nil {
			v, err := pred.eval(e, row)
			if err != nil || v != true {
				return row, false, err
			}
		}
		updated, err := applyAssignments(e, row, row, as, cols)
		return updated, true, err
	}
	changed, err := applyTargetMutation(e, w, snapshot, input, filter, transform, nil)
	if err != nil {
		return nil, err
	}
	return &ExecResult{Operation: "update", RowsAffected: changed}, nil
}
func (p *planner) deleteRows(s *deleteStatement, e *execution) (*ExecResult, error) {
	w, snapshot, input, b, _, err := p.mutationTarget(s.target, e)
	if err != nil {
		return nil, err
	}
	var pred *boundExpr
	if s.where != nil {
		x, err := p.bind(s.where, b)
		if err != nil {
			return nil, err
		}
		if err = requireBoolean(x.typ); err != nil {
			return nil, err
		}
		pred = &x
	}
	filter := p.filteredMutation(w, input, s.where)
	transform := func(row Row) (Row, bool, error) {
		if pred != nil {
			v, err := pred.eval(e, row)
			if err != nil || v != true {
				return row, false, err
			}
		}
		return nil, true, nil
	}
	changed, err := applyTargetMutation(e, w, snapshot, input, filter, transform, nil)
	if err != nil {
		return nil, err
	}
	return &ExecResult{Operation: "delete", RowsAffected: changed}, nil
}

type boundMergeAction struct {
	match, action string
	condition     *boundExpr
	assignments   []boundAssignment
	indices       []int
	values        []boundExpr
}

func (p *planner) mergeRows(s *mergeStatement, e *execution) (*ExecResult, error) {
	w, snapshot, target, _, _, err := p.mutationTarget(s.target, e)
	if err != nil {
		return nil, err
	}
	source, err := p.planRelation(s.source, nil, nil)
	if err != nil {
		return nil, err
	}
	cols := snapshot.Columns()
	lw, rw := len(target.fields), len(source.fields)
	fields := append(append([]field(nil), target.fields...), source.fields...)
	sc := &scope{fields: fields}
	b := bindContext{scope: sc}
	on, err := p.bind(s.on, b)
	if err != nil {
		return nil, err
	}
	if err := requireBoolean(on.typ); err != nil {
		return nil, err
	}
	keys := extractJoinKeys(s.on, sc, lw)
	actions := make([]boundMergeAction, len(s.actions))
	for i, a := range s.actions {
		z := boundMergeAction{match: a.match, action: a.action}
		if a.match == "matched" && a.action == "insert" || a.match == "target" && a.action != "insert" || a.match == "source" && a.action == "insert" {
			return nil, failure(InvalidArgument, "invalid MERGE action %s for %s", a.action, a.match)
		}
		if a.condition != nil {
			x, err := p.bind(a.condition, b)
			if err != nil {
				return nil, err
			}
			if err = requireBoolean(x.typ); err != nil {
				return nil, err
			}
			z.condition = &x
		}
		if a.action == "update" {
			if a.star {
				for _, c := range cols {
					z.assignments = append(z.assignments, boundAssignment{index: len(z.assignments), typ: c.Type})
					idx, ok := localColumn(source.fields, []string{c.Name})
					if !ok {
						return nil, failure(UnknownColumn, "source column %s not found", c.Name)
					}
					z.assignments[len(z.assignments)-1].value = slot(lw+idx, source.fields[idx].Type)
				}
			} else {
				z.assignments, err = bindAssignments(p, a.assignments, cols, &scope{fields: target.fields}, b)
				if err != nil {
					return nil, err
				}
			}
		}
		if a.action == "insert" {
			if a.star {
				z.indices, err = targetColumns(cols, nil, rw)
				if err != nil {
					return nil, err
				}
				for j, f := range source.fields {
					z.values = append(z.values, slot(lw+j, f.Type))
				}
			} else {
				z.indices, err = targetColumns(cols, a.columns, len(a.values))
				if err != nil {
					return nil, err
				}
				for j, value := range a.values {
					if isDefaultExpression(value) {
						value = defaultExpression(cols[z.indices[j]])
					}
					bound, err := p.bind(value, b)
					if err != nil {
						return nil, err
					}
					z.values = append(z.values, bound)
				}
			}
		}
		actions[i] = z
	}
	sit, err := source.run(e)
	if err != nil {
		return nil, err
	}
	sources, err := loadMergeSource(sit, e, keys)
	if err != nil {
		return nil, err
	}
	defer func() { _ = sources.Close() }()
	choose := func(kind string, env Row) (*boundMergeAction, error) {
		for i := range actions {
			a := &actions[i]
			if a.match != kind {
				continue
			}
			if a.condition != nil {
				v, err := a.condition.eval(e, env)
				if err != nil {
					return nil, err
				}
				if v != true {
					continue
				}
			}
			return a, nil
		}
		return nil, nil
	}
	apply := func(a *boundMergeAction, target, env Row) (Row, bool, error) {
		if a == nil {
			return copyRow(target), false, nil
		}
		switch a.action {
		case "delete":
			return nil, true, nil
		case "update":
			r, err := applyAssignments(e, target, env, a.assignments, cols)
			return r, true, err
		case "insert":
			vals := make(Row, len(a.values))
			for i, x := range a.values {
				v, err := x.eval(e, env)
				if err != nil {
					return nil, false, err
				}
				vals[i] = v
			}
			r, err := alignRow(cols, a.indices, vals)
			return r, true, err
		}
		return nil, false, failure(InvalidOperation, "unknown MERGE action")
	}
	transform := func(tr Row) (Row, bool, error) {
		found, modified := false, false
		var result Row
		err := sources.candidates(tr, func(sr Row) (bool, error) {
			if err := e.ctx.Err(); err != nil {
				return false, err
			}
			env := append(append(Row(nil), tr...), sr...)
			v, err := on.eval(e, env)
			if err != nil {
				return false, err
			}
			if v != true {
				return false, nil
			}
			found = true
			a, err := choose("matched", env)
			if err != nil {
				return false, err
			}
			if a == nil {
				return true, nil
			}
			if modified {
				return false, failure(InvalidOperation, "multiple source rows matched a target row")
			}
			result, modified, err = apply(a, tr, env)
			if err != nil {
				return false, err
			}
			return true, nil
		})
		if err != nil {
			return nil, false, err
		}
		if !found {
			env := append(append(Row(nil), tr...), make(Row, rw)...)
			a, err := choose("source", env)
			if err != nil {
				return nil, false, err
			}
			result, modified, err = apply(a, tr, env)
			if err != nil {
				return nil, false, err
			}
		}
		if !modified {
			result = tr
		}
		return result, modified, nil
	}
	finish := func(emit func(Row) error) (int64, error) {
		var changed int64
		err := sources.unmatched(func(sr Row) error {
			if err := e.ctx.Err(); err != nil {
				return err
			}
			env := append(make(Row, lw), sr...)
			a, err := choose("target", env)
			if err != nil {
				return err
			}
			if a == nil {
				return nil
			}
			r, modified, err := apply(a, nil, env)
			if err != nil {
				return err
			}
			if modified {
				changed++
			}
			if emit != nil && r != nil {
				if err := emit(r); err != nil {
					return err
				}
			}
			return nil
		})
		return changed, err
	}
	changed, err := applyTargetMutation(e, w, snapshot, target, nil, transform, finish)
	if err != nil {
		return nil, err
	}
	return &ExecResult{Operation: "merge", RowsAffected: changed}, nil
}
