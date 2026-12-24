package icebergsql

import (
	"fmt"
	"sort"
	"strings"
)

func (p *planner) planSelect(s *selectCore, order []sortItem, outer *scope, ctes map[string]*plan) (*plan, error) {
	var err error
	s, err = expandGenerators(s)
	if err != nil {
		return nil, err
	}
	input, err := p.planRelation(s.from, outer, ctes)
	if err != nil {
		return nil, err
	}
	if input.scan != nil && s.from != nil && s.from.join == "" && s.from.subquery == nil {
		optimizeScan(input, s, order, p.params)
	}
	original := &scope{fields: input.fields, parent: outer}
	b := bindContext{scope: original, ctes: ctes}
	if s.where != nil {
		pred, err := p.bind(s.where, b)
		if err != nil {
			return nil, err
		}
		if err := requireBoolean(pred.typ); err != nil {
			return nil, err
		}
		input = filterPlan(input, pred)
	}
	items, err := expandSelect(s.items, input.fields)
	if err != nil {
		return nil, err
	}
	order, err = resolveSelectOrder(order, items)
	if err != nil {
		return nil, err
	}
	group := make([]*expression, len(s.group))
	for i, x := range s.group {
		group[i] = x
		if x.kind == "literal" && x.typ.Kind == IntKind {
			n, err := valueAs[int64](x.value)
			if err != nil {
				return nil, err
			}
			if n < 1 || n > int64(len(items)) {
				return nil, failure(InvalidArgument, "GROUP BY position %d is out of range", n)
			}
			group[i] = items[n-1].expr
		} else if x.kind == "column" && len(x.path) == 1 {
			for _, item := range items {
				if item.alias != "" && equalName(item.alias, x.path[0]) {
					group[i] = item.expr
					break
				}
			}
		}
	}
	targets := make([]*expression, 0, len(items)+len(order)+1)
	for _, i := range items {
		targets = append(targets, i.expr)
	}
	for _, i := range order {
		targets = append(targets, i.expr)
	}
	if s.having != nil {
		targets = append(targets, s.having)
	}
	if len(group) > 0 || len(s.groupSets) > 0 || s.having != nil || hasAggregate(targets) {
		input, b, err = p.groupPlan(input, group, s.groupSets, targets, b)
		if err != nil {
			return nil, err
		}
		if s.having != nil {
			h, err := p.bind(s.having, b)
			if err != nil {
				return nil, err
			}
			if err = requireBoolean(h.typ); err != nil {
				return nil, err
			}
			input = filterPlan(input, h)
		}
	}
	input, b, err = p.windowPlan(input, targets, b)
	if err != nil {
		return nil, err
	}
	bounds := make([]boundExpr, len(items))
	fields := make([]field, len(items))
	for i, item := range items {
		bounds[i], err = p.bind(item.expr, b)
		if err != nil {
			return nil, err
		}
		name := item.alias
		if name == "" {
			name = expressionName(item.expr)
		}
		fields[i] = field{Column: Column{Name: name, Type: bounds[i].typ, Nullable: true}}
	}
	if s.distinct {
		input = distinctPlan(projectPlan(input, fields, bounds))
		if len(order) > 0 {
			orders := make([]boundSort, len(order))
			for i, o := range order {
				index := -1
				for j, item := range items {
					if o.expr == item.expr || expressionKey(o.expr) == expressionKey(item.expr) {
						index = j
						break
					}
				}
				if index < 0 {
					return nil, failure(InvalidArgument, "ORDER BY expression must appear in SELECT DISTINCT")
				}
				first := !o.desc
				if o.nullsFirst != nil {
					first = *o.nullsFirst
				}
				orders[i] = boundSort{slot(index, fields[index].Type), o.desc, first}
			}
			input = sortPlan(input, orders)
		}
		return input, nil
	}
	if len(order) > 0 {
		orders, err := p.bindSort(order, b)
		if err != nil {
			return nil, err
		}
		input = sortPlan(input, orders)
	}
	return projectPlan(input, fields, bounds), nil
}

func expandSelect(items []selectItem, fields []field) ([]selectItem, error) {
	var out []selectItem
	for _, item := range items {
		if item.expr.kind != "star" {
			out = append(out, item)
			continue
		}
		if item.alias != "" {
			return nil, failure(InvalidArgument, "star cannot have an alias")
		}
		var indexes []int
		for i, f := range fields {
			if len(item.expr.path) == 0 && f.hidden {
				continue
			}
			if len(item.expr.path) > 0 && !f.hasQualifier(item.expr.path) {
				continue
			}
			indexes = append(indexes, i)
		}
		if len(item.expr.path) > 0 {
			sort.SliceStable(indexes, func(i, j int) bool { return fields[indexes[i]].ordinal < fields[indexes[j]].ordinal })
		}
		for _, i := range indexes {
			f := fields[i]
			out = append(out, selectItem{expr: &expression{kind: "slot", value: i, typ: f.Type}, alias: f.Name})
		}
		if len(indexes) == 0 {
			return nil, failure(UnknownColumn, "star has no matching table")
		}
	}
	return out, nil
}

func resolveSelectOrder(order []sortItem, items []selectItem) ([]sortItem, error) {
	out := append([]sortItem(nil), order...)
	for i, o := range out {
		x := o.expr
		if x.kind == "literal" && x.typ.Kind == IntKind {
			n, err := valueAs[int64](x.value)
			if err != nil {
				return nil, err
			}
			if n < 1 || n > int64(len(items)) {
				return nil, failure(InvalidArgument, "ORDER BY position %d is out of range", n)
			}
			out[i].expr = items[n-1].expr
			continue
		}
		if x.kind == "column" && len(x.path) == 1 {
			match := -1
			for j, item := range items {
				if item.alias != "" && equalName(item.alias, x.path[0]) {
					if match >= 0 {
						return nil, failure(AmbiguousColumn, "ambiguous alias %s", x.path[0])
					}
					match = j
				}
			}
			if match >= 0 {
				out[i].expr = items[match].expr
			}
		}
	}
	return out, nil
}

func expressionName(x *expression) string {
	switch x.kind {
	case "column":
		return x.path[len(x.path)-1]
	case "call":
		return strings.ToLower(x.name) + "(" + joinExprNames(x.args) + ")"
	case "literal":
		return valueString(x.value)
	case "parameter":
		return fmt.Sprintf("$%v", x.value)
	case "binary":
		return "(" + expressionName(x.args[0]) + " " + x.name + " " + expressionName(x.args[1]) + ")"
	case "star":
		return "*"
	case "slot":
		if index, ok := x.value.(int); ok {
			return fmt.Sprintf("col%d", index+1)
		}
	case "cast":
		return "cast(" + expressionName(x.args[0]) + " as " + x.typ.String() + ")"
	}
	return x.kind
}
func joinExprNames(args []*expression) string {
	names := make([]string, len(args))
	for i, a := range args {
		names[i] = expressionName(a)
	}
	return strings.Join(names, ", ")
}

type distinctRows struct {
	input RowIterator
	seen  map[string]struct{}
	lease *memoryLease
}

func (r *distinctRows) Next() (Row, error) {
	for {
		row, err := r.input.Next()
		if err != nil {
			return nil, err
		}
		key := valueKey(row)
		if _, ok := r.seen[key]; ok {
			continue
		}
		if err := r.lease.add(int64(len(key)) + 32); err != nil {
			return nil, err
		}
		r.seen[key] = struct{}{}
		return row, nil
	}
}
func (r *distinctRows) Close() error {
	err := r.input.Close()
	r.lease.close()
	return err
}
func distinctPlan(input *plan) *plan {
	return &plan{fields: input.fields, label: "Distinct", children: []*plan{input}, open: func(e *execution) (RowIterator, error) {
		it, err := input.run(e)
		if err != nil {
			return nil, err
		}
		return &distinctRows{input: it, seen: make(map[string]struct{}), lease: e.lease()}, nil
	}}
}

type concatRows struct {
	left, right RowIterator
	onRight     bool
}

func (r *concatRows) Next() (Row, error) {
	if !r.onRight {
		row, err := r.left.Next()
		if !isEOF(err) {
			return row, err
		}
		r.onRight = true
	}
	return r.right.Next()
}
func (r *concatRows) Close() error {
	a := r.left.Close()
	b := r.right.Close()
	if a != nil {
		return a
	}
	return b
}

func castPlan(input *plan, types []Type) *plan {
	fields := append([]field(nil), input.fields...)
	for i := range fields {
		fields[i].Type = types[i]
	}
	return transformPlan(input, fields, func(_ *execution, r Row) (Row, bool, error) {
		out := make(Row, len(r))
		for i, v := range r {
			n, err := castValue(v, types[i])
			if err != nil {
				return nil, false, err
			}
			out[i] = n
		}
		return out, true, nil
	})
}

func (p *planner) planSet(s *setOperation, outer *scope, ctes map[string]*plan) (*plan, error) {
	left, err := p.planQuery(s.left, outer, ctes)
	if err != nil {
		return nil, err
	}
	right, err := p.planQuery(s.right, outer, ctes)
	if err != nil {
		return nil, err
	}
	if len(left.fields) != len(right.fields) {
		return nil, failure(InvalidArgument, "set inputs have different column counts")
	}
	types := make([]Type, len(left.fields))
	for i := range types {
		types[i], err = commonType(left.fields[i].Type, right.fields[i].Type)
		if err != nil {
			return nil, err
		}
	}
	left, right = castPlan(left, types), castPlan(right, types)
	if s.op == "UNION" {
		union := &plan{fields: left.fields, label: "UnionAll", children: []*plan{left, right}, open: func(e *execution) (RowIterator, error) {
			a, err := left.run(e)
			if err != nil {
				return nil, err
			}
			b, err := right.run(e)
			if err != nil {
				return nil, closeOnError(a, err)
			}
			return &concatRows{left: a, right: b}, nil
		}}
		if s.all {
			return union, nil
		}
		return distinctPlan(union), nil
	}
	return &plan{fields: left.fields, label: s.op, children: []*plan{left, right}, open: func(e *execution) (RowIterator, error) {
		r, err := right.run(e)
		if err != nil {
			return nil, err
		}
		counts := make(map[string]int)
		lease := e.lease()
		for {
			row, err := r.Next()
			if isEOF(err) {
				break
			}
			if err != nil {
				lease.close()
				return nil, closeOnError(r, err)
			}
			key := valueKey(row)
			if _, ok := counts[key]; !ok {
				if err := lease.add(int64(len(key)) + 32); err != nil {
					lease.close()
					return nil, closeOnError(r, err)
				}
			}
			counts[key]++
		}
		if err := r.Close(); err != nil {
			lease.close()
			return nil, err
		}
		l, err := left.run(e)
		if err != nil {
			lease.close()
			return nil, err
		}
		seen := make(map[string]bool)
		rows := &transformRows{input: l, env: e, fn: func(_ *execution, row Row) (Row, bool, error) {
			key := valueKey(row)
			if !s.all && seen[key] {
				return nil, false, nil
			}
			if !s.all {
				if err := lease.add(int64(len(key)) + 32); err != nil {
					return nil, false, err
				}
				seen[key] = true
			}
			n := counts[key]
			match := n > 0
			if s.all && match {
				counts[key]--
			}
			if s.op == "INTERSECT" {
				return row, match, nil
			}
			return row, !match, nil
		}}
		return &leasedRows{RowIterator: rows, lease: lease}, nil
	}}, nil
}
