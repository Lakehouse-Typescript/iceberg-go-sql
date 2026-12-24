package icebergsql

import (
	"io"
	"strings"
)

func queryReferences(q *query, name string) bool {
	if q == nil {
		return false
	}
	var expr func(*expression) bool
	var relationRef func(*relation) bool
	expr = func(x *expression) bool {
		if x == nil {
			return false
		}
		if queryReferences(x.query, name) {
			return true
		}
		for _, a := range x.args {
			if expr(a) {
				return true
			}
		}
		if expr(x.filter) {
			return true
		}
		if x.window != nil {
			for _, a := range x.window.partition {
				if expr(a) {
					return true
				}
			}
			for _, a := range x.window.order {
				if expr(a.expr) {
					return true
				}
			}
		}
		return false
	}
	relationRef = func(r *relation) bool {
		if r == nil {
			return false
		}
		if len(r.name) == 1 && equalName(r.name[0], name) {
			return true
		}
		if queryReferences(r.subquery, name) || relationRef(r.left) || relationRef(r.right) || expr(r.on) {
			return true
		}
		if r.generator != nil {
			for _, a := range r.generator.args {
				if expr(a) {
					return true
				}
			}
		}
		return false
	}
	for _, c := range q.ctes {
		if queryReferences(c.query, name) {
			return true
		}
		if equalName(c.name, name) {
			return false
		}
	}
	for _, o := range q.order {
		if expr(o.expr) {
			return true
		}
	}
	if expr(q.limit) || expr(q.offset) {
		return true
	}
	switch b := q.body.(type) {
	case *query:
		return queryReferences(b, name)
	case *setOperation:
		return queryReferences(b.left, name) || queryReferences(b.right, name)
	case *valuesCore:
		for _, row := range b.rows {
			for _, x := range row {
				if expr(x) {
					return true
				}
			}
		}
	case *selectCore:
		if relationRef(b.from) || expr(b.where) || expr(b.having) {
			return true
		}
		for _, i := range b.items {
			if expr(i.expr) {
				return true
			}
		}
		for _, x := range b.group {
			if expr(x) {
				return true
			}
		}
		for _, set := range b.groupSets {
			for _, x := range set {
				if expr(x) {
					return true
				}
			}
		}
	}
	return false
}

type recursiveSource struct{ name string }

func (p *planner) recursivePlan(c commonTable, outer *scope, ctes map[string]*plan) (*plan, error) {
	set, ok := c.query.body.(*setOperation)
	if !ok || set.op != "UNION" || len(c.query.ctes) != 0 || len(c.query.order) != 0 || c.query.limit != nil || c.query.offset != nil {
		return nil, failure(InvalidArgument, "recursive CTE %s requires an anchor UNION a recursive term", c.name)
	}
	if queryReferences(set.left, c.name) || !queryReferences(set.right, c.name) {
		return nil, failure(InvalidArgument, "recursive CTE %s must reference itself only in the recursive term", c.name)
	}
	anchor, err := p.planQuery(set.left, outer, ctes)
	if err != nil {
		return nil, err
	}
	fields := append([]field(nil), anchor.fields...)
	if len(c.columns) != 0 {
		if len(c.columns) != len(fields) {
			return nil, failure(InvalidArgument, "recursive CTE %s column count differs", c.name)
		}
		for i := range fields {
			fields[i].Name = c.columns[i]
		}
	}
	src := &recursiveSource{name: c.name}
	previous := &plan{fields: fields, label: "PreviousIteration", detail: c.name, open: func(e *execution) (RowIterator, error) {
		rows, ok := e.recursive[src]
		if !ok {
			return nil, failure(InvalidOperation, "recursive source %s is unavailable", src.name)
		}
		return &sliceRows{ctx: e.ctx, rows: rows}, nil
	}}
	local := make(map[string]*plan, len(ctes)+1)
	for k, v := range ctes {
		local[k] = v
	}
	local[strings.ToLower(c.name)] = previous
	step, err := p.planQuery(set.right, outer, local)
	if err != nil {
		return nil, err
	}
	if len(step.fields) != len(fields) {
		return nil, failure(InvalidArgument, "recursive CTE %s column count differs", c.name)
	}
	types := make([]Type, len(fields))
	for i, f := range fields {
		types[i] = f.Type
		if f.Type.String() != step.fields[i].Type.String() {
			return nil, failure(InvalidArgument, "recursive CTE %s column %d has types %s and %s", c.name, i+1, f.Type, step.fields[i].Type)
		}
	}
	anchor, step = castPlan(anchor, types), castPlan(step, types)
	return &plan{fields: fields, label: "RecursiveCTE", detail: c.name, children: []*plan{anchor, step}, open: func(e *execution) (RowIterator, error) {
		it, err := anchor.run(e)
		if err != nil {
			return nil, err
		}
		r := &recursiveRows{env: e, source: src, step: step, input: it, level: 1, distinct: !set.all, maxLevel: c.maxRecursionLevel,
			currentLease: e.lease(), seenLease: e.lease()}
		if r.distinct {
			r.seen = make(map[string]struct{})
		}
		return r, nil
	}}, nil
}

type recursiveRows struct {
	env                                    *execution
	source                                 *recursiveSource
	step                                   *plan
	input                                  RowIterator
	level, total                           int64
	maxLevel                               *int64
	current                                []Row
	currentLease, previousLease, seenLease *memoryLease
	distinct                               bool
	seen                                   map[string]struct{}
	closed                                 bool
}

func (r *recursiveRows) Next() (Row, error) {
	if r.closed {
		return nil, io.EOF
	}
	for {
		if err := r.env.ctx.Err(); err != nil {
			return nil, closeOnError(r, err)
		}
		row, err := r.input.Next()
		if isEOF(err) {
			err = r.input.Close()
			r.input = nil
			if err != nil {
				return nil, closeOnError(r, err)
			}
			if len(r.current) == 0 {
				if err := r.Close(); err != nil {
					return nil, err
				}
				return nil, io.EOF
			}
			r.previousLease.close()
			r.previousLease, r.currentLease = r.currentLease, r.env.lease()
			previous := r.current
			r.current = nil
			r.level++
			e := *r.env
			e.recursive = make(map[*recursiveSource][]Row, len(r.env.recursive)+1)
			for k, v := range r.env.recursive {
				e.recursive[k] = v
			}
			e.recursive[r.source] = previous
			r.input, err = r.step.run(&e)
			if err != nil {
				return nil, closeOnError(r, err)
			}
			continue
		}
		if err != nil {
			return nil, closeOnError(r, err)
		}
		if r.maxLevel != nil && r.level > *r.maxLevel {
			return nil, closeOnError(r, &LimitError{Name: "recursion levels", Limit: *r.maxLevel, Actual: r.level})
		}
		if r.distinct {
			key := valueKey(row)
			if _, ok := r.seen[key]; ok {
				continue
			}
			if err := r.seenLease.add(int64(len(key)) + 32); err != nil {
				return nil, closeOnError(r, err)
			}
			r.seen[key] = struct{}{}
		}
		if r.env.budget != nil {
			l := r.env.budget.limits
			if err := checkLimit("recursion levels", l.MaxRecursionLevels, r.level); err != nil {
				return nil, closeOnError(r, err)
			}
			if err := checkLimit("recursion rows", l.MaxRecursionRows, r.total+1); err != nil {
				return nil, closeOnError(r, err)
			}
		}
		if err := r.currentLease.add(estimateRow(row)); err != nil {
			return nil, closeOnError(r, err)
		}
		r.total++
		r.current = append(r.current, copyRow(row))
		return row, nil
	}
}
func (r *recursiveRows) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	var err error
	if r.input != nil {
		err = r.input.Close()
	}
	r.currentLease.close()
	r.previousLease.close()
	r.seenLease.close()
	return err
}
