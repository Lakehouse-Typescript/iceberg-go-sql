package icebergsql

import (
	"context"
	"strconv"
	"strings"
	"time"
)

type plan struct {
	fields   []field
	open     func(*execution) (RowIterator, error)
	scan     *scanNode
	label    string
	detail   string
	children []*plan
}
type scanNode struct {
	table   Table
	columns []int
	filter  *Predicate
}

type planner struct {
	ctx                        context.Context
	session                    *Session
	names                      *Session
	overwriteMode              PartitionOverwriteMode
	params                     []any
	paramTypes                 []Type
	now                        time.Time
	resolved                   map[string]resolvedTable
	viewCatalog, forbiddenView string
	viewNamespace              []string
	viewStack                  map[string]bool
	persistingView             bool
}
type resolvedTable struct {
	source   Table
	snapshot Table
}

func columnsOf(fields []field) []Column {
	out := make([]Column, len(fields))
	for i, f := range fields {
		out[i] = f.Column
	}
	return out
}

func fieldsOf(cols []Column, qualifier []string) []field {
	out := make([]field, len(cols))
	for i, c := range cols {
		out[i] = field{Column: c, qualifier: qualifier, ordinal: i}
	}
	return out
}

func scanPlan(t Table, qualifier []string) *plan {
	node := &scanNode{table: t}
	p := &plan{fields: fieldsOf(t.Columns(), qualifier), scan: node, label: "Scan", detail: qualifiedName(qualifier)}
	p.open = func(e *execution) (RowIterator, error) {
		it, err := node.table.Scan(e.ctx, ScanRequest{Columns: node.columns, Filter: node.filter})
		if err != nil {
			return nil, err
		}
		it = &scannedRows{RowIterator: it, budget: e.budget}
		if node.columns == nil {
			return it, nil
		}
		return &expandRows{input: it, columns: node.columns, width: len(p.fields)}, nil
	}
	return p
}

type expandRows struct {
	input   RowIterator
	columns []int
	width   int
}

func (r *expandRows) Next() (Row, error) {
	row, err := r.input.Next()
	if err != nil {
		return nil, err
	}
	if len(row) != len(r.columns) {
		return nil, failure(InvalidOperation, "table returned an invalid row width")
	}
	out := make(Row, r.width)
	for i, c := range r.columns {
		out[c] = row[i]
	}
	return out, nil
}
func (r *expandRows) Close() error { return r.input.Close() }

type transformRows struct {
	input RowIterator
	env   *execution
	fn    func(*execution, Row) (Row, bool, error)
}

func (r *transformRows) Next() (Row, error) {
	for {
		if err := r.env.ctx.Err(); err != nil {
			return nil, err
		}
		row, err := r.input.Next()
		if err != nil {
			return nil, err
		}
		out, keep, err := r.fn(r.env, row)
		if err != nil {
			return nil, err
		}
		if keep {
			return out, nil
		}
	}
}
func (r *transformRows) Close() error { return r.input.Close() }

func transformPlan(input *plan, fields []field, fn func(*execution, Row) (Row, bool, error)) *plan {
	return &plan{fields: fields, label: "Transform", children: []*plan{input}, open: func(e *execution) (RowIterator, error) {
		it, err := input.run(e)
		if err != nil {
			return nil, err
		}
		return &transformRows{input: it, env: e, fn: fn}, nil
	}}
}
func filterPlan(input *plan, pred boundExpr) *plan {
	p := transformPlan(input, input.fields, func(e *execution, r Row) (Row, bool, error) {
		v, err := pred.eval(e, r)
		return r, v == true, err
	})
	p.label = "Filter"
	return p
}
func projectPlan(input *plan, fields []field, exprs []boundExpr) *plan {
	p := transformPlan(input, fields, func(e *execution, r Row) (Row, bool, error) {
		out := make(Row, len(exprs))
		for i, x := range exprs {
			v, err := x.eval(e, r)
			if err != nil {
				return nil, false, err
			}
			out[i] = v
		}
		return out, true, nil
	})
	p.label = "Project"
	return p
}
func constantPlan(rows []Row, fields []field) *plan {
	return &plan{fields: fields, label: "Values", open: func(e *execution) (RowIterator, error) {
		return &sliceRows{ctx: e.ctx, rows: rows}, nil
	}}
}

func (p *planner) planQuery(q *query, outer *scope, inherited map[string]*plan) (*plan, error) {
	ctes := make(map[string]*plan, len(inherited)+len(q.ctes))
	for k, v := range inherited {
		ctes[k] = v
	}
	for _, c := range q.ctes {
		key := strings.ToLower(c.name)
		if _, ok := ctes[key]; ok {
			return nil, failure(InvalidArgument, "duplicate common table %s", c.name)
		}
		var cp *plan
		var err error
		if q.recursive && queryReferences(c.query, c.name) {
			cp, err = p.recursivePlan(c, outer, ctes)
		} else {
			cp, err = p.planQuery(c.query, outer, ctes)
		}
		if err != nil {
			return nil, err
		}
		if len(c.columns) > 0 {
			if len(c.columns) != len(cp.fields) {
				return nil, failure(InvalidArgument, "common table %s column count differs", c.name)
			}
			fields := append([]field(nil), cp.fields...)
			for i := range fields {
				fields[i].Name = c.columns[i]
			}
			cp = &plan{fields: fields, label: "CTE", detail: c.name, children: []*plan{cp}, open: cp.run}
		}
		ctes[key] = cp
	}
	var result *plan
	var err error
	switch b := q.body.(type) {
	case *selectCore:
		result, err = p.planSelect(b, q.order, outer, ctes)
	case *valuesCore:
		result, err = p.planValues(b, outer, ctes)
	case *setOperation:
		result, err = p.planSet(b, outer, ctes)
	case *query:
		result, err = p.planQuery(b, outer, ctes)
	default:
		return nil, failure(Unsupported, "unknown query")
	}
	if err != nil {
		return nil, err
	}
	if _, ok := q.body.(*selectCore); !ok && len(q.order) > 0 {
		result, err = p.orderOutput(result, q.order, outer, ctes)
		if err != nil {
			return nil, err
		}
	}
	if q.limit != nil || q.offset != nil {
		b := bindContext{scope: outer, ctes: ctes}
		var lim, off *boundExpr
		if q.limit != nil {
			x, err := p.bind(q.limit, b)
			if err != nil {
				return nil, err
			}
			lim = &x
		}
		if q.offset != nil {
			x, err := p.bind(q.offset, b)
			if err != nil {
				return nil, err
			}
			off = &x
		}
		result = limitPlan(result, lim, off)
	}
	return result, nil
}

func (p *planner) planValues(v *valuesCore, outer *scope, ctes map[string]*plan) (*plan, error) {
	if len(v.rows) == 0 {
		return constantPlan(nil, nil), nil
	}
	width := len(v.rows[0])
	types := make([]Type, width)
	for i := range types {
		types[i].Kind = NullKind
	}
	rows := make([][]boundExpr, len(v.rows))
	for i, row := range v.rows {
		if len(row) != width {
			return nil, failure(InvalidArgument, "VALUES rows have different widths")
		}
		bound, err := p.bindArgs(row, bindContext{scope: outer, ctes: ctes})
		if err != nil {
			return nil, err
		}
		rows[i] = bound
		for j, x := range bound {
			types[j], err = commonType(types[j], x.typ)
			if err != nil {
				return nil, err
			}
		}
	}
	fields := make([]field, width)
	for i, t := range types {
		fields[i] = field{Column: Column{Name: "col" + strconv.Itoa(i+1), Type: t, Nullable: true}}
	}
	return &plan{fields: fields, label: "Values", open: func(e *execution) (RowIterator, error) {
		result := make([]Row, len(rows))
		for i, row := range rows {
			result[i] = make(Row, width)
			for j, x := range row {
				n, err := x.eval(e, nil)
				if err != nil {
					return nil, err
				}
				result[i][j], err = castValue(n, types[j])
				if err != nil {
					return nil, err
				}
			}
		}
		return &sliceRows{ctx: e.ctx, rows: result}, nil
	}}, nil
}
