package icebergsql

import (
	"context"
	"io"
	"sort"
)

type boundSort struct {
	expr             boundExpr
	desc, nullsFirst bool
}

func (p *planner) bindSort(items []sortItem, b bindContext) ([]boundSort, error) {
	out := make([]boundSort, len(items))
	for i, x := range items {
		e, err := p.bind(x.expr, b)
		if err != nil {
			return nil, err
		}
		first := !x.desc
		if x.nullsFirst != nil {
			first = *x.nullsFirst
		}
		out[i] = boundSort{e, x.desc, first}
	}
	return out, nil
}
func (p *planner) orderOutput(input *plan, items []sortItem, outer *scope, ctes map[string]*plan) (*plan, error) {
	items = resolveOrdinals(items, len(input.fields), func(i int) *expression { return &expression{kind: "slot", value: i} })
	var bounds []boundSort
	for _, item := range items {
		var b boundExpr
		var err error
		if item.expr.kind == "slot" {
			i, err := valueAs[int](item.expr.value)
			if err != nil || i < 0 || i >= len(input.fields) {
				return nil, failure(InvalidArgument, "invalid output slot")
			}
			b = slot(i, input.fields[i].Type)
		} else {
			b, err = p.bind(item.expr, bindContext{scope: &scope{fields: input.fields, parent: outer}, ctes: ctes})
		}
		if err != nil {
			return nil, err
		}
		first := !item.desc
		if item.nullsFirst != nil {
			first = *item.nullsFirst
		}
		bounds = append(bounds, boundSort{b, item.desc, first})
	}
	return sortPlan(input, bounds), nil
}

func resolveOrdinals(items []sortItem, width int, makeSlot func(int) *expression) []sortItem {
	out := append([]sortItem(nil), items...)
	for i, item := range out {
		if item.expr.kind == "literal" && item.expr.typ.Kind == IntKind {
			n, ok := item.expr.value.(int64)
			if ok && n >= 1 && n <= int64(width) {
				out[i].expr = makeSlot(int(n - 1))
			}
		}
	}
	return out
}

type keyedRow struct {
	row  Row
	keys []any
	seq  int
}

func sortPlan(input *plan, order []boundSort) *plan {
	if len(order) == 0 {
		return input
	}
	return &plan{fields: input.fields, label: "Sort", children: []*plan{input}, open: func(e *execution) (RowIterator, error) {
		it, err := input.run(e)
		if err != nil {
			return nil, err
		}
		closer := &rowCloser{rows: it}
		defer func() { _ = closer.Close() }()
		var rows []keyedRow
		lease := e.lease()
		ready := false
		defer func() {
			if !ready {
				lease.close()
			}
		}()
		for {
			if err := e.ctx.Err(); err != nil {
				return nil, err
			}
			r, err := it.Next()
			if isEOF(err) {
				break
			}
			if err != nil {
				return nil, err
			}
			k := make([]any, len(order))
			for i, b := range order {
				k[i], err = b.expr.eval(e, r)
				if err != nil {
					return nil, err
				}
			}
			if err := lease.add(estimateRow(r) + estimateRow(k) + 16); err != nil {
				return nil, err
			}
			rows = append(rows, keyedRow{copyRow(r), k, len(rows)})
		}
		if err := closer.Close(); err != nil {
			return nil, err
		}
		var compareErr error
		sort.SliceStable(rows, func(i, j int) bool {
			if compareErr != nil {
				return rows[i].seq < rows[j].seq
			}
			for k, b := range order {
				a, c := rows[i].keys[k], rows[j].keys[k]
				if a == nil && c == nil {
					continue
				}
				if a == nil {
					return b.nullsFirst
				}
				if c == nil {
					return !b.nullsFirst
				}
				n, err := compareValues(a, c, b.expr.typ)
				if err != nil {
					compareErr = err
					return false
				}
				if n == 0 {
					continue
				}
				if b.desc {
					return n > 0
				}
				return n < 0
			}
			return false
		})
		if compareErr != nil {
			return nil, compareErr
		}
		out := make([]Row, len(rows))
		for i := range rows {
			out[i] = rows[i].row
		}
		ready = true
		return &leasedRows{RowIterator: &sliceRows{ctx: e.ctx, rows: out}, lease: lease}, nil
	}}
}

type limitRows struct {
	input           RowIterator
	remaining, skip int64
	ctx             context.Context
}

func (r *limitRows) Next() (Row, error) {
	if r.remaining == 0 {
		return nil, io.EOF
	}
	for r.skip > 0 {
		if err := r.ctx.Err(); err != nil {
			return nil, err
		}
		_, err := r.input.Next()
		if err != nil {
			return nil, err
		}
		r.skip--
	}
	row, err := r.input.Next()
	if err == nil && r.remaining > 0 {
		r.remaining--
	}
	return row, err
}
func (r *limitRows) Close() error { return r.input.Close() }
func limitPlan(input *plan, limit, offset *boundExpr) *plan {
	return &plan{fields: input.fields, label: "Limit", children: []*plan{input}, open: func(e *execution) (RowIterator, error) {
		read := func(x *boundExpr, def int64) (int64, error) {
			if x == nil {
				return def, nil
			}
			v, err := x.eval(e, nil)
			if err != nil {
				return 0, err
			}
			n, err := castAs[int64](v, Type{Kind: LongKind})
			if err != nil {
				return 0, failure(InvalidArgument, "limit and offset must be integers")
			}
			if n < 0 {
				return 0, failure(InvalidArgument, "limit and offset must be nonnegative")
			}
			return n, nil
		}
		n, err := read(limit, -1)
		if err != nil {
			return nil, err
		}
		off, err := read(offset, 0)
		if err != nil {
			return nil, err
		}
		it, err := input.run(e)
		if err != nil {
			return nil, err
		}
		return &limitRows{input: it, remaining: n, skip: off, ctx: e.ctx}, nil
	}}
}
