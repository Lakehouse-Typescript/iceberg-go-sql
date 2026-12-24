package icebergsql

import (
	"context"
	"fmt"
	"io"
	"math"
	"math/big"
	"sort"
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

func (p *planner) planRelation(r *relation, outer *scope, ctes map[string]*plan) (*plan, error) {
	if r == nil {
		return constantPlan([]Row{{}}, nil), nil
	}
	var result *plan
	var err error
	var left, right *plan
	switch {
	case r.join == "lateral":
		left, err = p.planRelation(r.left, outer, ctes)
		if err != nil {
			return nil, err
		}
		result, err = p.generatorPlan(left, r.right, r.on, outer, ctes)
	case r.join != "":
		left, err = p.planRelation(r.left, outer, ctes)
		if err != nil {
			return nil, err
		}
		right, err = p.planRelation(r.right, outer, ctes)
		if err != nil {
			return nil, err
		}
		result, err = p.joinPlan(left, right, r, outer, ctes)
	case r.subquery != nil:
		result, err = p.planQuery(r.subquery, outer, ctes)
	case r.generator != nil:
		result, err = p.generatorPlan(constantPlan([]Row{{}}, nil), r, nil, outer, ctes)
	case r.rangeSpec != nil:
		result, err = p.planSnapshotRange(r, ctes)
	case len(r.name) > 0:
		if len(r.name) == 1 && r.snapshot == nil {
			result = ctes[strings.ToLower(r.name[0])]
		}
		if result == nil {
			sel, err := p.snapshotSelection(r.snapshot, outer, ctes)
			if err != nil {
				return nil, err
			}
			name, err := p.viewRelationName(r.name)
			if err != nil {
				return nil, err
			}
			t, err := p.resolve(name, sel)
			qualifier := r.name
			if IsCode(err, UnknownTable) && len(r.name) > 1 {
				last := name[len(name)-1]
				kind, ref := "", ""
				for _, prefix := range []string{"branch_", "tag_"} {
					if strings.HasPrefix(strings.ToLower(last), prefix) && len(last) > len(prefix) {
						kind, ref = strings.TrimSuffix(prefix, "_"), last[len(prefix):]
						break
					}
				}
				if kind != "" {
					if sel != nil {
						return nil, failure(InvalidArgument, "reference syntax cannot be combined with AS OF")
					}
					name, qualifier = name[:len(name)-1], r.name[:len(r.name)-1]
					if err = p.validateRefRelation(name, kind, ref); err != nil {
						return nil, err
					}
					t, err = p.resolve(name, &SnapshotSelection{Ref: ref})
				}
			}
			if err != nil {
				return nil, err
			}
			if v, ok := t.snapshot.(*View); ok {
				result, err = p.planView(v, name, r.name)
				if err != nil {
					return nil, err
				}
			} else {
				result = scanPlan(t.snapshot, qualifier)
			}
		}
	default:
		return nil, failure(InvalidOperation, "empty relation")
	}
	if err != nil {
		return nil, err
	}
	if r.alias != "" || len(r.columns) > 0 {
		cloned := *result
		result = &cloned
		fields := append([]field(nil), result.fields...)
		if len(r.columns) > 0 && len(r.columns) != len(fields) {
			return nil, failure(InvalidArgument, "relation column count differs")
		}
		for i := range fields {
			if r.alias != "" {
				if fields[i].hidden {
					fields[i].qualifier, fields[i].aliases = nil, nil
					continue
				}
				fields[i].qualifier = []string{r.alias}
				fields[i].aliases = nil
				fields[i].ordinal = i
			}
			if len(r.columns) > 0 {
				fields[i].Name = r.columns[i]
			}
		}
		result.fields = fields
	}
	return result, nil
}

func (p *planner) validateRefRelation(name []string, kind, ref string) error {
	resolved, err := p.resolve(name, nil)
	if err != nil {
		return err
	}
	snapshot, ok := resolved.snapshot.(*icebergSnapshot)
	if !ok {
		return failure(Unsupported, "reference syntax requires an Iceberg table")
	}
	for name, entry := range snapshot.table.Metadata().Refs() {
		if name == ref && string(entry.Type) == kind {
			return nil
		}
	}
	return failure(NotFound, "snapshot %s %q was not found", kind, ref)
}

func (p *planner) planSnapshotRange(r *relation, ctes map[string]*plan) (*plan, error) {
	if len(r.name) == 1 && ctes[strings.ToLower(r.name[0])] != nil {
		return nil, failure(Unsupported, "snapshot ranges require an Iceberg table")
	}
	start, err := p.snapshotSelection(&snapshotSelector{kind: "version", value: r.rangeSpec.start}, nil, nil)
	if err != nil {
		return nil, err
	}
	end, err := p.snapshotSelection(&snapshotSelector{kind: "version", value: r.rangeSpec.end}, nil, nil)
	if err != nil {
		return nil, err
	}
	selection := SnapshotRangeSelection{Start: *start, End: *end, Changes: r.rangeSpec.changes}
	if r.rangeSpec.computeUpdates != nil {
		b, err := p.bind(r.rangeSpec.computeUpdates, bindContext{})
		if err != nil {
			return nil, err
		}
		v, err := b.eval(&execution{ctx: p.ctx, params: p.params, now: p.now}, nil)
		if err != nil {
			return nil, err
		}
		var ok bool
		selection.ComputeUpdates, ok = v.(bool)
		if !ok {
			return nil, failure(InvalidArgument, "TABLE_CHANGES expects a boolean for compute updates")
		}
	}
	name, err := p.viewRelationName(r.name)
	if err != nil {
		return nil, err
	}
	resolved, err := p.resolve(name, nil)
	if err != nil {
		return nil, err
	}
	ranges, ok := resolved.snapshot.(SnapshotRangeTable)
	if !ok {
		ranges, ok = resolved.source.(SnapshotRangeTable)
	}
	if !ok {
		return nil, failure(Unsupported, "snapshot ranges are unavailable for %s", strings.Join(r.name, "."))
	}
	table, err := ranges.SnapshotRange(p.ctx, selection)
	if err != nil {
		return nil, err
	}
	return scanPlan(table, r.name), nil
}

func (p *planner) snapshotSelection(s *snapshotSelector, outer *scope, ctes map[string]*plan) (*SnapshotSelection, error) {
	if s == nil {
		return nil, nil
	}
	b, err := p.bind(s.value, bindContext{scope: outer, ctes: ctes})
	if err != nil {
		return nil, err
	}
	e := &execution{ctx: p.ctx, params: p.params, now: p.now}
	v, err := b.eval(e, nil)
	if err != nil {
		return nil, err
	}
	if s.kind == "version" {
		if name, ok := v.(string); ok {
			if id, err := strconv.ParseInt(name, 10, 64); err == nil {
				return &SnapshotSelection{ID: &id}, nil
			}
			return &SnapshotSelection{Ref: name}, nil
		}
		id, ok := exactSnapshotID(v)
		if !ok {
			return nil, failure(InvalidArgument, "invalid snapshot ID")
		}
		return &SnapshotSelection{ID: &id}, nil
	}
	if seconds, ok := v.(int64); ok {
		if seconds > math.MaxInt64/1000 || seconds < math.MinInt64/1000 {
			return nil, failure(Overflow, "snapshot timestamp out of range")
		}
		ms := seconds * 1000
		return &SnapshotSelection{AsOfMillis: &ms}, nil
	}
	n, err := castAs[TimestampTZ](v, Type{Kind: TimestampTZKind})
	if err != nil {
		return nil, failure(InvalidArgument, "invalid snapshot timestamp")
	}
	ms := floorDiv(int64(n), 1000)
	return &SnapshotSelection{AsOfMillis: &ms}, nil
}

func exactSnapshotID(v any) (int64, bool) {
	switch n := v.(type) {
	case int64:
		return n, true
	case float64:
		if math.Abs(n) <= 1<<53 && n == math.Trunc(n) {
			return int64(n), true
		}
	case Decimal:
		q, rem := new(big.Int), new(big.Int)
		q.QuoRem(n.Unscaled(), pow10(n.Scale()), rem)
		if rem.Sign() == 0 && q.IsInt64() {
			return q.Int64(), true
		}
	}
	return 0, false
}

func (p *planner) resolve(name []string, sel *SnapshotSelection) (resolvedTable, error) {
	if p.forbiddenView != "" && p.names.objectKey(name, true) == p.forbiddenView {
		return resolvedTable{}, failure(InvalidOperation, "view cannot reference itself")
	}
	if p.persistingView && p.names.registered(name) {
		return resolvedTable{}, failure(InvalidOperation, "persistent views cannot reference session objects")
	}
	key := p.names.objectKey(name, true)
	if key == "" {
		key = strings.ToLower(strings.Join(name, "\x00"))
	}
	if sel != nil {
		key += fmt.Sprintf("\x01%v:%v:%s", ptrValue(sel.ID), ptrValue(sel.AsOfMillis), sel.Ref)
	}
	if t, ok := p.resolved[key]; ok {
		return t, nil
	}
	source, err := p.names.lookup(p.ctx, name)
	if err != nil {
		return resolvedTable{}, err
	}
	snapshot := source
	if s, ok := source.(SnapshotTable); ok {
		snapshot, err = s.Snapshot(p.ctx, sel)
		if err != nil {
			return resolvedTable{}, err
		}
	} else if sel != nil {
		return resolvedTable{}, failure(Unsupported, "table %s does not support snapshots", strings.Join(name, "."))
	}
	t := resolvedTable{source: source, snapshot: snapshot}
	p.resolved[key] = t
	return t, nil
}
func ptrValue(p *int64) any {
	if p == nil {
		return nil
	}
	return *p
}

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

func valueKey(v any) string {
	var b strings.Builder
	var write func(any)
	write = func(x any) {
		switch y := x.(type) {
		case nil:
			b.WriteString("n;")
		case bool:
			if y {
				b.WriteString("b1;")
			} else {
				b.WriteString("b0;")
			}
		case int64:
			b.WriteString("i" + strconv.FormatInt(y, 10) + ";")
		case float64:
			if math.IsNaN(y) {
				b.WriteString("fNaN;")
			} else if y == 0 {
				b.WriteString("f0;")
			} else {
				b.WriteString("f" + strconv.FormatUint(math.Float64bits(y), 16) + ";")
			}
		case Decimal:
			n, scale := y.Unscaled(), y.scale
			for scale > 0 && new(big.Int).Rem(n, big.NewInt(10)).Sign() == 0 {
				n.Quo(n, big.NewInt(10))
				scale--
			}
			b.WriteString("d" + n.String() + "/" + strconv.Itoa(scale) + ";")
		case string:
			b.WriteString("s" + strconv.Itoa(len(y)) + ":" + y)
		case []byte:
			b.WriteString("x" + strconv.Itoa(len(y)) + ":")
			b.Write(y)
		case Geometry:
			b.WriteString("g" + strconv.Itoa(len(y)) + ":")
			b.Write(y)
		case Geography:
			b.WriteString("h" + strconv.Itoa(len(y)) + ":")
			b.Write(y)
		case Date:
			b.WriteString("D" + strconv.FormatInt(int64(y), 10) + ";")
		case Time:
			b.WriteString("T" + strconv.FormatInt(int64(y), 10) + ";")
		case Timestamp:
			b.WriteString("t" + strconv.FormatInt(int64(y), 10) + ";")
		case TimestampTZ:
			b.WriteString("z" + strconv.FormatInt(int64(y), 10) + ";")
		case TimestampNS:
			b.WriteString("N" + strconv.FormatInt(int64(y), 10) + ";")
		case TimestampTZNS:
			b.WriteString("Z" + strconv.FormatInt(int64(y), 10) + ";")
		case Interval:
			if y.Qualifier == calendarQualifier {
				b.WriteString("C" + strconv.FormatInt(y.Months, 10) + "/" + strconv.FormatInt(y.Days, 10) + "/" + strconv.FormatInt(y.Microseconds, 10) + ";")
			} else if first, _, _ := intervalRange(y.Qualifier); first < 2 {
				b.WriteString("M" + strconv.FormatInt(y.Months, 10) + ";")
			} else {
				b.WriteString("I" + strconv.FormatInt(y.Microseconds, 10) + ";")
			}
		case []any:
			b.WriteByte('[')
			for _, v := range y {
				write(v)
			}
			b.WriteByte(']')
		case StructValue:
			b.WriteByte('{')
			for _, v := range y {
				write(v)
			}
			b.WriteByte('}')
		case Row:
			b.WriteByte('(')
			for _, v := range y {
				write(v)
			}
			b.WriteByte(')')
		case MapValue:
			b.WriteByte('m')
			for _, v := range y {
				write(v.Key)
				write(v.Value)
			}
			b.WriteByte(';')
		default:
			fmt.Fprintf(&b, "%T:%v;", x, x)
		}
	}
	write(v)
	return b.String()
}
