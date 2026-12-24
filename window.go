package icebergsql

import (
	"sort"
)

var windowNames = map[string]bool{
	"ROW_NUMBER": true, "RANK": true, "DENSE_RANK": true, "PERCENT_RANK": true,
	"CUME_DIST": true, "NTILE": true, "LAG": true, "LEAD": true,
	"FIRST_VALUE": true, "LAST_VALUE": true, "NTH_VALUE": true,
}

type windowBinding struct {
	name        string
	args        []boundExpr
	partition   []boundExpr
	order       []boundSort
	frame       *boundWindowFrame
	ignoreNulls bool
	agg         *aggregateSpec
	typ         Type
}

type boundFrame struct {
	kind   string
	offset *boundExpr
}
type boundWindowFrame struct {
	unit       string
	start, end boundFrame
}

func (p *planner) windowPlan(input *plan, targets []*expression, b bindContext) (*plan, bindContext, error) {
	var calls []*expression
	seen := make(map[*expression]bool)
	for _, x := range targets {
		walkExpression(x, func(a *expression) {
			if a.window != nil && !seen[a] {
				seen[a] = true
				calls = append(calls, a)
			}
		})
	}
	if len(calls) == 0 {
		return input, b, nil
	}
	bindings := make([]windowBinding, len(calls))
	replacements := make(map[*expression]boundExpr, len(b.replacements)+len(calls))
	for k, v := range b.replacements {
		replacements[k] = v
	}
	fields := append([]field(nil), input.fields...)
	for i, x := range calls {
		if x.kind != "call" || !windowNames[x.name] && !aggregateNames[x.name] {
			return nil, b, failure(Unsupported, "%s is not a window function", x.name)
		}
		w := windowBinding{name: x.name, ignoreNulls: x.ignoreNulls}
		var err error
		if x.window.frame != nil {
			f := x.window.frame
			w.frame = &boundWindowFrame{unit: f.unit, start: boundFrame{kind: f.start.kind}, end: boundFrame{kind: f.end.kind}}
			if f.start.offset != nil {
				v, err := p.bind(f.start.offset, b)
				if err != nil {
					return nil, b, err
				}
				w.frame.start.offset = &v
			}
			if f.end.offset != nil {
				v, err := p.bind(f.end.offset, b)
				if err != nil {
					return nil, b, err
				}
				w.frame.end.offset = &v
			}
		}
		w.partition, err = p.bindArgs(x.window.partition, b)
		if err != nil {
			return nil, b, err
		}
		w.order, err = p.bindSort(x.window.order, b)
		if err != nil {
			return nil, b, err
		}
		if aggregateNames[x.name] {
			w.agg, err = p.bindAggregate(x, b)
			if err != nil {
				return nil, b, err
			}
			w.typ = w.agg.typ
		} else {
			w.args, err = p.bindArgs(x.args, b)
			if err != nil {
				return nil, b, err
			}
			n := len(w.args)
			switch x.name {
			case "ROW_NUMBER", "RANK", "DENSE_RANK":
				if n != 0 {
					return nil, b, failure(InvalidArgument, "%s expects no arguments", x.name)
				}
				w.typ.Kind = IntKind
			case "PERCENT_RANK", "CUME_DIST":
				if n != 0 {
					return nil, b, failure(InvalidArgument, "%s expects no arguments", x.name)
				}
				w.typ.Kind = DoubleKind
			case "NTILE":
				if n != 1 {
					return nil, b, failure(InvalidArgument, "ntile expects one argument")
				}
				w.typ.Kind = IntKind
			case "LAG", "LEAD":
				if n < 1 || n > 3 {
					return nil, b, failure(InvalidArgument, "%s expects one to three arguments", x.name)
				}
				w.typ = w.args[0].typ
			case "FIRST_VALUE", "LAST_VALUE":
				if n != 1 {
					return nil, b, failure(InvalidArgument, "%s expects one argument", x.name)
				}
				w.typ = w.args[0].typ
			case "NTH_VALUE":
				if n != 2 {
					return nil, b, failure(InvalidArgument, "nth_value expects two arguments")
				}
				w.typ = w.args[0].typ
			}
		}
		bindings[i] = w
		replacements[x] = slot(len(input.fields)+i, w.typ)
		fields = append(fields, field{Column: Column{Name: "_window", Type: w.typ, Nullable: true}})
	}
	b.replacements = replacements
	result := &plan{fields: fields, label: "Window", children: []*plan{input}, open: func(e *execution) (RowIterator, error) {
		it, err := input.run(e)
		if err != nil {
			return nil, err
		}
		rows, lease, err := collectBudgeted(it, e)
		if err != nil {
			return nil, err
		}
		for i := range rows {
			if err := lease.add(32 + int64(len(bindings))*32); err != nil {
				lease.close()
				return nil, err
			}
			rows[i] = append(rows[i], make([]any, len(bindings))...)
		}
		for i, w := range bindings {
			if err := evaluateWindow(e, rows, len(input.fields)+i, w); err != nil {
				lease.close()
				return nil, err
			}
		}
		return &leasedRows{RowIterator: &sliceRows{ctx: e.ctx, rows: rows}, lease: lease}, nil
	}}
	return result, b, nil
}

type windowRow struct {
	index int
	order Row
}

func compareOrder(a, b Row, order []boundSort) (int, error) {
	for i, s := range order {
		x, y := a[i], b[i]
		if x == nil && y == nil {
			continue
		}
		if x == nil {
			if s.nullsFirst {
				return -1, nil
			}
			return 1, nil
		}
		if y == nil {
			if s.nullsFirst {
				return 1, nil
			}
			return -1, nil
		}
		c, err := compareValues(x, y, s.expr.typ)
		if err != nil {
			return 0, err
		}
		if c != 0 {
			if s.desc {
				c = -c
			}
			return c, nil
		}
	}
	return 0, nil
}

func evaluateWindow(e *execution, rows []Row, slotIndex int, w windowBinding) error {
	partitions := make(map[string][]windowRow)
	for i, r := range rows {
		if err := e.ctx.Err(); err != nil {
			return err
		}
		p := make(Row, len(w.partition))
		for j, x := range w.partition {
			v, err := x.eval(e, r)
			if err != nil {
				return err
			}
			p[j] = v
		}
		order := make(Row, len(w.order))
		for j, x := range w.order {
			v, err := x.expr.eval(e, r)
			if err != nil {
				return err
			}
			order[j] = v
		}
		k := valueKey(p)
		partitions[k] = append(partitions[k], windowRow{i, order})
	}
	for _, part := range partitions {
		var cmpErr error
		sort.SliceStable(part, func(i, j int) bool {
			c, err := compareOrder(part[i].order, part[j].order, w.order)
			if err != nil {
				cmpErr = err
				return false
			}
			return c < 0
		})
		if cmpErr != nil {
			return cmpErr
		}
		peerStart, peerEnd := make([]int, len(part)), make([]int, len(part))
		rank, dense := make([]int, len(part)), make([]int, len(part))
		for i, level := 0, 0; i < len(part); {
			j := i + 1
			for j < len(part) {
				c, err := compareOrder(part[i].order, part[j].order, w.order)
				if err != nil {
					return err
				}
				if c != 0 {
					break
				}
				j++
			}
			level++
			for k := i; k < j; k++ {
				peerStart[k], peerEnd[k], rank[k], dense[k] = i, j, i+1, level
			}
			i = j
		}
		for pos, item := range part {
			if err := e.ctx.Err(); err != nil {
				return err
			}
			var value any
			var err error
			switch w.name {
			case "ROW_NUMBER":
				value = int64(pos + 1)
			case "RANK":
				value = int64(rank[pos])
			case "DENSE_RANK":
				value = int64(dense[pos])
			case "PERCENT_RANK":
				if len(part) <= 1 {
					value = float64(0)
				} else {
					value = float64(rank[pos]-1) / float64(len(part)-1)
				}
			case "CUME_DIST":
				value = float64(peerEnd[pos]) / float64(len(part))
			case "NTILE":
				n, err := w.args[0].eval(e, rows[item.index])
				if err != nil {
					return err
				}
				buckets, err := castAs[int64](n, Type{Kind: LongKind})
				if err != nil || buckets < 1 {
					return failure(InvalidArgument, "ntile requires a positive bucket count")
				}
				size, extra := int64(len(part))/buckets, int64(len(part))%buckets
				p := int64(pos)
				boundary := (size + 1) * extra
				if p < boundary {
					value = p/(size+1) + 1
				} else if size > 0 {
					value = extra + (p-boundary)/size + 1
				} else {
					value = p + 1
				}
			case "LAG", "LEAD":
				offset := int64(1)
				if len(w.args) >= 2 {
					n, err := w.args[1].eval(e, rows[item.index])
					if err != nil {
						return err
					}
					offset, err = castAs[int64](n, Type{Kind: LongKind})
					if err != nil {
						return failure(InvalidArgument, "invalid window offset")
					}
				}
				if offset < 0 {
					return failure(InvalidArgument, "window offset must be nonnegative")
				}
				dir := 1
				if w.name == "LAG" {
					dir = -1
				}
				at, remaining := pos, offset
				for remaining > 0 {
					at += dir
					if at < 0 || at >= len(part) {
						break
					}
					if w.ignoreNulls {
						v, err := w.args[0].eval(e, rows[part[at].index])
						if err != nil {
							return err
						}
						if v == nil {
							continue
						}
					}
					remaining--
				}
				if at >= 0 && at < len(part) && remaining == 0 {
					value, err = w.args[0].eval(e, rows[part[at].index])
				} else if len(w.args) == 3 {
					value, err = w.args[2].eval(e, rows[item.index])
				}
			default:
				start, end, boundsErr := windowBounds(e, part, pos, peerStart, peerEnd, w)
				if boundsErr != nil {
					return boundsErr
				}
				if w.agg != nil {
					state := w.agg.state()
					for i := start; i < end; i++ {
						if err = state.add(e, rows[part[i].index]); err != nil {
							return err
						}
					}
					value, err = state.result()
				} else {
					at, step, skip := start, 1, int64(1)
					if w.name == "LAST_VALUE" {
						at, step = end-1, -1
					}
					if w.name == "NTH_VALUE" {
						n, er := w.args[1].eval(e, rows[item.index])
						if er != nil {
							return er
						}
						skip, er = castAs[int64](n, Type{Kind: LongKind})
						if er != nil || skip < 1 {
							return failure(InvalidArgument, "nth_value requires a positive offset")
						}
					}
					for at >= start && at < end {
						v, er := w.args[0].eval(e, rows[part[at].index])
						if er != nil {
							return er
						}
						if !w.ignoreNulls || v != nil {
							skip--
							if skip == 0 {
								value = v
								break
							}
						}
						at += step
					}
				}
			}
			if err != nil {
				return err
			}
			rows[item.index][slotIndex] = value
		}
	}
	return nil
}

func windowBounds(e *execution, part []windowRow, pos int, peerStart, peerEnd []int, w windowBinding) (int, int, error) {
	n := len(part)
	if w.frame == nil {
		if len(w.order) == 0 {
			return 0, n, nil
		}
		return 0, peerEnd[pos], nil
	}
	bound := func(b boundFrame, start bool) (int, error) {
		switch b.kind {
		case "UNBOUNDED PRECEDING":
			return 0, nil
		case "UNBOUNDED FOLLOWING":
			return n, nil
		case "CURRENT ROW":
			if w.frame.unit == "RANGE" {
				if start {
					return peerStart[pos], nil
				}
				return peerEnd[pos], nil
			}
			if start {
				return pos, nil
			}
			return pos + 1, nil
		}
		if b.offset == nil {
			return 0, failure(InvalidArgument, "missing frame offset")
		}
		v, err := b.offset.eval(e, nil)
		if err != nil {
			return 0, err
		}
		if w.frame.unit == "ROWS" {
			k, err := castAs[int64](v, Type{Kind: LongKind})
			if err != nil {
				return 0, failure(InvalidArgument, "invalid frame offset")
			}
			if k < 0 {
				return 0, failure(InvalidArgument, "negative frame offset")
			}
			i := int64(pos)
			if b.kind == "PRECEDING" {
				i -= k
			} else if k > int64(n) {
				i = int64(n)
			} else {
				i += k
			}
			if !start {
				i++
			}
			return int(max(int64(0), min(i, int64(n)))), nil
		}
		if len(w.order) != 1 {
			return 0, failure(InvalidArgument, "RANGE offsets require one ordering expression")
		}
		if part[pos].order[0] == nil {
			if start {
				return peerStart[pos], nil
			}
			return peerEnd[pos], nil
		}
		if iv, ok := v.(Interval); ok || w.order[0].expr.typ.Kind == DateKind {
			orderType := w.order[0].expr.typ
			var threshold any
			typ := orderType
			op := "+"
			if (b.kind == "PRECEDING") != w.order[0].desc {
				op = "-"
			}
			if ok {
				first, last, valid := intervalRange(iv.Qualifier)
				if iv.Qualifier == calendarQualifier {
					valid = calendarSign(iv) >= 0 && (isTimestamp(orderType.Kind) || orderType.Kind == DateKind && iv.Microseconds == 0)
				} else {
					valid = valid && iv.Months >= 0 && iv.Microseconds >= 0 &&
						(isTimestamp(orderType.Kind) || orderType.Kind == DateKind && (first < 2 || first == 2 && last == 2))
				}
				if !valid {
					return 0, failure(InvalidArgument, "invalid range interval")
				}
				var err error
				typ, _, err = intervalArithmeticType(op, orderType, valueType(iv))
				if err != nil {
					return 0, err
				}
				threshold, err = intervalArithmetic(op, part[pos].order[0], iv, typ)
				if err != nil {
					return 0, err
				}
			} else {
				n, err := castAs[int64](v, Type{Kind: IntKind})
				if err != nil || n < 0 {
					return 0, failure(InvalidArgument, "invalid range offset")
				}
				threshold, err = intervalArithmetic(op, part[pos].order[0], n, typ)
				if err != nil {
					return 0, err
				}
			}
			desc := w.order[0].desc
			for i, p := range part {
				if p.order[0] == nil {
					continue
				}
				c, err := compareValues(p.order[0], threshold, typ)
				if err != nil {
					return 0, err
				}
				if desc {
					c = -c
				}
				if c > 0 || start && c == 0 {
					return i, nil
				}
			}
			return n, nil
		}
		cur, err := asRat(part[pos].order[0])
		if err != nil {
			return 0, err
		}
		off, err := asRat(v)
		if err != nil || off.Sign() < 0 {
			return 0, failure(InvalidArgument, "invalid range offset")
		}
		desc := w.order[0].desc
		if (b.kind == "PRECEDING") != desc {
			cur.Sub(cur, off)
		} else {
			cur.Add(cur, off)
		}
		for i, p := range part {
			if p.order[0] == nil {
				continue
			}
			x, err := asRat(p.order[0])
			if err != nil {
				return 0, err
			}
			c := x.Cmp(cur)
			if desc {
				c = -c
			}
			if c > 0 || start && c == 0 {
				return i, nil
			}
		}
		return n, nil
	}
	start, err := bound(w.frame.start, true)
	if err != nil {
		return 0, 0, err
	}
	end, err := bound(w.frame.end, false)
	if err != nil {
		return 0, 0, err
	}
	if end < start {
		end = start
	}
	return start, end, nil
}
