package icebergsql

import (
	"io"
	"strings"
)

type joinKey struct {
	left, right int
	typ         Type
	nullSafe    bool
}
type joinedColumn struct {
	left, right int
	typ         Type
}

func (p *planner) joinPlan(left, right *plan, rel *relation, outer *scope, ctes map[string]*plan) (*plan, error) {
	if rel.natural {
		copy := *rel
		for _, l := range left.fields {
			if l.hidden {
				continue
			}
			if _, ok := localColumn(right.fields, []string{l.Name}); ok {
				copy.using = append(copy.using, l.Name)
			}
		}
		rel = &copy
	}
	lw, rw := len(left.fields), len(right.fields)
	both := append(append([]field(nil), left.fields...), right.fields...)
	b := bindContext{scope: &scope{fields: both, parent: outer}, ctes: ctes}
	var condition *boundExpr
	var keys []joinKey
	var projection []joinedColumn
	fields := append([]field(nil), both...)
	if len(rel.using) > 0 {
		usedL, usedR := make(map[int]bool), make(map[int]bool)
		fields = nil
		for _, name := range rel.using {
			li, lok := localColumn(left.fields, []string{name})
			ri, rok := localColumn(right.fields, []string{name})
			if !lok || !rok {
				return nil, failure(UnknownColumn, "USING column %s must exist on both sides", name)
			}
			if usedL[li] || usedR[ri] {
				return nil, failure(InvalidArgument, "duplicate USING column %s", name)
			}
			typ, err := commonType(left.fields[li].Type, right.fields[ri].Type)
			if err != nil {
				return nil, err
			}
			usedL[li], usedR[ri] = true, true
			keys = append(keys, joinKey{li, ri, typ, false})
			f := left.fields[li]
			f.Type = typ
			f.Nullable = true
			f.qualifier, f.aliases = nil, nil
			fields = append(fields, f)
			projection = append(projection, joinedColumn{li, ri, typ})
		}
		for i, f := range left.fields {
			if !usedL[i] {
				fields = append(fields, f)
				projection = append(projection, joinedColumn{i, -1, f.Type})
			}
		}
		for i, f := range right.fields {
			if !usedR[i] {
				fields = append(fields, f)
				projection = append(projection, joinedColumn{-1, i, f.Type})
			}
		}
		// Qualified references retain each side's key, including nulls from
		// outer joins. Unqualified references use the coalesced key above.
		for i := range left.fields {
			if !usedL[i] || len(left.fields[i].qualifier) == 0 {
				continue
			}
			f := left.fields[i]
			f.hidden, f.Nullable = true, true
			fields = append(fields, f)
			projection = append(projection, joinedColumn{i, -1, f.Type})
		}
		for i := range right.fields {
			if !usedR[i] || len(right.fields[i].qualifier) == 0 {
				continue
			}
			f := right.fields[i]
			f.hidden, f.Nullable = true, true
			fields = append(fields, f)
			projection = append(projection, joinedColumn{-1, i, f.Type})
		}
	} else if rel.on != nil {
		x, err := p.bind(rel.on, b)
		if err != nil {
			return nil, err
		}
		if err := requireBoolean(x.typ); err != nil {
			return nil, err
		}
		condition = &x
		keys = extractJoinKeys(rel.on, b.scope, lw)
	}
	if rel.join == "semi" || rel.join == "anti" {
		fields = append([]field(nil), left.fields...)
		projection = nil
	}
	for i := range fields {
		if rel.join == "full" || rel.join == "left" && i >= lw || rel.join == "right" && i < lw {
			fields[i].Nullable = true
		}
	}
	label := "NestedLoopJoin"
	if len(keys) > 0 {
		label = "HashJoin"
	}
	return &plan{fields: fields, label: label, detail: rel.join, children: []*plan{left, right}, open: func(e *execution) (RowIterator, error) {
		r, err := right.run(e)
		if err != nil {
			return nil, err
		}
		rightRows, lease, err := collectBudgeted(r, e)
		if err != nil {
			return nil, err
		}
		var index map[string][]int
		if len(keys) > 0 {
			index = make(map[string][]int)
			for i, row := range rightRows {
				k, ok, err := makeJoinKey(row, keys, false)
				if err != nil {
					lease.close()
					return nil, err
				}
				if ok {
					if err := lease.add(int64(len(k)) + 32); err != nil {
						lease.close()
						return nil, err
					}
					index[k] = append(index[k], i)
				}
			}
		}
		l, err := left.run(e)
		if err != nil {
			lease.close()
			return nil, err
		}
		var matched []bool
		if rel.join == "right" || rel.join == "full" {
			matched = make([]bool, len(rightRows))
		}
		return &joinRows{left: l, right: rightRows, matched: matched, keys: keys, index: index, condition: condition, projection: projection, kind: rel.join, lw: lw, rw: rw, env: e, lease: lease}, nil
	}}, nil
}

func extractJoinKeys(x *expression, s *scope, leftWidth int) []joinKey {
	if x == nil || x.kind != "binary" {
		return nil
	}
	if x.name == "AND" {
		return append(extractJoinKeys(x.args[0], s, leftWidth), extractJoinKeys(x.args[1], s, leftWidth)...)
	}
	if x.name != "=" && x.name != "<=>" && x.name != "IS NOT DISTINCT FROM" {
		return nil
	}
	a, b := x.args[0], x.args[1]
	if a.kind != "column" || b.kind != "column" {
		return nil
	}
	i, ok := localColumn(s.fields, a.path)
	if !ok {
		return nil
	}
	j, ok := localColumn(s.fields, b.path)
	if !ok {
		return nil
	}
	if i >= leftWidth && j < leftWidth {
		i, j = j, i
	}
	if i >= leftWidth || j < leftWidth {
		return nil
	}
	t, err := commonType(s.fields[i].Type, s.fields[j].Type)
	if err != nil || t.Kind == MapKind || t.Kind == ArrayKind || t.Kind == StructKind {
		return nil
	}
	return []joinKey{{i, j - leftWidth, t, x.name != "="}}
}

func makeJoinKey(row Row, keys []joinKey, left bool) (string, bool, error) {
	values := make(Row, len(keys))
	for i, k := range keys {
		idx := k.right
		if left {
			idx = k.left
		}
		v := row[idx]
		if v == nil && !k.nullSafe {
			return "", false, nil
		}
		n, err := castValue(v, k.typ)
		if err != nil {
			return "", false, err
		}
		values[i] = n
	}
	return valueKey(values), true, nil
}

type joinRows struct {
	left       RowIterator
	right      []Row
	matched    []bool
	keys       []joinKey
	index      map[string][]int
	condition  *boundExpr
	projection []joinedColumn
	kind       string
	lw, rw     int
	env        *execution
	lease      *memoryLease
	current    Row
	candidates []int
	cursor     int
	count      int
	scratch    Row
	found      bool
	leftDone   bool
	tail       int
}

func (j *joinRows) output(l, r Row) (Row, error) {
	if j.kind == "semi" || j.kind == "anti" {
		return l, nil
	}
	if j.projection != nil {
		out := make(Row, len(j.projection))
		for i, c := range j.projection {
			var v any
			if c.left >= 0 && l != nil {
				v = l[c.left]
			}
			if v == nil && c.right >= 0 && r != nil {
				v = r[c.right]
			}
			n, err := castValue(v, c.typ)
			if err != nil {
				return nil, err
			}
			out[i] = n
		}
		return out, nil
	}
	out := make(Row, j.lw+j.rw)
	copy(out[:j.lw], l)
	copy(out[j.lw:], r)
	return out, nil
}
func (j *joinRows) Next() (Row, error) {
	for {
		if err := j.env.ctx.Err(); err != nil {
			return nil, err
		}
		if j.current != nil {
			for j.cursor < j.count {
				i := j.cursor
				if j.index != nil {
					i = j.candidates[j.cursor]
				}
				j.cursor++
				r := j.right[i]
				match := true
				if j.condition != nil {
					if j.scratch == nil {
						j.scratch = make(Row, j.lw+j.rw)
					}
					copy(j.scratch[:j.lw], j.current)
					copy(j.scratch[j.lw:], r)
					v, err := j.condition.eval(j.env, j.scratch)
					if err != nil {
						return nil, err
					}
					match = v == true
				} else if len(j.keys) > 0 {
					for _, k := range j.keys {
						a, b := j.current[k.left], r[k.right]
						if a == nil || b == nil {
							match = false
							break
						}
						c, err := compareValues(a, b, k.typ)
						if err != nil {
							return nil, err
						}
						if c != 0 {
							match = false
							break
						}
					}
				}
				if !match {
					continue
				}
				j.found = true
				if j.matched != nil {
					j.matched[i] = true
				}
				if j.kind == "anti" {
					j.cursor = j.count
					break
				}
				if j.kind == "semi" {
					row := j.current
					j.current = nil
					return row, nil
				}
				return j.output(j.current, r)
			}
			l, found := j.current, j.found
			j.current = nil
			if !found && (j.kind == "left" || j.kind == "full" || j.kind == "anti") {
				return j.output(l, nil)
			}
		}
		if !j.leftDone {
			row, err := j.left.Next()
			if isEOF(err) {
				j.leftDone = true
			} else if err != nil {
				return nil, err
			} else {
				// A zero-column row still needs a non-nil sentinel.
				j.current = append(make(Row, 0, len(row)), row...)
				j.found = false
				j.cursor = 0
				if j.index != nil {
					k, ok, err := makeJoinKey(row, j.keys, true)
					if err != nil {
						return nil, err
					}
					j.candidates = nil
					if ok {
						j.candidates = j.index[k]
					}
					j.count = len(j.candidates)
				} else {
					j.count = len(j.right)
				}
				continue
			}
		}
		if j.leftDone {
			if j.kind == "right" || j.kind == "full" {
				for j.tail < len(j.right) {
					i := j.tail
					j.tail++
					if !j.matched[i] {
						return j.output(nil, j.right[i])
					}
				}
			}
			return nil, io.EOF
		}
	}
}
func (j *joinRows) Close() error {
	err := j.left.Close()
	j.lease.close()
	return err
}

// Keep identifiers in diagnostics readable for qualified relations.
func qualifiedName(parts []string) string { return strings.Join(parts, ".") }
