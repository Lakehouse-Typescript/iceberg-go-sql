package icebergsql

import (
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
)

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
