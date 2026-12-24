package icebergsql

import (
	"fmt"
	"math"
	"math/big"
	"strings"
)

var aggregateNames = map[string]bool{
	"COUNT": true, "COUNT_IF": true, "SUM": true, "AVG": true, "MEAN": true,
	"MIN": true, "MAX": true, "MIN_BY": true, "MAX_BY": true,
	"FIRST": true, "LAST": true, "ANY_VALUE": true,
	"COLLECT_LIST": true, "COLLECT_SET": true, "ARRAY_AGG": true,
	"BOOL_AND": true, "BOOL_OR": true, "EVERY": true,
	"BIT_AND": true, "BIT_OR": true, "BIT_XOR": true,
	"VARIANCE": true, "VAR_SAMP": true, "VAR_POP": true,
	"STDDEV": true, "STDDEV_SAMP": true, "STDDEV_POP": true,
	"SKEWNESS": true, "KURTOSIS": true,
	"COVAR_SAMP": true, "COVAR_POP": true, "CORR": true,
	"REGR_COUNT": true, "REGR_SLOPE": true, "REGR_INTERCEPT": true, "REGR_R2": true,
	"APPROX_COUNT_DISTINCT": true,
}

type aggregateSpec struct {
	name     string
	args     []boundExpr
	filter   *boundExpr
	distinct bool
	typ      Type
}
type aggregateState struct {
	spec                        *aggregateSpec
	count                       int64
	value                       any
	set                         bool
	seen                        map[string]bool
	values                      []any
	meanX, meanY, m2X, m2Y, cov float64
	m3X, m4X                    float64
}

func (p *planner) bindAggregate(x *expression, b bindContext) (*aggregateSpec, error) {
	name := x.name
	raw := x.args
	star := len(raw) == 1 && raw[0].kind == "star"
	if star {
		if name != "COUNT" || x.distinct {
			return nil, failure(InvalidArgument, "%s does not accept star", name)
		}
		raw = nil
	}
	args, err := p.bindArgs(raw, b)
	if err != nil {
		return nil, err
	}
	arity := func(lo, hi int) error {
		if len(args) < lo || hi >= 0 && len(args) > hi {
			return failure(InvalidArgument, "%s expects %d to %d arguments", name, lo, hi)
		}
		return nil
	}
	t := Type{}
	switch name {
	case "COUNT":
		if !star {
			if err := arity(1, -1); err != nil {
				return nil, err
			}
		}
		t.Kind = LongKind
	case "COUNT_IF", "APPROX_COUNT_DISTINCT":
		if err := arity(1, 1); err != nil {
			return nil, err
		}
		t.Kind = LongKind
		if name == "COUNT_IF" {
			if err := requireBoolean(args[0].typ); err != nil {
				return nil, err
			}
		}
	case "SUM", "AVG", "MEAN":
		if err := arity(1, 1); err != nil {
			return nil, err
		}
		a := args[0].typ
		if !isNumeric(a.Kind) && a.Kind != NullKind && a.Kind != IntervalKind {
			return nil, typeMismatch(name, a)
		}
		if a.Kind == IntervalKind {
			t = a
			if name != "SUM" && a.Interval != calendarQualifier {
				first, _, _ := intervalRange(a.Interval)
				t.Interval = "day to second"
				if first < 2 {
					t.Interval = "year to month"
				}
			}
		} else if a.Kind == DecimalKind {
			if name == "SUM" {
				t = Type{Kind: DecimalKind, Precision: min(38, a.Precision+10), Scale: a.Scale}
			} else {
				t = Type{Kind: DecimalKind, Precision: min(38, a.Precision+4), Scale: min(38, a.Scale+4)}
			}
		} else if name == "SUM" && (isInteger(a.Kind) || a.Kind == NullKind) {
			t.Kind = LongKind
		} else {
			t.Kind = DoubleKind
		}
	case "MIN", "MAX", "ANY_VALUE":
		if err := arity(1, 1); err != nil {
			return nil, err
		}
		t = args[0].typ
	case "FIRST", "LAST":
		if err := arity(1, 2); err != nil {
			return nil, err
		}
		t = args[0].typ
	case "MIN_BY", "MAX_BY":
		if err := arity(2, 2); err != nil {
			return nil, err
		}
		t = args[0].typ
	case "COLLECT_LIST", "COLLECT_SET", "ARRAY_AGG":
		if err := arity(1, 1); err != nil {
			return nil, err
		}
		elem := args[0].typ
		t = Type{Kind: ArrayKind, Element: &elem}
	case "BOOL_AND", "BOOL_OR", "EVERY":
		if err := arity(1, 1); err != nil {
			return nil, err
		}
		if err := requireBoolean(args[0].typ); err != nil {
			return nil, err
		}
		t.Kind = BooleanKind
	case "BIT_AND", "BIT_OR", "BIT_XOR":
		if err := arity(1, 1); err != nil {
			return nil, err
		}
		if !isInteger(args[0].typ.Kind) {
			return nil, typeMismatch(name, args[0].typ)
		}
		t = args[0].typ
	default:
		n := 1
		if name == "COVAR_SAMP" || name == "COVAR_POP" || name == "CORR" || strings.HasPrefix(name, "REGR_") {
			n = 2
		}
		if err := arity(n, n); err != nil {
			return nil, err
		}
		for _, a := range args {
			if !isNumeric(a.typ.Kind) && a.typ.Kind != NullKind {
				return nil, typeMismatch(name, a.typ)
			}
		}
		t.Kind = DoubleKind
		if name == "REGR_COUNT" {
			t.Kind = LongKind
		}
	}
	spec := &aggregateSpec{name: name, args: args, distinct: x.distinct, typ: t}
	if x.filter != nil {
		f, err := p.bind(x.filter, b)
		if err != nil {
			return nil, err
		}
		if err := requireBoolean(f.typ); err != nil {
			return nil, err
		}
		spec.filter = &f
	}
	return spec, nil
}

func (s *aggregateSpec) state() *aggregateState {
	a := &aggregateState{spec: s}
	if s.distinct || s.name == "COLLECT_SET" || s.name == "APPROX_COUNT_DISTINCT" {
		a.seen = make(map[string]bool)
	}
	return a
}
func (a *aggregateState) add(e *execution, r Row) error {
	s := a.spec
	if s.filter != nil {
		v, err := s.filter.eval(e, r)
		if err != nil {
			return err
		}
		if v != true {
			return nil
		}
	}
	vals := make(Row, len(s.args))
	for i, x := range s.args {
		v, err := x.eval(e, r)
		if err != nil {
			return err
		}
		vals[i] = v
	}
	if s.distinct || s.name == "COLLECT_SET" || s.name == "APPROX_COUNT_DISTINCT" {
		for _, v := range vals {
			if v == nil {
				return nil
			}
		}
		key := valueKey(vals)
		if a.seen[key] {
			return nil
		}
		a.seen[key] = true
	}
	if len(vals) == 0 {
		a.count++
		return nil
	}
	v := vals[0]
	switch s.name {
	case "COUNT", "APPROX_COUNT_DISTINCT":
		for _, x := range vals {
			if x == nil {
				return nil
			}
		}
		a.count++
	case "COUNT_IF":
		if v == true {
			a.count++
		}
	case "FIRST", "LAST", "ANY_VALUE":
		ignore := s.name == "ANY_VALUE"
		if len(vals) > 1 && vals[1] != nil {
			ignore = vals[1] == true
		}
		if ignore && v == nil {
			return nil
		}
		if !a.set || s.name == "LAST" {
			a.value, a.set = copyValue(v), true
		}
	case "COLLECT_LIST", "COLLECT_SET", "ARRAY_AGG":
		if v != nil {
			a.values = append(a.values, copyValue(v))
		}
	case "MIN", "MAX":
		if v == nil {
			return nil
		}
		if !a.set {
			a.value, a.set = copyValue(v), true
			return nil
		}
		c, err := compareValues(v, a.value, s.typ)
		if err != nil {
			return err
		}
		if s.name == "MIN" && c < 0 || s.name == "MAX" && c > 0 {
			a.value = copyValue(v)
		}
	case "MIN_BY", "MAX_BY":
		if vals[1] == nil {
			return nil
		}
		if !a.set {
			a.value, a.set = copyRow(vals), true
			return nil
		}
		old, err := valueAs[Row](a.value)
		if err != nil {
			return err
		}
		if len(old) < 2 {
			return failure(InvalidOperation, "invalid by-aggregate state")
		}
		c, err := compareValues(vals[1], old[1], s.args[1].typ)
		if err != nil {
			return err
		}
		if s.name == "MIN_BY" && c <= 0 || s.name == "MAX_BY" && c >= 0 {
			a.value = copyRow(vals)
		}
	case "SUM", "AVG", "MEAN":
		if v == nil {
			return nil
		}
		if s.typ.Kind == IntervalKind {
			n, err := castAs[Interval](v, s.typ)
			if err != nil {
				return err
			}
			if a.set {
				previous, err := valueAs[Interval](a.value)
				if err != nil {
					return err
				}
				n, err = intervalBinary("+", previous, n, s.typ)
				if err != nil {
					return err
				}
			}
			a.value, a.set = n, true
		} else if s.name == "SUM" {
			n, err := castValue(v, s.typ)
			if err != nil {
				return err
			}
			if a.set {
				n, err = numericBinary("+", a.value, n, s.typ)
				if err != nil {
					return err
				}
			}
			a.value, a.set = n, true
		} else if s.typ.Kind == DecimalKind {
			rat, err := asRat(v)
			if err != nil {
				return err
			}
			if !a.set {
				a.value = new(big.Rat)
				a.set = true
			}
			sum, err := valueAs[*big.Rat](a.value)
			if err != nil {
				return err
			}
			sum.Add(sum, rat)
		} else {
			n, err := castAs[float64](v, Type{Kind: DoubleKind})
			if err != nil {
				return err
			}
			if !a.set {
				a.value = float64(0)
				a.set = true
			}
			sum, err := valueAs[float64](a.value)
			if err != nil {
				return err
			}
			a.value = sum + n
		}
		a.count++
	case "BOOL_AND", "BOOL_OR", "EVERY":
		if v == nil {
			return nil
		}
		b, ok := v.(bool)
		if !ok {
			return failure(InvalidArgument, "boolean aggregate requires boolean")
		}
		if !a.set {
			a.value, a.set = b, true
		} else {
			previous, err := valueAs[bool](a.value)
			if err != nil {
				return err
			}
			if s.name == "BOOL_OR" {
				a.value = previous || b
			} else {
				a.value = previous && b
			}
		}
	case "BIT_AND", "BIT_OR", "BIT_XOR":
		if v == nil {
			return nil
		}
		n, err := castAs[int64](v, Type{Kind: LongKind})
		if err != nil {
			return err
		}
		if !a.set {
			a.value, a.set = n, true
			return nil
		}
		x, err := valueAs[int64](a.value)
		if err != nil {
			return err
		}
		y := n
		switch s.name {
		case "BIT_AND":
			x &= y
		case "BIT_OR":
			x |= y
		default:
			x ^= y
		}
		a.value = x
	default:
		if v == nil || len(vals) > 1 && vals[1] == nil {
			return nil
		}
		x, err := castAs[float64](v, Type{Kind: DoubleKind})
		if err != nil {
			return err
		}
		if s.name == "SKEWNESS" || s.name == "KURTOSIS" {
			a.count++
			delta := x - a.meanX
			deltaN := delta / float64(a.count)
			a.meanX += deltaN
			m2 := a.m2X + delta*(delta-deltaN)
			m3 := a.m3X - 3*deltaN*m2 + delta*(delta*delta-deltaN*deltaN)
			if s.name == "KURTOSIS" {
				a.m4X += -4*deltaN*m3 - 6*deltaN*deltaN*m2 + delta*(delta*delta*delta-deltaN*deltaN*deltaN)
			}
			a.m2X, a.m3X = m2, m3
			return nil
		}
		z := x
		if len(vals) > 1 {
			w, err := castAs[float64](vals[1], Type{Kind: DoubleKind})
			if err != nil {
				return err
			}
			z = w
		}
		a.count++
		dx, dy := x-a.meanX, z-a.meanY
		a.meanX += dx / float64(a.count)
		a.meanY += dy / float64(a.count)
		a.m2X += dx * (x - a.meanX)
		a.m2Y += dy * (z - a.meanY)
		a.cov += dx * (z - a.meanY)
	}
	return nil
}
func (a *aggregateState) result() (any, error) {
	switch a.spec.name {
	case "COUNT", "COUNT_IF", "APPROX_COUNT_DISTINCT", "REGR_COUNT":
		return a.count, nil
	case "COLLECT_LIST", "COLLECT_SET", "ARRAY_AGG":
		if a.values == nil {
			return []any{}, nil
		}
		return a.values, nil
	case "MIN_BY", "MAX_BY":
		if !a.set {
			return nil, nil
		}
		row, err := valueAs[Row](a.value)
		if err != nil {
			return nil, err
		}
		if len(row) == 0 {
			return nil, failure(InvalidOperation, "invalid by-aggregate state")
		}
		return row[0], nil
	case "AVG", "MEAN":
		if a.count == 0 {
			return nil, nil
		}
		if a.spec.typ.Kind == IntervalKind {
			value, err := valueAs[Interval](a.value)
			if err != nil {
				return nil, err
			}
			return scaleInterval(value, a.count, true)
		}
		if a.spec.typ.Kind == DecimalKind {
			sum, err := valueAs[*big.Rat](a.value)
			if err != nil {
				return nil, err
			}
			r := new(big.Rat).Quo(sum, new(big.Rat).SetInt64(a.count))
			return castValue(decimalFrom(roundRat(r, a.spec.typ.Scale), a.spec.typ.Scale), a.spec.typ)
		}
		sum, err := valueAs[float64](a.value)
		if err != nil {
			return nil, err
		}
		return sum / float64(a.count), nil
	case "SKEWNESS", "KURTOSIS":
		if a.count == 0 || a.m2X == 0 {
			return nil, nil
		}
		n := float64(a.count)
		if a.spec.name == "SKEWNESS" {
			return math.Sqrt(n) * a.m3X / math.Sqrt(a.m2X*a.m2X*a.m2X), nil
		}
		return n*a.m4X/(a.m2X*a.m2X) - 3, nil
	case "VARIANCE", "VAR_SAMP", "VAR_POP", "STDDEV", "STDDEV_SAMP", "STDDEV_POP", "COVAR_SAMP", "COVAR_POP", "CORR", "REGR_SLOPE", "REGR_INTERCEPT", "REGR_R2":
		if a.count == 0 {
			return nil, nil
		}
		n := float64(a.count)
		switch a.spec.name {
		case "VAR_POP":
			return a.m2X / n, nil
		case "STDDEV_POP":
			return math.Sqrt(a.m2X / n), nil
		case "COVAR_POP":
			return a.cov / n, nil
		case "CORR":
			if a.count < 2 || a.m2X == 0 || a.m2Y == 0 {
				return nil, nil
			}
			return a.cov / math.Sqrt(a.m2X*a.m2Y), nil
		case "REGR_SLOPE", "REGR_INTERCEPT", "REGR_R2":
			if a.m2Y == 0 {
				return nil, nil
			}
			slope := a.cov / a.m2Y
			if a.spec.name == "REGR_SLOPE" {
				return slope, nil
			}
			if a.spec.name == "REGR_INTERCEPT" {
				return a.meanX - slope*a.meanY, nil
			}
			if a.m2X == 0 {
				return float64(1), nil
			}
			return a.cov * a.cov / (a.m2X * a.m2Y), nil
		}
		if a.count < 2 {
			return nil, nil
		}
		switch a.spec.name {
		case "COVAR_SAMP":
			return a.cov / (n - 1), nil
		case "STDDEV", "STDDEV_SAMP":
			return math.Sqrt(a.m2X / (n - 1)), nil
		default:
			return a.m2X / (n - 1), nil
		}
	default:
		if !a.set {
			return nil, nil
		}
		return a.value, nil
	}
}

func walkExpression(x *expression, visit func(*expression)) {
	if x == nil {
		return
	}
	visit(x)
	for _, a := range x.args {
		walkExpression(a, visit)
	}
	walkExpression(x.filter, visit)
	if x.window != nil {
		for _, a := range x.window.partition {
			walkExpression(a, visit)
		}
		for _, a := range x.window.order {
			walkExpression(a.expr, visit)
		}
	}
}
func hasAggregate(xs []*expression) bool {
	found := false
	for _, x := range xs {
		walkExpression(x, func(a *expression) {
			if a.kind == "call" && a.window == nil && (aggregateNames[a.name] || a.name == "GROUPING" || a.name == "GROUPING_ID") {
				found = true
			}
		})
	}
	return found
}

func groupingSets(group []*expression, explicit [][]*expression) ([][]*expression, error) {
	if len(explicit) > 0 {
		return explicit, nil
	}
	sets := [][]*expression{{}}
	for _, x := range group {
		choices := [][]*expression{{x}}
		if x.kind == "call" && (x.name == "ROLLUP" || x.name == "CUBE") {
			choices = nil
			if x.name == "ROLLUP" {
				for n := len(x.args); n >= 0; n-- {
					choices = append(choices, x.args[:n])
				}
			} else {
				if len(x.args) > 12 {
					return nil, failure(InvalidArgument, "CUBE supports at most 12 expressions")
				}
				for mask := (1 << len(x.args)) - 1; mask >= 0; mask-- {
					var c []*expression
					for i, a := range x.args {
						if mask&(1<<(len(x.args)-1-i)) != 0 {
							c = append(c, a)
						}
					}
					choices = append(choices, c)
				}
			}
		}
		if len(sets)*len(choices) > 4096 {
			return nil, failure(InvalidArgument, "too many grouping sets")
		}
		var next [][]*expression
		for _, s := range sets {
			for _, c := range choices {
				n := append([]*expression(nil), s...)
				n = append(n, c...)
				next = append(next, n)
			}
		}
		sets = next
	}
	return sets, nil
}

type groupState struct {
	values Row
	aggs   []*aggregateState
	mask   int64
}

func (p *planner) groupPlan(input *plan, group []*expression, explicit [][]*expression, targets []*expression, b bindContext) (*plan, bindContext, error) {
	sets, err := groupingSets(group, explicit)
	if err != nil {
		return nil, b, err
	}
	var keys []*expression
	index := make(map[string]int)
	for _, set := range sets {
		for _, x := range set {
			k := expressionKey(x)
			if _, ok := index[k]; !ok {
				index[k] = len(keys)
				keys = append(keys, x)
			}
		}
	}
	if len(keys) > 63 {
		return nil, b, failure(InvalidArgument, "at most 63 grouping expressions are supported")
	}
	groupExprs, err := p.bindArgs(keys, b)
	if err != nil {
		return nil, b, err
	}
	setIndexes := make([][]int, len(sets))
	for i, set := range sets {
		for _, x := range set {
			setIndexes[i] = append(setIndexes[i], index[expressionKey(x)])
		}
	}
	var aggExprs []*expression
	var grouping []*expression
	seen := make(map[*expression]bool)
	for _, target := range targets {
		walkExpression(target, func(x *expression) {
			if x.kind != "call" || x.window != nil || seen[x] {
				return
			}
			if aggregateNames[x.name] {
				seen[x] = true
				aggExprs = append(aggExprs, x)
			}
			if x.name == "GROUPING" || x.name == "GROUPING_ID" {
				seen[x] = true
				grouping = append(grouping, x)
			}
		})
	}
	specs := make([]*aggregateSpec, len(aggExprs))
	post := bindContext{scope: &scope{parent: b.scope.parent}, ctes: b.ctes, replacements: make(map[*expression]boundExpr), groups: make(map[string]boundExpr)}
	for i, x := range keys {
		s := slot(i, groupExprs[i].typ)
		post.groups[expressionKey(x)] = s
		if x.kind == "column" {
			last := x.path[len(x.path)-1]
			post.groups[expressionKey(&expression{kind: "column", path: []string{last}})] = s
			for _, f := range b.scope.fields {
				if equalName(f.Name, last) && len(f.qualifier) > 0 {
					path := append(append([]string(nil), f.qualifier...), last)
					post.groups[expressionKey(&expression{kind: "column", path: path})] = s
				}
			}
		}
	}
	fields := make([]field, 0, len(keys)+len(aggExprs)+1)
	for i, t := range groupExprs {
		fields = append(fields, field{Column: Column{Name: fmt.Sprintf("_group%d", i), Type: t.typ, Nullable: true}})
	}
	for i, x := range aggExprs {
		spec, err := p.bindAggregate(x, b)
		if err != nil {
			return nil, b, err
		}
		specs[i] = spec
		post.replacements[x] = slot(len(keys)+i, spec.typ)
		fields = append(fields, field{Column: Column{Name: fmt.Sprintf("_agg%d", i), Type: spec.typ, Nullable: true}})
	}
	maskIndex := len(keys) + len(specs)
	fields = append(fields, field{Column: Column{Name: "_grouping", Type: Type{Kind: LongKind}}})
	for _, x := range grouping {
		if x.name == "GROUPING" && len(x.args) != 1 {
			return nil, b, failure(InvalidArgument, "GROUPING requires one expression")
		}
		positions := make([]int, 0, len(x.args))
		if len(x.args) == 0 {
			for i := range keys {
				positions = append(positions, i)
			}
		} else {
			for _, a := range x.args {
				i, ok := index[expressionKey(a)]
				if !ok {
					return nil, b, failure(InvalidArgument, "grouping argument is not a grouping key")
				}
				positions = append(positions, i)
			}
		}
		pos := append([]int(nil), positions...)
		post.replacements[x] = boundExpr{Type{Kind: LongKind}, func(_ *execution, r Row) (any, error) {
			mask, err := valueAs[int64](r[maskIndex])
			if err != nil {
				return nil, err
			}
			var out int64
			for _, i := range pos {
				out = out<<1 | (mask >> (len(keys) - 1 - i) & 1)
			}
			return out, nil
		}}
	}
	result := &plan{fields: fields, label: "Aggregate", children: []*plan{input}, open: func(e *execution) (RowIterator, error) {
		it, err := input.run(e)
		if err != nil {
			return nil, err
		}
		closer := &rowCloser{rows: it}
		defer func() { _ = closer.Close() }()
		lease := e.lease()
		ready := false
		defer func() {
			if !ready {
				lease.close()
			}
		}()
		var ordered []*groupState
		byKey := make(map[string]*groupState)
		create := func(set int, values Row, mask int64) (*groupState, error) {
			key := fmt.Sprintf("%d:%s", set, valueKey(values))
			if g := byKey[key]; g != nil {
				return g, nil
			}
			if err := lease.add(int64(len(key)) + estimateRow(values) + 64 + int64(len(specs))*96); err != nil {
				return nil, err
			}
			g := &groupState{values: copyRow(values), mask: mask, aggs: make([]*aggregateState, len(specs))}
			for i, s := range specs {
				g.aggs[i] = s.state()
			}
			byKey[key] = g
			ordered = append(ordered, g)
			return g, nil
		}
		for i, set := range setIndexes {
			if len(set) == 0 {
				if _, err := create(i, make(Row, len(keys)), int64((uint64(1)<<len(keys))-1)); err != nil {
					return nil, err
				}
			}
		}
		for {
			if err := e.ctx.Err(); err != nil {
				return nil, err
			}
			row, err := it.Next()
			if isEOF(err) {
				break
			}
			if err != nil {
				return nil, err
			}
			values := make(Row, len(keys))
			for i, x := range groupExprs {
				values[i], err = x.eval(e, row)
				if err != nil {
					return nil, err
				}
			}
			for i, set := range setIndexes {
				v := make(Row, len(keys))
				mask := int64((uint64(1) << len(keys)) - 1)
				for _, j := range set {
					v[j] = values[j]
					mask &^= 1 << (len(keys) - 1 - j)
				}
				g, err := create(i, v, mask)
				if err != nil {
					return nil, err
				}
				for _, a := range g.aggs {
					if a.spec.distinct || a.spec.name == "COLLECT_LIST" || a.spec.name == "COLLECT_SET" || a.spec.name == "ARRAY_AGG" {
						if err := lease.add(estimateRow(row) + 32); err != nil {
							return nil, err
						}
					}
					if err := a.add(e, row); err != nil {
						return nil, err
					}
				}
			}
		}
		if err := closer.Close(); err != nil {
			return nil, err
		}
		rows := make([]Row, len(ordered))
		for i, g := range ordered {
			row := append(Row(nil), g.values...)
			for _, a := range g.aggs {
				v, err := a.result()
				if err != nil {
					return nil, err
				}
				row = append(row, v)
			}
			rows[i] = append(row, g.mask)
		}
		ready = true
		return &leasedRows{RowIterator: &sliceRows{ctx: e.ctx, rows: rows}, lease: lease}, nil
	}}
	return result, post, nil
}
