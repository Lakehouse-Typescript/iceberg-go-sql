package icebergsql

import "strings"

func localColumn(fields []field, path []string) (int, bool) {
	if len(path) == 0 {
		return 0, false
	}
	found := -1
	for i, f := range fields {
		match := len(path) == 1 && !f.hidden && equalName(f.Name, path[0])
		if len(path) > 1 && f.hasQualifier(path[:len(path)-1]) && equalName(f.Name, path[len(path)-1]) {
			match = true
		}
		if match {
			if found >= 0 {
				return 0, false
			}
			found = i
		}
	}
	return found, found >= 0
}

func optimizeScan(input *plan, s *selectCore, order []sortItem, params []any) {
	if input.scan == nil {
		return
	}
	needed := make(map[int]bool)
	all := false
	var visit func(*expression, bool)
	visit = func(x *expression, countStar bool) {
		if x == nil {
			return
		}
		if x.query != nil {
			all = true
			return
		}
		switch x.kind {
		case "column":
			i, ok := localColumn(input.fields, x.path)
			if !ok {
				// A nested field still requires its containing column.
				i, ok = localColumn(input.fields, x.path[:1])
			}
			if ok {
				needed[i] = true
			} else {
				all = true
			}
		case "star":
			if !countStar {
				all = true
			}
		}
		for _, a := range x.args {
			visit(a, x.kind == "call" && x.name == "COUNT")
		}
		visit(x.filter, false)
		if x.window != nil {
			for _, a := range x.window.partition {
				visit(a, false)
			}
			for _, a := range x.window.order {
				visit(a.expr, false)
			}
		}
	}
	for _, i := range s.items {
		visit(i.expr, false)
	}
	visit(s.where, false)
	visit(s.having, false)
	for _, x := range s.group {
		visit(x, false)
	}
	for _, set := range s.groupSets {
		for _, x := range set {
			visit(x, false)
		}
	}
	for _, o := range order {
		visit(o.expr, false)
	}
	if !all {
		cols := make([]int, 0, len(needed))
		for i := range input.fields {
			if needed[i] {
				cols = append(cols, i)
			}
		}
		input.scan.columns = cols
	}
	input.scan.filter = scanPredicate(s.where, input.fields, params)
}

func scanConstant(x *expression, params []any) (any, bool) {
	if x == nil {
		return nil, false
	}
	if x.kind == "literal" {
		return x.value, true
	}
	if x.kind == "parameter" {
		n, ok := x.value.(int)
		if ok && n > 0 && n <= len(params) {
			return params[n-1], true
		}
	}
	return nil, false
}

func scanPredicate(x *expression, fields []field, params []any) *Predicate {
	if x == nil {
		return nil
	}
	if x.kind == "test" && (x.name == "IS NULL" || x.name == "IS NOT NULL") && x.args[0].kind == "column" {
		i, ok := localColumn(fields, x.args[0].path)
		if !ok {
			return nil
		}
		return &Predicate{Op: x.name, Column: i}
	}
	if x.kind == "between" && x.name == "BETWEEN" {
		a := &expression{kind: "binary", name: ">=", args: []*expression{x.args[0], x.args[1]}}
		b := &expression{kind: "binary", name: "<=", args: []*expression{x.args[0], x.args[2]}}
		return scanPredicate(&expression{kind: "binary", name: "AND", args: []*expression{a, b}}, fields, params)
	}
	if x.kind == "in" && x.name == "IN" && x.query == nil && len(x.args) > 1 {
		var children []*Predicate
		for _, v := range x.args[1:] {
			q := scanPredicate(&expression{kind: "binary", name: "=", args: []*expression{x.args[0], v}}, fields, params)
			if q == nil {
				return nil
			}
			children = append(children, q)
		}
		return &Predicate{Op: "OR", Children: children}
	}
	if x.kind != "binary" {
		return nil
	}
	if x.name == "AND" || x.name == "OR" {
		a, b := scanPredicate(x.args[0], fields, params), scanPredicate(x.args[1], fields, params)
		if a == nil || b == nil {
			if x.name == "AND" {
				if a != nil {
					return a
				}
				return b
			}
			return nil
		}
		return &Predicate{Op: x.name, Children: []*Predicate{a, b}}
	}
	op := x.name
	switch op {
	case "=", "!=", "<>", "<", "<=", ">", ">=", "<=>":
	default:
		return nil
	}
	col, val := x.args[0], x.args[1]
	if col.kind != "column" && val.kind == "column" {
		col, val = val, col
		switch op {
		case "<":
			op = ">"
		case "<=":
			op = ">="
		case ">":
			op = "<"
		case ">=":
			op = "<="
		}
	}
	if col.kind != "column" {
		return nil
	}
	i, ok := localColumn(fields, col.path)
	if !ok {
		return nil
	}
	v, ok := scanConstant(val, params)
	if !ok || v == nil {
		return nil
	}
	typ := fields[i].Type
	if typ.Kind == ArrayKind || typ.Kind == MapKind || typ.Kind == StructKind || typ.Kind == BinaryKind {
		return nil
	}
	cast, err := castValue(v, typ)
	if err != nil {
		return nil
	}
	other := val.typ
	if val.kind == "parameter" {
		other = valueType(v)
	}
	common, err := commonType(typ, other)
	if err != nil {
		return nil
	}
	// A comparison may coerce the column itself. Filtering its original
	// representation could then discard rows that compare equal in SQL.
	if common.Kind != typ.Kind && (typ.Kind != IntKind || common.Kind != LongKind) {
		return nil
	}
	if typ.Kind == DecimalKind && common.String() != typ.String() {
		return nil
	}
	n, err := compareValues(v, cast, common)
	if err != nil || n != 0 {
		return nil
	}
	if op == "!=" {
		op = "<>"
	}
	return &Predicate{Op: strings.ToUpper(op), Column: i, Value: cast}
}

// exactMutationPredicate accepts predicates whose true rows can be
// represented exactly by the Iceberg mutation filter.
func exactMutationPredicate(x *expression, fields []field, params []any) *Predicate {
	if x == nil {
		return nil
	}
	if x.kind == "between" && x.name == "BETWEEN" && len(x.args) == 3 {
		lower := &expression{kind: "binary", name: ">=", args: []*expression{x.args[0], x.args[1]}}
		upper := &expression{kind: "binary", name: "<=", args: []*expression{x.args[0], x.args[2]}}
		return exactMutationPredicate(&expression{kind: "binary", name: "AND", args: []*expression{lower, upper}}, fields, params)
	}
	if x.kind == "in" && x.name == "IN" && x.query == nil && len(x.args) > 1 {
		children := make([]*Predicate, 0, len(x.args)-1)
		for _, value := range x.args[1:] {
			child := exactMutationPredicate(&expression{kind: "binary", name: "=", args: []*expression{x.args[0], value}}, fields, params)
			if child == nil {
				return nil
			}
			children = append(children, child)
		}
		if len(children) == 1 {
			return children[0]
		}
		return &Predicate{Op: "OR", Children: children}
	}
	if x.kind == "binary" && (x.name == "AND" || x.name == "OR") {
		left := exactMutationPredicate(x.args[0], fields, params)
		right := exactMutationPredicate(x.args[1], fields, params)
		if left == nil || right == nil {
			return nil
		}
		return &Predicate{Op: x.name, Children: []*Predicate{left, right}}
	}
	if x.kind == "binary" {
		col, value := x.args[0], x.args[1]
		if col.kind != "column" {
			col, value = value, col
		}
		v, ok := scanConstant(value, params)
		i, columnOK := localColumn(fields, col.path)
		if !ok || col.kind != "column" || !columnOK {
			return nil
		}
		switch fields[i].Type.Kind {
		case IntKind, LongKind:
			if _, ok := v.(int64); !ok {
				return nil
			}
		case StringKind:
			if _, ok := v.(string); !ok {
				return nil
			}
		default:
			return nil
		}
	} else if x.kind != "test" || (x.name != "IS NULL" && x.name != "IS NOT NULL") {
		return nil
	}
	p := scanPredicate(x, fields, params)
	if p == nil || !mutationColumnSupports(fields[p.Column].Type.Kind, p.Op, p.Value) {
		return nil
	}
	return p
}
