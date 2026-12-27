package icebergsql

func arraySetOrderable(t Type) bool {
	switch t.Kind {
	case MapKind, VariantKind:
		return false
	case ArrayKind:
		return t.Element != nil && arraySetOrderable(*t.Element)
	case StructKind:
		for _, field := range t.Fields {
			if !arraySetOrderable(field.Type) {
				return false
			}
		}
	}
	return true
}

// canonicalSetValue receives a cast value, whose nested containers are copies.
func canonicalSetValue(v any) any {
	switch x := v.(type) {
	case float64:
		if x == 0 {
			return float64(0)
		}
	case []any:
		for i := range x {
			x[i] = canonicalSetValue(x[i])
		}
	case StructValue:
		for i := range x {
			x[i] = canonicalSetValue(x[i])
		}
	}
	return v
}

func bindArraySet(name string, args []boundExpr) (boundExpr, error) {
	want := 2
	if name == "ARRAY_DISTINCT" {
		want = 1
	}
	if len(args) != want {
		return boundExpr{}, failure(InvalidArgument, "%s expects %d arguments", name, want)
	}
	elem := Type{Kind: NullKind}
	for _, arg := range args {
		if arg.typ.Kind == NullKind {
			continue
		}
		if arg.typ.Kind != ArrayKind || arg.typ.Element == nil {
			return boundExpr{}, failure(InvalidArgument, "%s requires arrays", name)
		}
		var err error
		elem, err = commonType(elem, *arg.typ.Element)
		if err != nil {
			return boundExpr{}, err
		}
	}
	if !arraySetOrderable(elem) {
		return boundExpr{}, failure(InvalidArgument, "%s requires orderable elements", name)
	}
	result := Type{Kind: ArrayKind, Element: &elem}
	evaluate := evaluateArraySet
	if name == "ARRAYS_OVERLAP" {
		result = Type{Kind: BooleanKind}
		// A match short-circuits the probe side. Keep casts on their original
		// sides so changing array lengths cannot hide or introduce a cast error.
		if args[0].typ.String() != args[1].typ.String() {
			evaluate = evaluateArraySetInOrder
		}
	}
	return boundExpr{result, func(e *execution, row Row) (any, error) {
		arrays := make([][]any, len(args))
		for i, arg := range args {
			v, err := arg.eval(e, row)
			if err != nil || v == nil {
				return nil, err
			}
			a, ok := v.([]any)
			if !ok {
				return nil, failure(InvalidArgument, "%s requires arrays", name)
			}
			arrays[i] = a
		}
		return evaluate(e, name, elem, arrays)
	}}, nil
}

func evaluateArraySet(e *execution, name string, elem Type, arrays [][]any) (any, error) {
	if name == "ARRAYS_OVERLAP" && len(arrays[0]) < len(arrays[1]) {
		arrays = [][]any{arrays[1], arrays[0]}
	}
	return evaluateArraySetInOrder(e, name, elem, arrays)
}

func evaluateArraySetInOrder(e *execution, name string, elem Type, arrays [][]any) (any, error) {
	if name == "ARRAYS_OVERLAP" && (len(arrays[0]) == 0 || len(arrays[1]) == 0) {
		return false, nil
	}
	if name == "ARRAY_INTERSECT" && (len(arrays[0]) == 0 || len(arrays[1]) == 0) ||
		name == "ARRAY_EXCEPT" && len(arrays[0]) == 0 {
		return []any{}, nil
	}
	lease := e.lease()
	defer lease.close()
	keyFor := func(v any) (any, string, error) {
		cast, err := castValue(v, elem)
		if err != nil {
			return nil, "", err
		}
		cast = canonicalSetValue(cast)
		return cast, valueKey(cast), nil
	}
	keys := make(map[string]struct{})
	insert := func(key string) error {
		if err := lease.add(64 + int64(len(key))); err != nil {
			return err
		}
		keys[key] = struct{}{}
		return nil
	}
	checkContext := func(i int) error {
		if i%1024 == 0 && e != nil && e.ctx != nil {
			return e.ctx.Err()
		}
		return nil
	}
	unknown := false
	if name == "ARRAY_INTERSECT" || name == "ARRAY_EXCEPT" || name == "ARRAYS_OVERLAP" {
		for i, v := range arrays[1] {
			if err := checkContext(i); err != nil {
				return nil, err
			}
			if name == "ARRAYS_OVERLAP" && v == nil {
				unknown = true
				continue
			}
			_, key, err := keyFor(v)
			if err != nil {
				return nil, err
			}
			if _, exists := keys[key]; exists {
				continue
			}
			if err := insert(key); err != nil {
				return nil, err
			}
		}
	}
	out := make([]any, 0)
	for index, a := range arrays {
		if index > 0 && name != "ARRAY_UNION" {
			break
		}
		for i, v := range a {
			if err := checkContext(i); err != nil {
				return nil, err
			}
			if name == "ARRAYS_OVERLAP" && v == nil {
				unknown = true
				continue
			}
			cast, key, err := keyFor(v)
			if err != nil {
				return nil, err
			}
			_, found := keys[key]
			switch name {
			case "ARRAYS_OVERLAP":
				if found {
					return true, nil
				}
				continue
			case "ARRAY_INTERSECT":
				if !found {
					continue
				}
				// Consume each matching key once, in left-hand order.
				delete(keys, key)
			default:
				// For EXCEPT the keys already include the values to exclude.
				if found {
					continue
				}
				if err := insert(key); err != nil {
					return nil, err
				}
			}
			if err := lease.add(16 + estimateValue(cast, 0)); err != nil {
				return nil, err
			}
			out = append(out, cast)
		}
	}
	if name == "ARRAYS_OVERLAP" {
		if unknown {
			return nil, nil
		}
		return false, nil
	}
	return out, nil
}
