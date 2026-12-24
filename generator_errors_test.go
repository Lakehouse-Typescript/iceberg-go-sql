package icebergsql

import (
	"context"
	"errors"
	"testing"
)

func TestGeneratorInvalidValues(t *testing.T) {
	ctx := context.Background()
	elem := Type{Kind: StructKind, Fields: []Column{{Name: "x", Type: Type{Kind: IntKind}}}}
	layout := generatorLayout{kind: "INLINE", typ: Type{Kind: ArrayKind, Element: &elem}, width: 1}
	r := &generatorRows{env: &execution{ctx: ctx}, input: &failingRows{rows: []Row{{int64(1)}}},
		expr: constantBound([]any{"bad"}, layout.typ), layout: layout}
	if _, err := r.Next(); !IsCode(err, InvalidArgument) {
		t.Fatalf("invalid inline value: %v", err)
	}
	r = &generatorRows{env: &execution{ctx: ctx}, input: &failingRows{rows: []Row{{int64(1)}}},
		expr: constantBound("bad", Type{Kind: StringKind}), layout: layout}
	if _, err := r.Next(); !IsCode(err, InvalidArgument) {
		t.Fatalf("invalid collection: %v", err)
	}
	boom := errors.New("generator failed")
	r = &generatorRows{env: &execution{ctx: ctx}, input: &failingRows{rows: []Row{{int64(1)}}}, expr: failingBound(boom)}
	if _, err := r.Next(); !errors.Is(err, boom) {
		t.Fatalf("expression failure: %v", err)
	}
	if _, err := (&planner{}).generatorPlan(nil, nil, nil, nil, nil); !IsCode(err, InvalidOperation) {
		t.Fatalf("missing generator: %v", err)
	}
	for _, g := range []*generatorSpec{{name: "UNKNOWN"}, {name: "UNNEST"}, {name: "INLINE"}} {
		if _, _, err := generatorFields(g, Type{Kind: ArrayKind}); err == nil {
			t.Errorf("accepted generator %s without element type", g.name)
		}
	}
}
