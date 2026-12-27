package icebergsql

import (
	"context"
	"errors"
	"math"
	"reflect"
	"testing"
)

func TestArraySetFunctions(t *testing.T) {
	s := NewSession()
	for _, tc := range []struct {
		sql  string
		want Row
	}{
		{"SELECT array_distinct(array(1, 2, 1, NULL, NULL, 3)), array_distinct(array()), array_distinct(CAST(NULL AS ARRAY<INT>))",
			Row{[]any{int64(1), int64(2), nil, int64(3)}, []any{}, nil}},
		{"SELECT array_union(array(2, 1, NULL, 2), array(1, 3, NULL, 4)), array_intersect(array(2, 1, NULL, 2), array(NULL, 2, 4)), array_except(array(2, 1, NULL, 2), array(NULL, 2, 4))",
			Row{[]any{int64(2), int64(1), nil, int64(3), int64(4)}, []any{int64(2), nil}, []any{int64(1)}}},
		{"SELECT array_union(array(1, 2), array(2.0D, 3.0D)), array_intersect(array(1, 2), array(2.0D, 3.0D)), array_except(array(1, 2), array(2.0D, 3.0D))",
			Row{[]any{float64(1), float64(2), float64(3)}, []any{float64(2)}, []any{float64(1)}}},
		{"SELECT arrays_overlap(array(1, NULL), array(2)), arrays_overlap(array(1, NULL), array(1)), arrays_overlap(array(), array(NULL)), arrays_overlap(array(NULL), array(NULL)), arrays_overlap(array(1), array(2))",
			Row{nil, true, false, nil, false}},
		{"SELECT array_distinct(array(array(1,2), array(1,2), array(3,NULL))), array_intersect(array(array(1,NULL),array(2)),array(array(1,NULL)))",
			Row{[]any{[]any{int64(1), int64(2)}, []any{int64(3), nil}}, []any{[]any{int64(1), nil}}}},
		{"SELECT array_union(CAST(NULL AS ARRAY<INT>), array(1)), array_except(array(1,1), array()), arrays_overlap(CAST(NULL AS ARRAY<INT>), array())",
			Row{nil, []any{int64(1)}, nil}},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			r, err := s.Query(context.Background(), tc.sql)
			if err != nil || !reflect.DeepEqual(r.Rows, []Row{tc.want}) {
				t.Fatalf("got %#v, %v, want %#v", r, err, tc.want)
			}
		})
	}
	r, err := s.Query(context.Background(), "SELECT array_distinct(array(CAST(? AS DOUBLE), CAST(? AS DOUBLE), CAST(? AS DOUBLE), CAST(? AS DOUBLE))), arrays_overlap(array(CAST(? AS DOUBLE)), array(CAST(? AS DOUBLE)))", math.Copysign(0, -1), float64(0), math.NaN(), math.NaN(), math.NaN(), math.NaN())
	if err != nil {
		t.Fatal(err)
	}
	a := testType[[]any](t, r.Rows[0][0])
	if len(a) != 2 || math.Signbit(testType[float64](t, a[0])) || !math.IsNaN(testType[float64](t, a[1])) || r.Rows[0][1] != true {
		t.Fatalf("floating set values: %#v", r.Rows)
	}
}

func TestArraySetErrorsAndLimits(t *testing.T) {
	s := NewSession()
	for _, sql := range []string{
		"SELECT array_distinct()", "SELECT array_union(array(1))",
		"SELECT array_except(1, array(1))", "SELECT array_distinct(array(map(1, 2)))",
		"SELECT arrays_overlap(array(array(map(1, 2))), array(array(map(1, 2))))",
		"SELECT array_intersect(array(1), array(named_struct('x', 1)))",
	} {
		if _, err := s.Query(context.Background(), sql); err == nil {
			t.Errorf("%s: expected an error", sql)
		}
	}
	limits := DefaultLimits()
	limits.MaxWorkingMemoryBytes = 32
	bounded, err := NewSessionWithLimits(limits)
	if err != nil {
		t.Fatal(err)
	}
	_, err = bounded.Query(context.Background(), "SELECT array_distinct(array(1, 2))")
	var limit *LimitError
	if !errors.As(err, &limit) {
		t.Fatalf("expected a memory limit, got %v", err)
	}
	for _, name := range []string{"ARRAY_INTERSECT", "ARRAY_EXCEPT"} {
		value, err := evaluateArraySet(&execution{budget: &queryBudget{limits: limits}}, name, Type{Kind: IntKind}, [][]any{{}, {int64(1), int64(2)}})
		if err != nil || !reflect.DeepEqual(value, []any{}) {
			t.Fatalf("%s with empty input: %#v, %v", name, value, err)
		}
	}
}

func TestArraySetNestedStructsAndNulls(t *testing.T) {
	r, err := NewSession().Query(context.Background(), `
		SELECT array_distinct(array(named_struct('x', 1), named_struct('x', 1), named_struct('x', 2))),
		       array_distinct(NULL), array_union(NULL, array(1))`)
	want := []Row{{[]any{StructValue{int64(1)}, StructValue{int64(2)}}, nil, nil}}
	if err != nil || !reflect.DeepEqual(r.Rows, want) {
		t.Fatalf("got %#v, %v, want %#v", r, err, want)
	}
	if _, err := NewSession().Query(context.Background(), "SELECT array_distinct(array(named_struct('x', map(1, 2))))"); !IsCode(err, InvalidArgument) {
		t.Fatalf("nested map: %v", err)
	}
}

func TestArraySetEvaluationFailures(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	elem := Type{Kind: IntKind}
	for _, tc := range []struct {
		name   string
		exec   *execution
		values [][]any
		want   error
	}{
		{"ARRAY_DISTINCT", &execution{ctx: ctx}, [][]any{{int64(1)}}, context.Canceled},
		{"ARRAY_INTERSECT", &execution{ctx: ctx}, [][]any{{int64(1)}, {int64(1)}}, context.Canceled},
	} {
		if _, err := evaluateArraySet(tc.exec, tc.name, elem, tc.values); !errors.Is(err, tc.want) {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
	if _, err := evaluateArraySet(nil, "ARRAY_DISTINCT", elem, [][]any{{"bad"}}); !IsCode(err, InvalidCast) {
		t.Fatalf("invalid element: %v", err)
	}
	for _, tc := range []struct {
		name   string
		limit  int64
		values [][]any
	}{
		{"ARRAY_INTERSECT", 1, [][]any{{int64(1)}, {int64(1)}}},
		{"ARRAY_DISTINCT", 70, [][]any{{int64(1)}}},
	} {
		e := &execution{budget: &queryBudget{limits: Limits{MaxWorkingMemoryBytes: tc.limit}}}
		if _, err := evaluateArraySet(e, tc.name, elem, tc.values); !IsCode(err, LimitExceeded) {
			t.Errorf("%s with limit %d: %v", tc.name, tc.limit, err)
		}
	}
}

func TestArraySetUsesOneIndex(t *testing.T) {
	elem := Type{Kind: IntKind}
	many := make([]any, 1024)
	for i := range many {
		many[i] = int64(i)
	}
	for _, tc := range []struct {
		name        string
		left, right []any
		want        any
	}{
		{"ARRAYS_OVERLAP", []any{int64(0)}, many, true},
		{"ARRAYS_OVERLAP", many, []any{int64(1023)}, true},
		{"ARRAYS_OVERLAP", []any{nil, int64(-1)}, many, nil},
		{"ARRAYS_OVERLAP", many, []any{nil, int64(-1)}, nil},
		{"ARRAYS_OVERLAP", []any{int64(-1)}, many, false},
		{"ARRAY_INTERSECT", []any{int64(3), int64(3), int64(1)}, []any{int64(3)}, []any{int64(3)}},
	} {
		budget := &queryBudget{limits: Limits{MaxWorkingMemoryBytes: 128}}
		got, err := evaluateArraySet(&execution{budget: budget}, tc.name, elem, [][]any{tc.left, tc.right})
		if err != nil || !reflect.DeepEqual(got, tc.want) || budget.memory != 0 {
			t.Errorf("%s lengths (%d, %d): got %v, %v, retained %d bytes; want %v", tc.name, len(tc.left), len(tc.right), got, err, budget.memory, tc.want)
		}
	}
}

func BenchmarkArraysOverlapSkewed(b *testing.B) {
	values := make([]any, 4096)
	for i := range values {
		values[i] = int64(i)
	}
	input := [][]any{{int64(0)}, values}
	b.ReportAllocs()
	for b.Loop() {
		if got, err := evaluateArraySet(nil, "ARRAYS_OVERLAP", Type{Kind: IntKind}, input); err != nil || got != true {
			b.Fatalf("got %v, %v", got, err)
		}
	}
}

func TestArraysOverlapCastOrder(t *testing.T) {
	s := NewSession()
	for _, values := range []string{"array(1)", "array(1, 2, 3)"} {
		// The right input is fully cast before the first left-side match.
		_, err := s.Query(context.Background(), "SELECT arrays_overlap("+values+", array('1', 'bad'))")
		if !IsCode(err, InvalidCast) {
			t.Errorf("right cast with %s: got %v, want InvalidCast", values, err)
		}
		result, err := s.Query(context.Background(), "SELECT arrays_overlap(array('1', 'bad'), "+values+")")
		if err != nil || !reflect.DeepEqual(result.Rows, []Row{{true}}) {
			t.Errorf("left match with %s: got %v, %v, want true", values, result, err)
		}
	}
}
