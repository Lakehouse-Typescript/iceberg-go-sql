package icebergsql

import (
	"context"
	"errors"
	"math"
	"testing"
)

func TestWindowRangeBoundaryValues(t *testing.T) {
	e := &execution{ctx: context.Background()}
	integer := Type{Kind: LongKind}
	order := []boundSort{{expr: constantBound(nil, integer), desc: true}}
	parts := []windowRow{{order: Row{int64(3)}}, {order: Row{int64(2)}}, {order: Row{nil}}}
	frame := &boundWindowFrame{unit: "RANGE", start: boundFrame{kind: "PRECEDING", offset: ptrBound(int64(1))}, end: boundFrame{kind: "CURRENT ROW"}}
	w := windowBinding{order: order, frame: frame}
	for _, tc := range []struct {
		pos, start, end int
	}{{0, 0, 1}, {1, 0, 2}, {2, 2, 3}} {
		start, end, err := windowBounds(e, parts, tc.pos, []int{0, 1, 2}, []int{1, 2, 3}, w)
		if err != nil || start != tc.start || end != tc.end {
			t.Errorf("position %d: [%d,%d), %v", tc.pos, start, end, err)
		}
	}
	frame.start = boundFrame{kind: "CURRENT ROW"}
	frame.end = boundFrame{kind: "CURRENT ROW"}
	start, end, err := windowBounds(e, parts, 1, []int{0, 0, 2}, []int{2, 2, 3}, w)
	if err != nil || start != 0 || end != 2 {
		t.Fatalf("peer bounds: [%d,%d), %v", start, end, err)
	}
	frame.start = boundFrame{kind: "PRECEDING", offset: ptrBound(int64(1))}
	frame.end = boundFrame{kind: "CURRENT ROW"}
	for _, tc := range []struct {
		name   string
		rows   []windowRow
		offset any
		typ    Type
	}{
		{"invalid current", []windowRow{{order: Row{"bad"}}}, int64(1), integer},
		{"invalid other", []windowRow{{order: Row{int64(3)}}, {order: Row{"bad"}}}, int64(1), integer},
		{"invalid temporal value", []windowRow{{order: Row{"bad"}}}, Interval{Qualifier: "day", Microseconds: microsPerDay}, Type{Kind: DateKind}},
		{"invalid temporal offset", []windowRow{{order: Row{Date(0)}}}, Interval{Qualifier: "invalid"}, Type{Kind: DateKind}},
		{"temporal offset cast", []windowRow{{order: Row{Date(0)}}}, "bad", Type{Kind: DateKind}},
		{"temporal overflow", []windowRow{{order: Row{Date(math.MaxInt32)}}}, int64(1), Type{Kind: DateKind}},
		{"invalid interval ordering", []windowRow{{order: Row{Date(0)}}, {order: Row{"bad"}}}, Interval{Qualifier: "day", Microseconds: microsPerDay}, Type{Kind: DateKind}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			frame.start = boundFrame{kind: "FOLLOWING", offset: ptrBound(tc.offset)}
			w.order = []boundSort{{expr: constantBound(nil, tc.typ)}}
			if _, _, err := windowBounds(e, tc.rows, 0, []int{0, 1}, []int{1, 2}, w); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
	frame.unit = "ROWS"
	frame.start = boundFrame{kind: "FOLLOWING", offset: ptrBound(int64(100))}
	frame.end = boundFrame{kind: "UNBOUNDED FOLLOWING"}
	start, end, err = windowBounds(e, parts, 1, nil, nil, w)
	if err != nil || start != 3 || end != 3 {
		t.Fatalf("rows past end: [%d,%d), %v", start, end, err)
	}
	boom := errors.New("offset evaluation failed")
	failed := failingBound(boom)
	frame.end = boundFrame{kind: "FOLLOWING", offset: &failed}
	if _, _, err := windowBounds(e, parts, 1, nil, nil, w); !errors.Is(err, boom) {
		t.Fatalf("end offset: %v", err)
	}
}
