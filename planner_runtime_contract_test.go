package icebergsql

import (
	"context"
	"errors"
	"math"
	"testing"
)

func TestRecursivePlanRuntimeFailures(t *testing.T) {
	ctx := context.Background()
	s := NewSession()
	boom := errors.New("anchor unavailable")
	if err := s.Register("broken", &failingTable{openErr: boom}); err != nil {
		t.Fatal(err)
	}
	stmt, err := parse("WITH RECURSIVE r(n) AS (SELECT x FROM broken UNION ALL SELECT n + 1 FROM r WHERE n < 2) SELECT * FROM r")
	if err != nil {
		t.Fatal(err)
	}
	p, e, err := s.newPlanner(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := p.recursivePlan(testType[*query](t, stmt).ctes[0], nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := plan.run(e); !errors.Is(err, boom) {
		t.Fatalf("anchor open: %v", err)
	}
	if _, err := plan.children[1].run(e); !IsCode(err, InvalidOperation) {
		t.Fatalf("recursive source outside its iteration: %v", err)
	}
}

func TestWindowAndIntervalRuntimeFailures(t *testing.T) {
	ctx := context.Background()
	p, e, err := NewSession().newPlanner(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	missing := &expression{kind: "column", path: []string{"missing"}}
	rank := &expression{kind: "call", name: "RANK", window: &windowSpec{order: []sortItem{{expr: missing}}}}
	if _, _, err := p.windowPlan(constantPlan(nil, nil), []*expression{rank}, bindContext{}); !IsCode(err, UnknownColumn) {
		t.Fatalf("window order binding: %v", err)
	}
	integer := Type{Kind: IntKind}
	offset := ptrBound(int64(1))
	w := windowBinding{
		order: []boundSort{{expr: constantBound(nil, integer)}},
		frame: &boundWindowFrame{unit: "RANGE", start: boundFrame{kind: "PRECEDING", offset: offset}, end: boundFrame{kind: "CURRENT ROW"}},
	}
	start, end, err := windowBounds(e, []windowRow{{order: Row{nil}}, {order: Row{int64(1)}}}, 1, []int{0, 1}, []int{1, 2}, w)
	if err != nil || start != 1 || end != 2 {
		t.Fatalf("range with null ordering: %d %d, %v", start, end, err)
	}
	w.order[0].expr.typ = Type{Kind: DateKind}
	w.frame.start.offset = ptrBound(Interval{Microseconds: microsPerDay, Qualifier: "day"})
	_, _, err = windowBounds(e, []windowRow{{order: Row{Date(math.MinInt32)}}}, 0, []int{0}, []int{1}, w)
	if err == nil {
		t.Fatal("accepted overflowing date range")
	}
	if _, err := addTemporalInterval(TimestampTZ(math.MaxInt64), Interval{Microseconds: math.MaxInt64, Qualifier: "second"}, false, Type{Kind: TimestampTZKind}); !IsCode(err, Overflow) {
		t.Fatalf("timestamp overflow: %v", err)
	}
}
