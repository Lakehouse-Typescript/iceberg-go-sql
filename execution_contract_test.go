package icebergsql

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

func TestSubqueryAndStreamFailures(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("input unavailable")
	for _, table := range []*failingTable{
		{openErr: boom}, {rows: []Row{{int64(1)}}, nextErr: boom},
	} {
		s := NewSession()
		if err := s.Register("broken", table); err != nil {
			t.Fatal(err)
		}
		for _, sql := range []string{
			"SELECT (SELECT x FROM broken)",
			"SELECT 2 IN (SELECT x FROM broken)",
			"SELECT 2 EXCEPT SELECT x FROM broken",
		} {
			if _, err := s.Query(ctx, sql); !errors.Is(err, boom) {
				t.Errorf("%s: %v", sql, err)
			}
		}
	}
	s := NewSession()
	for _, sql := range []string{
		"SELECT (SELECT missing)", "SELECT CAST(missing AS STRING)",
		"SELECT 1 IN (SELECT missing)", "SELECT 1 BETWEEN TRUE AND FALSE",
		"SELECT CASE WHEN TRUE THEN 1 WHEN TRUE THEN array(1) ELSE 2 END",
		"SELECT DISTINCT x FROM VALUES (1) t(x) ORDER BY x + 1",
		"EXPLAIN SELECT ?",
	} {
		if _, err := s.Query(ctx, sql); err == nil {
			t.Errorf("accepted %s", sql)
		}
	}
	if r, err := s.Query(ctx, "EXPLAIN SELECT 1"); err != nil || len(r.Rows) == 0 {
		t.Fatalf("explain: %#v, %v", r, err)
	}
	if _, err := s.Exec(ctx, "SELECT 1", struct{}{}); !IsCode(err, InvalidArgument) {
		t.Fatalf("invalid parameter: %v", err)
	}
	if _, err := s.lookup(ctx, nil); !IsCode(err, UnknownTable) {
		t.Fatalf("empty table name: %v", err)
	}
}

func TestIteratorAndMutationContracts(t *testing.T) {
	ctx := context.Background()
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	for _, it := range []RowIterator{
		&sliceRows{ctx: cancelled}, &projectRows{ctx: cancelled},
		&joinRows{env: &execution{ctx: cancelled}},
		&generatorRows{env: &execution{ctx: cancelled}},
	} {
		if _, err := it.Next(); !errors.Is(err, context.Canceled) {
			t.Errorf("%T: %v", it, err)
		}
	}
	boom := errors.New("reader failed")
	if _, err := collectRows(&failingRows{rows: []Row{{int64(1)}}, nextErr: boom}); !errors.Is(err, boom) {
		t.Fatalf("collect: %v", err)
	}
	closed := 0
	r := &concatRows{left: &failingRows{closeErr: boom, closed: &closed}, right: &failingRows{closed: &closed}}
	if err := r.Close(); !errors.Is(err, boom) || closed != 2 {
		t.Fatalf("close: %v, %d", err, closed)
	}
	table, err := NewMemoryTable([]Column{{Name: "x", Type: Type{Kind: IntKind}}}, []Row{{int64(1)}})
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := table.Snapshot(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := table.Apply(ctx, snapshot, TableChange{Mode: AppendRows, Rows: []Row{{"bad"}}}); !IsCode(err, InvalidCast) {
		t.Fatalf("invalid row: %v", err)
	}
	if err := table.Apply(ctx, snapshot, TableChange{Mode: ReplacePartitions}); err != nil {
		t.Fatal(err)
	}
	it, err := table.Scan(ctx, ScanRequest{})
	if err != nil {
		t.Fatal(err)
	}
	rows, err := collectRows(it)
	if err != nil || !reflect.DeepEqual(rows, []Row{{int64(1)}}) {
		t.Fatalf("empty overwrite changed rows: %#v, %v", rows, err)
	}
}

func TestJoinPlanningAndFallbackContracts(t *testing.T) {
	ctx := context.Background()
	s := NewSession()
	r, err := s.Query(ctx, "SELECT * FROM VALUES (1) a(x) JOIN VALUES (1) b(x) USING (x) NATURAL JOIN VALUES (1) c(x)")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{int64(1)}}) {
		t.Fatalf("natural join after using: %#v, %v", r, err)
	}
	for _, sql := range []string{
		"SELECT * FROM VALUES (TRUE) a(x) JOIN VALUES (array(1)) b(x) USING (x)",
		"SELECT * FROM VALUES (1) a(x) JOIN VALUES (1) b(x) ON missing = b.x",
	} {
		if _, err := s.Query(ctx, sql); err == nil {
			t.Errorf("accepted %s", sql)
		}
	}
	integer := Type{Kind: IntKind}
	sc := &scope{fields: fieldsOf([]Column{{Name: "a", Type: integer}, {Name: "b", Type: integer}}, nil)}
	x := &expression{kind: "binary", name: "=", args: []*expression{
		{kind: "column", path: []string{"a"}}, {kind: "column", path: []string{"missing"}},
	}}
	if keys := extractJoinKeys(x, sc, 1); len(keys) != 0 {
		t.Fatalf("unknown join key: %#v", keys)
	}
	for _, tc := range []struct {
		right []Row
		want  error
	}{
		{[]Row{{nil}, {int64(2)}, {int64(1)}}, nil},
		{[]Row{{"bad"}}, &Error{Code: InvalidCast}},
	} {
		j := &joinRows{env: &execution{ctx: ctx}, left: &failingRows{rows: []Row{{int64(1)}}},
			right: tc.right, matched: make([]bool, len(tc.right)), keys: []joinKey{{left: 0, right: 0, typ: integer}}, lw: 1, rw: 1}
		row, err := j.Next()
		if tc.want != nil {
			if !IsCode(err, InvalidCast) {
				t.Errorf("fallback cast: %v", err)
			}
		} else if err != nil || !reflect.DeepEqual(row, Row{int64(1), int64(1)}) {
			t.Errorf("fallback match: %#v, %v", row, err)
		}
	}
}

func TestWindowFramePlanningContracts(t *testing.T) {
	ctx := context.Background()
	p, e, err := NewSession().newPlanner(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, x := range []*expression{
		{kind: "literal", window: &windowSpec{}},
		{kind: "call", name: "RANK", window: &windowSpec{frame: &windowFrame{unit: "ROWS", start: frameBound{kind: "PRECEDING", offset: &expression{kind: "column", path: []string{"missing"}}}}}},
		{kind: "call", name: "RANK", window: &windowSpec{frame: &windowFrame{unit: "ROWS", end: frameBound{kind: "FOLLOWING", offset: &expression{kind: "column", path: []string{"missing"}}}}}},
	} {
		if _, _, err := p.windowPlan(constantPlan(nil, nil), []*expression{x}, bindContext{}); err == nil {
			t.Errorf("accepted invalid window %#v", x)
		}
	}
	one := ptrBound(int64(1))
	frame := &boundWindowFrame{unit: "RANGE", start: boundFrame{kind: "CURRENT ROW"}, end: boundFrame{kind: "PRECEDING", offset: one}}
	w := windowBinding{order: []boundSort{{expr: constantBound(nil, Type{Kind: IntKind})}}, frame: frame}
	start, end, err := windowBounds(e, []windowRow{{order: Row{nil}}}, 0, []int{0}, []int{1}, w)
	if err != nil || start != 0 || end != 1 {
		t.Fatalf("null range: %d %d %v", start, end, err)
	}
	frame.unit = "ROWS"
	start, end, err = windowBounds(e, []windowRow{{order: Row{int64(1)}}}, 0, []int{0}, []int{1}, w)
	if err != nil || start != 0 || end != 0 {
		t.Fatalf("row range: %d %d %v", start, end, err)
	}
	if _, err := (&sliceRows{ctx: ctx}).Next(); !isEOF(err) {
		t.Fatalf("empty iterator: %v", err)
	}
}
