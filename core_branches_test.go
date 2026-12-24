package icebergsql

import (
	"context"
	"errors"
	"math"
	"math/big"
	"reflect"
	"testing"
)

func TestBudgetBoundariesAndCleanup(t *testing.T) {
	if _, err := NewSessionWithLimits(Limits{MaxResultRows: -1}); !IsCode(err, InvalidArgument) {
		t.Fatalf("negative limit: %v", err)
	}
	e := &execution{budget: &queryBudget{limits: Limits{MaxWorkingMemoryBytes: 100, MaxStringBytes: 4}}}
	for _, v := range []any{"12345", []byte("12345")} {
		if err := e.checkValue(v); !IsCode(err, LimitExceeded) {
			t.Errorf("%#v: %v", v, err)
		}
	}
	if err := e.checkValue(int64(1)); err != nil {
		t.Fatal(err)
	}
	if err := (*execution)(nil).checkValue("long"); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][3]int64{{-1, 1, 1}, {1, -1, 1}, {math.MaxInt64, 1, 1}, {0, math.MaxInt64, 2}, {3, 1, 2}} {
		if err := e.checkStringSize(args[0], args[1], args[2]); !IsCode(err, LimitExceeded) {
			t.Errorf("size %v: %v", args, err)
		}
	}
	if err := e.checkStringSize(4, 2, -1); err != nil {
		t.Fatal(err)
	}
	l := e.lease()
	if err := l.add(80); err != nil {
		t.Fatal(err)
	}
	if err := l.add(21); !IsCode(err, LimitExceeded) || e.budget.memory != 80 {
		t.Fatalf("failed reservation: %v, %d", err, e.budget.memory)
	}
	l.close()
	l.close()
	if e.budget.memory != 0 || e.budget.peak != 80 {
		t.Fatalf("budget after release: %#v", e.budget)
	}
	e.budget.memory = math.MaxInt64
	if err := l.add(1); !IsCode(err, LimitExceeded) {
		t.Fatalf("overflow: %v", err)
	}
	e.budget.memory = 0
	if err := (*execution)(nil).lease().add(1); err != nil {
		t.Fatal(err)
	}
	(*memoryLease)(nil).close()

	boom := errors.New("read failed")
	for _, tc := range []struct {
		rows *failingRows
		e    *execution
		want error
	}{
		{&failingRows{rows: []Row{{int64(1)}}, nextErr: boom}, e, boom},
		{&failingRows{closeErr: boom}, e, boom},
		{&failingRows{rows: []Row{{int64(1)}}}, &execution{budget: &queryBudget{limits: Limits{MaxWorkingMemoryBytes: 1}}}, nil},
	} {
		closed := 0
		tc.rows.closed = &closed
		_, _, err := collectBudgeted(tc.rows, tc.e)
		if tc.want != nil && !errors.Is(err, tc.want) || tc.want == nil && !IsCode(err, LimitExceeded) || closed != 1 || tc.e.budget.memory != 0 {
			t.Errorf("collection: %v, closed %d, memory %d", err, closed, tc.e.budget.memory)
		}
	}
}

func TestMemoryTableValidationAndIsolation(t *testing.T) {
	ctx := context.Background()
	cols := []Column{{Name: "id", Type: Type{Kind: IntKind}}, {Name: "data", Type: Type{Kind: BinaryKind}, Nullable: true}}
	for _, tc := range []struct {
		cols []Column
		rows []Row
	}{
		{[]Column{{Name: "", Type: Type{Kind: IntKind}}}, nil},
		{[]Column{{Name: "x", Type: Type{Kind: IntKind}}, {Name: "X", Type: Type{Kind: IntKind}}}, nil},
		{[]Column{{Name: "x"}}, nil},
		{cols, []Row{{int64(1)}}}, {cols, []Row{{nil, nil}}}, {cols, []Row{{"bad", nil}}},
	} {
		if _, err := NewMemoryTable(tc.cols, tc.rows); err == nil {
			t.Errorf("accepted %#v", tc)
		}
	}
	data := []byte("abc")
	table, err := NewMemoryTable(cols, []Row{{int64(1), data}})
	if err != nil {
		t.Fatal(err)
	}
	data[0] = 'z'
	snap, err := table.Snapshot(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := table.Snapshot(ctx, &SnapshotSelection{Ref: "tag"}); !IsCode(err, Unsupported) {
		t.Fatalf("history: %v", err)
	}
	if err := table.Apply(ctx, rawTableForTest{}, TableChange{}); !IsCode(err, Conflict) {
		t.Fatalf("foreign snapshot: %v", err)
	}
	if err := table.Apply(ctx, snap, TableChange{Mode: "bad"}); !IsCode(err, InvalidOperation) {
		t.Fatalf("invalid mode: %v", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := table.Apply(cancelled, snap, TableChange{Mode: AppendRows}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled apply: %v", err)
	}
	if _, err := table.Scan(cancelled, ScanRequest{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled scan: %v", err)
	}
	if _, err := snap.Scan(ctx, ScanRequest{Columns: []int{-1}}); !IsCode(err, InvalidArgument) {
		t.Fatalf("bad projection: %v", err)
	}
	it, err := table.Scan(ctx, ScanRequest{Columns: []int{1, 0, 1}})
	if err != nil {
		t.Fatal(err)
	}
	row, err := it.Next()
	if err != nil || !reflect.DeepEqual(row, Row{[]byte("abc"), int64(1), []byte("abc")}) {
		t.Fatalf("projected row: %#v, %v", row, err)
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := it.Next(); !isEOF(err) {
		t.Fatalf("closed: %v", err)
	}
}

func TestSessionValidationAndViews(t *testing.T) {
	ctx := context.Background()
	s := NewSession()
	for _, err := range []error{s.Register("", &failingTable{}), s.Register("x", nil), s.AttachCatalog("", nil)} {
		if !IsCode(err, InvalidArgument) {
			t.Errorf("registration: %v", err)
		}
	}
	table := &failingTable{}
	if err := s.Register("x", table); err != nil {
		t.Fatal(err)
	}
	if err := s.Register("X", table); !IsCode(err, InvalidArgument) {
		t.Fatalf("duplicate: %v", err)
	}
	s.Unregister("X")
	if _, err := s.Query(ctx, "SELECT * FROM x"); !IsCode(err, UnknownTable) {
		t.Fatalf("unregister: %v", err)
	}
	//nolint:staticcheck // Exercise nil context validation.
	if _, err := s.Query(nil, "SELECT 1"); !IsCode(err, InvalidArgument) {
		t.Fatalf("nil context: %v", err)
	}
	if _, err := s.Query(ctx, "SELECT $1", make(chan int)); !IsCode(err, InvalidArgument) {
		t.Fatalf("unsupported parameter: %v", err)
	}
	if _, err := s.Stream(ctx, "DELETE FROM x"); !IsCode(err, InvalidOperation) {
		t.Fatalf("stream write: %v", err)
	}
	if _, err := s.Exec(ctx, "SELECT 1"); !IsCode(err, InvalidOperation) {
		t.Fatalf("execute query: %v", err)
	}
	cols := []Column{{Name: "x", Type: Type{Kind: IntKind}}}
	for _, def := range []ViewDefinition{
		{SQL: "SELECT 1"}, {SQL: "SELECT 1", Columns: []Column{{Name: ""}}},
		{SQL: "SELECT '", Columns: cols}, {SQL: "SELECT ?", Columns: cols},
		{SQL: "SELECT (", Columns: cols}, {SQL: "DELETE FROM x", Columns: cols},
	} {
		if _, err := NewView(def); err == nil {
			t.Errorf("accepted %#v", def)
		}
	}
	v, err := NewView(ViewDefinition{SQL: "SELECT 1 AS x", Columns: cols})
	if err != nil {
		t.Fatal(err)
	}
	copy := v.Columns()
	copy[0].Name = "changed"
	if v.Columns()[0].Name != "x" {
		t.Fatal("view columns were modified")
	}
	if _, err := v.Scan(ctx, ScanRequest{}); !IsCode(err, InvalidOperation) {
		t.Fatalf("direct view scan: %v", err)
	}
}

func TestValueNormalizationBoundaries(t *testing.T) {
	for _, v := range []any{int(1), int8(1), int16(1), int32(1), int64(1), uint(1), uint8(1), uint16(1), uint32(1), uint64(1)} {
		got, err := normalizeValue(v)
		if err != nil || got != int64(1) || valueType(v).Kind == "" {
			t.Errorf("%T: %#v, %v", v, got, err)
		}
	}
	for _, v := range []any{uint64(math.MaxUint64), struct{}{}} {
		if _, err := normalizeValue(v); err == nil {
			t.Errorf("accepted %T", v)
		}
	}
	for _, v := range []any{nil, true, "abc", []byte("x"), float32(1.5), float64(2), Date(1), Time(2), Timestamp(3), TimestampTZ(4), TimestampNS(5), TimestampTZNS(6), mustDecimal(t, "1.2"), Interval{Qualifier: "day"}} {
		if _, err := normalizeValue(v); err != nil || valueType(v).Kind == "" {
			t.Errorf("%T: %v", v, err)
		}
	}
	for _, v := range []any{int64(2), mustDecimal(t, "1.2"), float64(1.5), " 1/2 "} {
		if _, err := asRat(v); err != nil {
			t.Errorf("%v: %v", v, err)
		}
	}
	for _, v := range []any{math.NaN(), "bad", true} {
		if _, err := asRat(v); err == nil {
			t.Errorf("accepted %#v", v)
		}
	}
}

func TestCalendarArithmeticBoundaries(t *testing.T) {
	if calendarSign(Interval{Months: -1}) != -1 || calendarSign(Interval{}) != 0 || calendarSign(Interval{Days: 1}) != 1 {
		t.Fatal("calendar sign")
	}
	for _, tc := range []struct{ m, d, u *big.Int }{
		{big.NewInt(math.MaxInt32 + 1), big.NewInt(0), big.NewInt(0)},
		{big.NewInt(0), big.NewInt(math.MinInt32 - 1), big.NewInt(0)},
		{big.NewInt(0), big.NewInt(0), new(big.Int).Lsh(big.NewInt(1), 64)},
	} {
		if _, err := checkedCalendar(tc.m, tc.d, tc.u); !IsCode(err, Overflow) {
			t.Errorf("calendar overflow: %v", err)
		}
	}
	v := Interval{Months: 13, Days: 2, Microseconds: microsPerHour + microsPerMinute + 1234567, Qualifier: calendarQualifier}
	if got := calendarString(v); got != "1 years 1 months 2 days 1 hours 1 minutes 1.234567 seconds" {
		t.Fatalf("calendar string: %q", got)
	}
	if _, err := scaleCalendar(v, int64(0), true); !IsCode(err, DivisionByZero) {
		t.Fatalf("divide: %v", err)
	}
	if _, err := scaleCalendar(v, math.Inf(1), false); err == nil {
		t.Fatal("infinite scale accepted")
	}
	if _, err := scaleCalendar(v, "bad", false); !IsCode(err, InvalidCast) {
		t.Fatalf("invalid scale: %v", err)
	}
}
