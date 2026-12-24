package icebergsql

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"
)

type unknownQueryBody struct{}

func (*unknownQueryBody) queryBody() {}

func TestPlannerQueryAndRelationBoundaries(t *testing.T) {
	ctx := context.Background()
	s := NewSession()
	if err := s.Register("items", &failingTable{}); err != nil {
		t.Fatal(err)
	}
	p, e, err := s.newPlanner(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	integer := &expression{kind: "literal", value: int64(1), typ: Type{Kind: IntKind}}
	inner := &query{body: &valuesCore{rows: [][]*expression{{integer}}}}
	if _, err := p.planQuery(&query{body: inner}, nil, nil); err != nil {
		t.Fatalf("nested query: %v", err)
	}
	if _, err := p.planQuery(&query{body: &unknownQueryBody{}}, nil, nil); !IsCode(err, Unsupported) {
		t.Fatalf("unknown query: %v", err)
	}
	empty, err := p.planValues(&valuesCore{}, nil, nil)
	if err != nil || empty == nil {
		t.Fatalf("empty values: %v", err)
	}
	for _, sql := range []string{
		"VALUES (missing)",
		"VALUES (true), (array(1))",
		"VALUES ('bad'), (1)",
		"VALUES (1) ORDER BY missing",
		"SELECT 1 LIMIT missing",
		"SELECT 1 OFFSET missing",
		"SELECT * FROM (SELECT missing) t",
		"SELECT * FROM missing JOIN items ON true",
		"SELECT * FROM items JOIN missing ON true",
		"SELECT * FROM items JOIN items b ON 1",
		"SELECT * FROM items VERSION AS OF missing",
		"SELECT * FROM items VERSION AS OF cast('bad' as int)",
	} {
		if _, err := s.Query(ctx, sql); err == nil {
			t.Errorf("accepted %s", sql)
		}
	}
	if _, err := p.planRelation(&relation{}, nil, nil); !IsCode(err, InvalidOperation) {
		t.Fatalf("empty relation: %v", err)
	}
	if err := p.validateRefRelation([]string{"missing"}, "branch", "audit"); !IsCode(err, UnknownTable) {
		t.Fatalf("missing table: %v", err)
	}
	if err := p.validateRefRelation([]string{"items"}, "branch", "audit"); !IsCode(err, Unsupported) {
		t.Fatalf("non-Iceberg reference: %v", err)
	}
	if _, err := p.resolve([]string{"items"}, &SnapshotSelection{Ref: "audit"}); !IsCode(err, Unsupported) {
		t.Fatalf("non-snapshot table: %v", err)
	}
	if _, err := p.execute(&callStatement{name: []string{"system", "missing"}}, e); err == nil {
		t.Fatal("unknown procedure accepted")
	}
	if _, err := p.execute(&unknownStatement{}, e); !IsCode(err, Unsupported) {
		t.Fatalf("unknown statement: %v", err)
	}
}

type unknownStatement struct{}

func (*unknownStatement) statement() {}

func TestSortAndLimitExecutionBoundaries(t *testing.T) {
	ctx := context.Background()
	e := &execution{ctx: ctx}
	input := constantPlan([]Row{{nil}, {nil}}, nil)
	if sortPlan(input, nil) != input {
		t.Fatal("empty sort changed input")
	}
	it, err := sortPlan(input, []boundSort{{expr: slot(0, Type{Kind: LongKind})}}).run(e)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := collectRows(it)
	if err != nil || len(rows) != 2 {
		t.Fatalf("null sort: %#v, %v", rows, err)
	}

	boom := errors.New("operator open failed")
	badInput := &plan{open: func(*execution) (RowIterator, error) { return nil, boom }}
	if _, err := sortPlan(badInput, []boundSort{{expr: slot(0, Type{Kind: LongKind})}}).run(e); !errors.Is(err, boom) {
		t.Fatalf("sort open: %v", err)
	}
	if _, err := limitPlan(badInput, nil, nil).run(e); !errors.Is(err, boom) {
		t.Fatalf("limit open: %v", err)
	}
	if _, err := sortPlan(constantPlan([]Row{{int64(1)}, {"bad"}}, nil),
		[]boundSort{{expr: slot(0, Type{Kind: LongKind})}}).run(e); !IsCode(err, InvalidCast) {
		t.Fatalf("sort comparison: %v", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := sortPlan(input, []boundSort{{expr: slot(0, Type{Kind: LongKind})}}).run(&execution{ctx: cancelled}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled sort: %v", err)
	}
	for _, v := range []any{0.5, "text", Interval{Qualifier: calendarQualifier, Months: 1, Days: 2}, struct{}{}} {
		if valueKey(v) == "" {
			t.Errorf("empty key for %#v", v)
		}
	}
	if valueKey(math.Copysign(0, -1)) != valueKey(float64(0)) {
		t.Fatal("signed zero keys differ")
	}
}

func TestSessionZeroValueAndParameters(t *testing.T) {
	ctx := context.Background()
	var s Session
	if err := s.Register("items", &failingTable{}); err != nil {
		t.Fatal(err)
	}
	if err := s.AttachCatalog("local", &ddlTestCatalog{}, "db"); err != nil {
		t.Fatal(err)
	}
	if err := s.AttachCatalog("LOCAL", &ddlTestCatalog{}); !IsCode(err, InvalidArgument) {
		t.Fatalf("duplicate catalog: %v", err)
	}
	if _, err := s.Query(ctx, "SELECT ?", time.Unix(0, 0)); err != nil {
		t.Fatalf("time parameter: %v", err)
	}
	if _, err := s.Query(ctx, "SELECT ?", []any{int64(1)}); !IsCode(err, InvalidArgument) {
		t.Fatalf("untyped parameter: %v", err)
	}
	if _, err := s.Query(ctx, "SELECT ?", struct{}{}); !IsCode(err, InvalidArgument) {
		t.Fatalf("invalid parameter: %v", err)
	}
}
