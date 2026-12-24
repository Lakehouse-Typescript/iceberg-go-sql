package icebergsql

import (
	"context"
	"errors"
	"math"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	icebergcatalog "github.com/apache/iceberg-go/catalog"
	icebergtable "github.com/apache/iceberg-go/table"
)

func TestQueryPlanningBoundaries(t *testing.T) {
	ctx := context.Background()
	s := NewSession()
	boom := errors.New("source unavailable")
	if err := s.Register("broken", &failingTable{openErr: boom}); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"SELECT * FROM missing LATERAL VIEW EXPLODE(array(1)) e AS x",
		"SELECT * FROM VALUES (1) t(x) LATERAL VIEW EXPLODE(array(1),array(2)) e AS x",
		"SELECT COUNT(*) GROUP BY CUBE(1,2,3,4,5,6,7,8,9,10,11,12,13)",
		"SELECT * FROM TABLE_CHANGES(broken, 1, 2, missing)",
		"SELECT x FROM VALUES (1) t(x) ORDER BY missing",
		"DESCRIBE missing",
	} {
		if _, err := s.Query(ctx, sql); err == nil {
			t.Errorf("accepted %s", sql)
		}
	}
	if _, err := s.Query(ctx, "SELECT * FROM broken LATERAL VIEW EXPLODE(array(1)) e AS x"); !errors.Is(err, boom) {
		t.Errorf("lateral source: %v", err)
	}
	r, err := s.Query(ctx, "SELECT (SELECT 1 WHERE FALSE)")
	if err != nil || len(r.Rows) != 1 || r.Rows[0][0] != nil {
		t.Fatalf("empty scalar subquery: %#v, %v", r, err)
	}
	p, _, err := s.newPlanner(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	q, err := parse("SELECT * FROM VALUES (1) a(x) JOIN VALUES (1) b(x) USING (x)")
	if err != nil {
		t.Fatal(err)
	}
	rel := testType[*selectCore](t, testType[*query](t, q).body).from
	rel.alias = "joined"
	joined, err := p.planRelation(rel, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	hidden := false
	for _, f := range joined.fields {
		if f.hidden {
			hidden = true
			if len(f.qualifier) != 0 || len(f.aliases) != 0 {
				t.Errorf("hidden field retained qualifier: %#v", f)
			}
		}
	}
	if !hidden {
		t.Fatal("join did not expose hidden input fields")
	}
	p.viewCatalog = "missing"
	q, err = parse("SELECT * FROM TABLE_CHANGES(items, 1, 2, TRUE)")
	if err != nil {
		t.Fatal(err)
	}
	_, err = p.planRelation(testType[*selectCore](t, testType[*query](t, q).body).from, nil, nil)
	if !IsCode(err, InvalidOperation) {
		t.Errorf("detached view catalog: %v", err)
	}
}

func TestParserAndErrorBoundaries(t *testing.T) {
	for _, sql := range []string{
		"SELECT 'unterminated",
		"SELECT 1 UNION ALL",
		"ALTER TABLE t BOGUS",
		"ALTER TABLE t WRITE DISTRIBUTED BY PARTITION DISTRIBUTED BY PARTITION",
		"ALTER TABLE t CREATE SOMETHING x",
	} {
		if _, err := parse(sql); err == nil {
			t.Errorf("parsed %q", sql)
		}
	}
	if _, err := parseTableIdentifier("'unterminated"); err == nil {
		t.Error("accepted invalid identifier")
	}
	cause := errors.New("offline")
	if got := (&Error{Code: InvalidOperation, Message: "operation failed", Cause: cause}).Error(); got != "operation failed: offline" {
		t.Errorf("error with cause: %q", got)
	}
}

func TestTemporalAndResourceBoundaries(t *testing.T) {
	for _, tc := range []struct {
		value any
		date  bool
	}{
		{Date(math.MinInt32), true},
		{Timestamp(math.MinInt64), false},
	} {
		if _, err := truncateTemporal("YEAR", tc.value, tc.date); !IsCode(err, Overflow) {
			t.Errorf("truncate %v: %v", tc.value, err)
		}
	}
	typ := Type{Kind: IntervalKind, Interval: "second"}
	state := &aggregateState{
		spec: &aggregateSpec{name: "SUM", typ: typ, args: []boundExpr{
			constantBound(Interval{Microseconds: 1, Qualifier: "second"}, typ),
		}},
		value: Interval{Microseconds: math.MaxInt64, Qualifier: "second"}, set: true,
	}
	if err := state.add(&execution{ctx: context.Background()}, nil); !IsCode(err, Overflow) {
		t.Errorf("interval sum overflow: %v", err)
	}
	e := &execution{ctx: context.Background(), budget: &queryBudget{limits: Limits{MaxWorkingMemoryBytes: 1}}}
	if _, err := extraStringScalar(e, "REGEXP_EXTRACT_ALL", []any{"a", "a", int64(0)}); !IsCode(err, LimitExceeded) {
		t.Errorf("regexp memory limit: %v", err)
	}
}

func TestArrowProjectionBoundaries(t *testing.T) {
	st := iceberg.NewStructType(iceberg.NestedField{ID: 2, Name: "x", Type: iceberg.PrimitiveTypes.Int32, Required: true})
	actual := arrow.StructOf(arrow.Field{Name: "x", Type: arrow.BinaryTypes.String})
	typ := Type{Kind: StructKind, Fields: []Column{{Name: "x", Type: Type{Kind: IntKind}}}}
	if _, err := bindArrowValue(actual, iceberg.NestedField{ID: 1, Name: "s", Type: st}, typ); !IsCode(err, Unsupported) {
		t.Errorf("nested type mismatch: %v", err)
	}
	b := array.NewFixedSizeBinaryBuilder(memory.DefaultAllocator, &arrow.FixedSizeBinaryType{ByteWidth: 2})
	b.Append([]byte{1, 2})
	a := b.NewArray()
	b.Release()
	defer a.Release()
	if _, err := readArrow(a, 0, Type{Kind: UUIDKind}); err == nil {
		t.Error("accepted invalid UUID length")
	}

	indicesBuilder := array.NewInt8Builder(memory.DefaultAllocator)
	indicesBuilder.Append(0)
	indices := indicesBuilder.NewArray()
	indicesBuilder.Release()
	defer indices.Release()
	valuesBuilder := array.NewStringBuilder(memory.DefaultAllocator)
	valuesBuilder.Append("value")
	values := valuesBuilder.NewArray()
	valuesBuilder.Release()
	defer values.Release()
	dict := array.NewDictionaryArray(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}, indices, values)
	defer dict.Release()
	projection := arrowProjection{index: 0, typ: Type{Kind: StringKind}}
	v, err := projection.read(dict, 0)
	if err != nil || v != "value" {
		t.Errorf("dictionary read: %v, %v", v, err)
	}
}

type failingRegisterCatalog struct {
	icebergcatalog.TableCatalog
	err error
}

func (c *failingRegisterCatalog) RegisterTable(context.Context, icebergtable.Identifier, string) (*icebergtable.Table, error) {
	return nil, c.err
}

func TestCatalogBoundaryFailures(t *testing.T) {
	ctx := context.Background()
	c, raw := newLocalCatalogTable(t)
	boom := errors.New("registration unavailable")
	failed := NewIcebergCatalog(&failingRegisterCatalog{TableCatalog: c.catalog, err: boom})
	_, err := failed.CallProcedure(ctx, ProcedureCall{
		Name: "register_table", DefaultNamespace: []string{"db"},
		Arguments: []ProcedureArgument{{Value: "events"}, {Value: "metadata.json"}},
	})
	if !errors.Is(err, boom) {
		t.Errorf("register failure: %v", err)
	}
	_, err = c.CallProcedure(ctx, ProcedureCall{Name: "register_table", Arguments: []ProcedureArgument{{Value: "events"}}})
	if !IsCode(err, InvalidArgument) {
		t.Errorf("missing procedure argument: %v", err)
	}
	if err := c.AlterReference(ctx, []string{"db", "missing"}, ReferenceChange{Kind: "tag"}); err == nil {
		t.Error("altered missing table")
	}
	if _, err := c.expireSnapshots(ctx, raw, map[string]any{"retain_last": int64(1)}); err != nil {
		t.Errorf("expire with current snapshot retained: %v", err)
	}
}

func TestValueAndSyntaxLimits(t *testing.T) {
	ctx := context.Background()
	s := NewSession()
	if _, err := s.Explain(ctx, "SELECT missing", false); !IsCode(err, UnknownColumn) {
		t.Errorf("explain missing column: %v", err)
	}
	r, err := s.Query(ctx, "SELECT split_part('abc', '', -1), split_part('abc', '', 2)")
	if err != nil || len(r.Rows) != 1 || r.Rows[0][0] != "abc" || r.Rows[0][1] != "" {
		t.Fatalf("empty delimiter: %#v, %v", r, err)
	}
	if _, err := castValue(int64(1), Type{Kind: NullKind}); !IsCode(err, InvalidCast) {
		t.Errorf("cast to void: %v", err)
	}
	cyclic := make([]any, 1)
	cyclic[0] = cyclic
	if n := estimateValue(cyclic, 0); n <= 0 || n > 10000 {
		t.Errorf("bounded size estimate: %d", n)
	}
}

func TestInvalidPrimitiveCasts(t *testing.T) {
	for _, tc := range []struct {
		value any
		typ   Type
	}{
		{int64(1), Type{Kind: VariantKind}},
		{"not a decimal", Type{Kind: DecimalKind, Precision: 10, Scale: 2}},
		{int64(1), Type{Kind: BinaryKind}},
	} {
		if _, err := castValue(tc.value, tc.typ); !IsCode(err, InvalidCast) {
			t.Errorf("cast %v to %s: %v", tc.value, tc.typ, err)
		}
	}
}
