package icebergsql

import (
	"context"
	"errors"
	"math"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

func TestValueConversionBoundaries(t *testing.T) {
	for _, tc := range []struct {
		value  any
		target Type
		code   ErrorCode
	}{
		{int64(1), Type{Kind: NullKind}, InvalidCast},
		{struct{}{}, Type{Kind: DoubleKind}, InvalidCast},
		{true, Type{Kind: TimestampKind}, InvalidCast},
		{int64(1), Type{Kind: DecimalKind, Precision: 0}, InvalidCast},
		{true, Type{Kind: DecimalKind, Precision: 10}, InvalidCast},
		{1e-50, Type{Kind: DecimalKind, Precision: 38, Scale: 20}, Overflow},
		{1e40, Type{Kind: DecimalKind, Precision: 38}, Overflow},
	} {
		if _, err := castValue(tc.value, tc.target); !IsCode(err, tc.code) {
			t.Errorf("%v as %s: %v, want %s", tc.value, tc.target, err, tc.code)
		}
	}
	for _, timestamp := range []Kind{TimestampKind, TimestampTZKind} {
		got, err := commonType(Type{Kind: timestamp}, Type{Kind: DateKind})
		if err != nil || got.Kind != timestamp {
			t.Errorf("%s with date: %s, %v", timestamp, got, err)
		}
	}
	integer := Type{Kind: IntKind}
	for _, tc := range []struct {
		a, b any
		want int
	}{
		{StructValue{int64(1)}, StructValue{nil}, 1},
		{StructValue{nil}, StructValue{int64(1)}, -1},
		{StructValue{nil}, StructValue{nil}, 0},
	} {
		got, err := compareValues(tc.a, tc.b, Type{Kind: StructKind, Fields: []Column{{Name: "x", Type: integer}}})
		if err != nil || got != tc.want {
			t.Errorf("%v and %v: %d, %v", tc.a, tc.b, got, err)
		}
	}
	if got := roundInputDecimalType(integer); got.Kind != DecimalKind || got.Precision != 10 {
		t.Fatalf("integer decimal type: %s", got)
	}
}

func TestArrowPhysicalSchemaBoundaries(t *testing.T) {
	integer, str := Type{Kind: IntKind}, Type{Kind: StringKind}
	for _, tc := range []struct {
		physical arrow.DataType
		typ      Type
		fill     func(array.Builder)
	}{
		{arrow.ListOf(arrow.PrimitiveTypes.Int32), Type{Kind: ArrayKind}, func(b array.Builder) {
			l := testType[*array.ListBuilder](t, b)
			l.Append(true)
			testType[*array.Int32Builder](t, l.ValueBuilder()).Append(1)
		}},
		{arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int32), Type{Kind: MapKind, Key: &str}, func(b array.Builder) {
			m := testType[*array.MapBuilder](t, b)
			m.Append(true)
			testType[*array.StringBuilder](t, m.KeyBuilder()).Append("x")
			testType[*array.Int32Builder](t, m.ItemBuilder()).Append(1)
		}},
		{arrow.MapOf(arrow.PrimitiveTypes.Int16, arrow.PrimitiveTypes.Int32), Type{Kind: MapKind, Key: &integer, Value: &integer}, func(b array.Builder) {
			m := testType[*array.MapBuilder](t, b)
			m.Append(true)
			testType[*array.Int16Builder](t, m.KeyBuilder()).Append(1)
			testType[*array.Int32Builder](t, m.ItemBuilder()).Append(2)
		}},
		{arrow.StructOf(arrow.Field{Name: "x", Type: arrow.PrimitiveTypes.Int32}), Type{Kind: StructKind}, func(b array.Builder) {
			s := testType[*array.StructBuilder](t, b)
			s.Append(true)
			testType[*array.Int32Builder](t, s.FieldBuilder(0)).Append(1)
		}},
	} {
		b := array.NewBuilder(memory.DefaultAllocator, tc.physical)
		tc.fill(b)
		a := b.NewArray()
		b.Release()
		_, err := readArrow(a, 0, tc.typ)
		a.Release()
		if !IsCode(err, Unsupported) {
			t.Errorf("%s as %s: %v", tc.physical, tc.typ, err)
		}
	}
	b := array.NewTimestampBuilder(memory.DefaultAllocator, testType[*arrow.TimestampType](t, arrow.FixedWidthTypes.Timestamp_ns))
	defer b.Release()
	if err := appendArrow(b, Timestamp(math.MaxInt64), Type{Kind: TimestampKind}); !IsCode(err, Overflow) {
		t.Fatalf("timestamp overflow: %v", err)
	}
	key := Type{Kind: BinaryKind}
	m := array.NewMapBuilder(memory.DefaultAllocator, &arrow.FixedSizeBinaryType{ByteWidth: 2}, arrow.PrimitiveTypes.Int32, false)
	defer m.Release()
	if err := appendArrow(m, MapValue{{[]byte{1}, int64(1)}}, Type{Kind: MapKind, Key: &key, Value: &integer}); !IsCode(err, InvalidArgument) {
		t.Fatalf("map key: %v", err)
	}
}

func TestJSONAndDatetimeBoundaryErrors(t *testing.T) {
	for _, input := range []string{`{"a":1,`, `{"a":1`, `[1,`, `[1`, `]`, `{} true`} {
		if _, err := decodeJSON(input); err == nil {
			t.Errorf("accepted %q", input)
		}
	}
	if _, err := parseSQLType("'"); err == nil {
		t.Fatal("accepted an unterminated SQL type")
	}
	if _, err := parseJSONSchema(""); err == nil {
		t.Fatal("accepted an empty schema")
	}
	e := &execution{ctx: context.Background(), budget: &queryBudget{limits: Limits{MaxStringBytes: 2}}}
	b, err := (&planner{}).bindJSONScalar(&expression{name: "PARSE_JSON"}, []boundExpr{constantBound("[1]", Type{Kind: StringKind})})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.eval(e, nil); !IsCode(err, LimitExceeded) {
		t.Fatalf("JSON input limit: %v", err)
	}
	for pattern, want := range map[string]string{
		"DDD h hh a X XX XXX x xx xxx Z": "002 3 03 PM Z07 Z0700 Z07:00 -07 -0700 -07:00 -0700",
		"yyyy-MM-dd'T'HH:mm:ss.SSS":      "2006-01-02T15:04:05.999",
	} {
		got, err := sparkTimeLayout(pattern)
		if err != nil || got != want {
			t.Errorf("%s: %s, %v", pattern, got, err)
		}
	}
	if _, err := sparkTimeLayout("QQ"); err == nil {
		t.Fatal("accepted an invalid datetime field")
	}
}

func TestWindowFailurePropagation(t *testing.T) {
	boom := errors.New("value failed")
	e := &execution{ctx: context.Background()}
	w := windowBinding{name: "LAG", args: []boundExpr{failingBound(boom)}, ignoreNulls: true}
	if err := evaluateWindow(e, []Row{{nil}, {nil}}, 0, w); !errors.Is(err, boom) {
		t.Fatalf("lag ignore nulls: %v", err)
	}
	parts := []windowRow{{order: Row{nil}}, {order: Row{Date(0)}}, {order: Row{Date(1)}}}
	frame := &boundWindowFrame{unit: "RANGE", start: boundFrame{kind: "PRECEDING", offset: ptrBound(int64(1))}, end: boundFrame{kind: "CURRENT ROW"}}
	w = windowBinding{order: []boundSort{{expr: constantBound(nil, Type{Kind: DateKind})}}, frame: frame}
	start, end, err := windowBounds(e, parts, 1, []int{0, 1, 2}, []int{1, 2, 3}, w)
	if err != nil || start != 1 || end != 2 {
		t.Fatalf("date range with null: %d %d, %v", start, end, err)
	}
}

func TestScanPredicateMissingColumnsAndValues(t *testing.T) {
	fields := fieldsOf([]Column{{Name: "id", Type: Type{Kind: IntKind}}}, nil)
	for _, where := range []string{"missing IS NULL", "id IN (1, missing)", "id = 1.5"} {
		stmt, err := parse("SELECT 1 WHERE " + where)
		if err != nil {
			t.Fatal(err)
		}
		x := testType[*selectCore](t, testType[*query](t, stmt).body).where
		if got := scanPredicate(x, fields, nil); got != nil {
			t.Errorf("%s: %#v", where, got)
		}
	}
	optimizeScan(&plan{}, &selectCore{}, nil, nil)
	stmt, err := parse("SELECT id FROM t GROUP BY GROUPING SETS ((id), ())")
	if err != nil {
		t.Fatal(err)
	}
	core := testType[*selectCore](t, testType[*query](t, stmt).body)
	p := &plan{fields: fields, scan: &scanNode{}}
	optimizeScan(p, core, nil, nil)
	if len(p.scan.columns) != 1 || p.scan.columns[0] != 0 {
		t.Fatalf("grouping sets projection: %v", p.scan.columns)
	}
}
