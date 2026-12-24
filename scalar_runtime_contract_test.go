package icebergsql

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

func TestScalarValueContracts(t *testing.T) {
	ctx := context.Background()
	e := &execution{ctx: ctx}
	p := &planner{}
	integer, str := Type{Kind: IntKind}, Type{Kind: StringKind}
	arrayType := Type{Kind: ArrayKind, Element: &integer}
	literal := func(v any, typ Type) *expression {
		return &expression{kind: "literal", value: v, typ: typ}
	}
	for _, tc := range []struct {
		name string
		args []*expression
		code ErrorCode
	}{
		{"ELEMENT_AT", []*expression{literal([]any{}, Type{Kind: ArrayKind}), literal(int64(1), integer)}, InvalidArgument},
		{"ELEMENT_AT", []*expression{literal(MapValue{}, Type{Kind: MapKind}), literal(int64(1), integer)}, InvalidArgument},
		{"ARRAY_CONTAINS", []*expression{literal("bad", arrayType), literal(int64(1), integer)}, InvalidArgument},
		{"ARRAY_CONTAINS", []*expression{literal([]any{int64(1)}, arrayType), literal(StructValue{}, Type{Kind: StructKind})}, InvalidArgument},
		{"CONCAT", []*expression{literal([]any{int64(1)}, str)}, Unsupported},
		{"STARTSWITH", []*expression{literal(StructValue{}, str), literal("a", str)}, InvalidCast},
		{"STARTSWITH", []*expression{literal("a", str), literal(StructValue{}, str)}, InvalidCast},
		{"TO_JSON", []*expression{literal(math.NaN(), Type{Kind: DoubleKind})}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, err := p.bindScalar(&expression{kind: "call", name: tc.name, args: tc.args}, bindContext{})
			if err == nil {
				_, err = b.eval(e, nil)
			}
			if tc.code == "" && err == nil || tc.code != "" && !IsCode(err, tc.code) {
				t.Fatalf("got %v, want %s", err, tc.code)
			}
		})
	}
	boom := errors.New("expression failed")
	b, err := booleanExpression(boundExpr{typ: str, eval: func(*execution, Row) (any, error) { return nil, boom }})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.eval(e, nil); !errors.Is(err, boom) {
		t.Fatalf("boolean evaluation: %v", err)
	}
}

func TestIntervalAndJSONSyntaxBoundaries(t *testing.T) {
	ctx := context.Background()
	if _, err := parseQualifiedInterval("1-2-3", "year to month", 1); !IsCode(err, InvalidCast) {
		t.Fatalf("invalid interval fields: %v", err)
	}
	iv := Interval{Months: 24, Qualifier: "year to month"}
	got, err := intervalBinary("-", iv, Interval{Months: 12, Qualifier: "year to month"}, Type{Kind: IntervalKind, Interval: "year to month"})
	if err != nil || got.Months != 12 {
		t.Fatalf("interval subtraction: %#v, %v", got, err)
	}
	typ, handled, err := intervalArithmeticType("*", Type{Kind: IntervalKind, Interval: "year"}, Type{Kind: NullKind})
	if err != nil || !handled || typ.Interval != "year to month" {
		t.Fatalf("interval and null: %s, %t, %v", typ, handled, err)
	}
	for _, sql := range []string{
		"SELECT INTERVAL -'1' DAY '2' HOUR",
		"SELECT bround(-3.5, 0), bround(3.5, 0)",
	} {
		if _, err := NewSession().Query(ctx, sql); err != nil {
			t.Errorf("%s: %v", sql, err)
		}
	}
	if _, err := NewSession().Query(ctx, "SELECT 1 DIV 0"); !IsCode(err, DivisionByZero) {
		t.Fatalf("integer division: %v", err)
	}
	if _, err := parseJSONPath("$[0]!", false); !IsCode(err, InvalidArgument) {
		t.Fatalf("invalid JSON path: %v", err)
	}
	if _, err := parseJSONSchema("x INT) AS SELECT 1 --"); err == nil {
		t.Fatal("accepted a query as a JSON schema")
	}
	if _, err := sequenceValues(&execution{ctx: ctx}, Type{Kind: DateKind},
		[]any{Date(0), Date(1), Interval{Qualifier: "bad"}}, true); !IsCode(err, InvalidArgument) {
		t.Fatalf("invalid sequence interval: %v", err)
	}
	if _, err := sparkDateExtra("LAST_DAY", []any{"bad"}); err == nil {
		t.Fatal("accepted invalid date")
	}
}

func TestScalarHashValueFailures(t *testing.T) {
	ctx := context.Background()
	e := &execution{ctx: ctx}
	typ := Type{Kind: StringKind}
	for _, tc := range []struct {
		name string
		args []boundExpr
	}{
		{"MD5", []boundExpr{constantBound(StructValue{}, typ)}},
		{"SHA2", []boundExpr{constantBound("abc", typ), constantBound(int64(999), Type{Kind: IntKind})}},
	} {
		b, err := (&planner{}).bindHashScalar(tc.name, tc.args)
		if err != nil {
			t.Fatal(err)
		}
		v, err := b.eval(e, nil)
		if tc.name == "MD5" && !IsCode(err, InvalidArgument) || tc.name == "SHA2" && (err != nil || v != nil) {
			t.Errorf("%s: %#v, %v", tc.name, v, err)
		}
	}
	if _, err := sparkHashValue(Interval{Months: math.MaxInt64, Qualifier: calendarQualifier}, Type{Kind: IntervalKind}, 42, false, maxJSONDepth); err == nil {
		t.Fatal("accepted a nested hash beyond the depth limit")
	}
}

func TestArrowNestedConversionFailures(t *testing.T) {
	str := Type{Kind: StringKind}
	integer := Type{Kind: IntKind}
	for _, tc := range []struct {
		physical arrow.DataType
		value    any
		typ      Type
	}{
		{arrow.FixedWidthTypes.Time64ns, Time(math.MaxInt64), Type{Kind: TimeKind}},
		{arrow.ListOf(arrow.PrimitiveTypes.Int32), []any{"bad"}, Type{Kind: ArrayKind, Element: &integer}},
		{arrow.LargeListOf(arrow.PrimitiveTypes.Int32), []any{"bad"}, Type{Kind: ArrayKind, Element: &integer}},
		{arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int32), MapValue{{"x", "bad"}}, Type{Kind: MapKind, Key: &str, Value: &integer}},
	} {
		b := array.NewBuilder(memory.DefaultAllocator, tc.physical)
		err := appendArrow(b, tc.value, tc.typ)
		b.Release()
		if err == nil {
			t.Errorf("%s: accepted invalid value", tc.physical)
		}
	}
	b := array.NewTimestampBuilder(memory.DefaultAllocator, testType[*arrow.TimestampType](t, arrow.FixedWidthTypes.Timestamp_us))
	defer b.Release()
	if err := appendArrow(b, TimestampNS(1), Type{Kind: TimestampNSKind}); err != nil {
		t.Fatal(err)
	}
	if err := appendArrow(b, "bad", Type{Kind: TimestampKind}); err == nil || !strings.Contains(err.Error(), "timestamp") {
		t.Fatalf("invalid timestamp: %v", err)
	}
}
