package icebergsql

import (
	"context"
	"errors"
	"io"
	"math"
	"reflect"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/iceberg-go"
	"github.com/google/uuid"
)

type unknownIcebergType struct{}

func (unknownIcebergType) String() string           { return "custom" }
func (unknownIcebergType) Type() string             { return "custom" }
func (unknownIcebergType) Equals(iceberg.Type) bool { return false }

func TestIcebergTypeMapping(t *testing.T) {
	p := iceberg.PrimitiveTypes
	for _, tc := range []struct {
		in   iceberg.Type
		want Kind
	}{
		{p.Bool, BooleanKind}, {p.Int32, IntKind}, {p.Int64, LongKind},
		{p.Float32, FloatKind}, {p.Float64, DoubleKind}, {p.String, StringKind},
		{p.Binary, BinaryKind}, {iceberg.MustFixedTypeOf(16), BinaryKind},
		{iceberg.MustDecimalTypeOf(12, 3), DecimalKind}, {p.Date, DateKind},
		{p.Time, TimeKind}, {p.Timestamp, TimestampKind}, {p.TimestampTz, TimestampTZKind},
		{p.TimestampNs, TimestampNSKind}, {p.TimestampTzNs, TimestampTZNSKind},
		{p.UUID, UUIDKind}, {iceberg.VariantType{}, VariantKind}, {p.Unknown, NullKind},
		{iceberg.NewListType(2, p.Int32, false), ArrayKind},
		{iceberg.NewMapType(2, p.String, 3, p.Int64, false), MapKind},
		{iceberg.NewStructType(iceberg.NestedField{ID: 2, Name: "x", Type: p.String, WriteDefault: "abc"}), StructKind},
	} {
		t.Run(tc.in.String(), func(t *testing.T) {
			got, err := icebergType(tc.in)
			if err != nil || got.Kind != tc.want {
				t.Fatalf("%v: %v, %v", tc.in, got, err)
			}
		})
	}
	bad := unknownIcebergType{}
	for _, typ := range []iceberg.Type{
		bad, iceberg.NewListType(2, bad, false),
		iceberg.NewMapType(2, bad, 3, p.String, false),
		iceberg.NewMapType(2, p.String, 3, bad, false),
		iceberg.NewStructType(iceberg.NestedField{ID: 2, Name: "bad", Type: bad}),
	} {
		if _, err := icebergType(typ); !IsCode(err, Unsupported) {
			t.Errorf("%s: %v", typ, err)
		}
	}
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "bad", Type: p.Int32, WriteDefault: "invalid"})
	if _, err := icebergColumns(schema); !IsCode(err, InvalidCast) {
		t.Fatalf("bad default: %v", err)
	}
	schema = iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "bad", Type: bad})
	if _, err := icebergColumns(schema); !IsCode(err, Unsupported) {
		t.Fatalf("bad type: %v", err)
	}
	if _, err := icebergType(iceberg.NewStructType(iceberg.NestedField{ID: 2, Name: "x", Type: p.Int32, WriteDefault: "bad"})); !IsCode(err, InvalidCast) {
		t.Fatalf("bad nested default: %v", err)
	}
}

func TestIcebergValueConversion(t *testing.T) {
	id := uuid.MustParse("00112233-4455-6677-8899-aabbccddeeff")
	dec := mustDecimal(t, "12.34")
	for _, tc := range []struct {
		value any
		typ   Type
		want  any
	}{
		{iceberg.NewLiteral("abcd"), Type{Kind: StringKind}, "abcd"},
		{"00ff", Type{Kind: BinaryKind}, []byte{0, 255}},
		{"12:34:56.123456", Type{Kind: TimeKind}, Time(45296123456)},
		{iceberg.Date(2), Type{Kind: DateKind}, Date(2)},
		{iceberg.Time(3), Type{Kind: TimeKind}, Time(3)},
		{iceberg.Timestamp(4), Type{Kind: TimestampKind}, Timestamp(4)},
		{iceberg.Timestamp(4), Type{Kind: TimestampTZKind}, TimestampTZ(4)},
		{iceberg.TimestampNano(5), Type{Kind: TimestampNSKind}, TimestampNS(5)},
		{iceberg.TimestampNano(5), Type{Kind: TimestampTZNSKind}, TimestampTZNS(5)},
		{iceberg.Decimal{Val: decimal128.FromBigInt(dec.Unscaled()), Scale: 2}, Type{Kind: DecimalKind, Precision: 5, Scale: 2}, dec},
		{id, Type{Kind: UUIDKind}, id.String()},
		{int32(7), Type{Kind: IntKind}, int64(7)},
	} {
		got, err := icebergValue(tc.value, tc.typ)
		if err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%T %v: got %#v, %v, want %#v", tc.value, tc.typ, got, err, tc.want)
		}
	}
	for _, tc := range []struct {
		value any
		typ   Type
	}{
		{"not hex", Type{Kind: BinaryKind}},
		{"not a time", Type{Kind: TimeKind}},
		{struct{}{}, Type{Kind: IntKind}},
	} {
		if _, err := icebergValue(tc.value, tc.typ); err == nil {
			t.Errorf("accepted %#v", tc.value)
		}
	}
}

func TestIcebergFilterTranslation(t *testing.T) {
	cols := []Column{{Name: "x", Type: Type{Kind: IntKind}}, {Name: "y", Type: Type{Kind: UUIDKind}}}
	for _, tc := range []struct {
		p    *Predicate
		want iceberg.Operation
	}{
		{&Predicate{Op: "=", Value: int64(1)}, iceberg.OpEQ},
		{&Predicate{Op: "<=>", Value: int64(1)}, iceberg.OpEQ},
		{&Predicate{Op: "!=", Value: int64(1)}, iceberg.OpNEQ},
		{&Predicate{Op: "<>", Value: int64(1)}, iceberg.OpNEQ},
		{&Predicate{Op: "<", Value: int64(1)}, iceberg.OpLT},
		{&Predicate{Op: "<=", Value: int64(1)}, iceberg.OpLTEQ},
		{&Predicate{Op: ">", Value: int64(1)}, iceberg.OpGT},
		{&Predicate{Op: ">=", Value: int64(1)}, iceberg.OpGTEQ},
		{&Predicate{Op: "IS NULL"}, iceberg.OpIsNull},
		{&Predicate{Op: "IS NOT NULL"}, iceberg.OpNotNull},
		{&Predicate{Op: "AND", Children: []*Predicate{{Op: "=", Value: int64(1)}, {Op: ">", Value: int64(0)}}}, iceberg.OpAnd},
		{&Predicate{Op: "OR", Children: []*Predicate{{Op: "=", Value: int64(1)}, {Op: ">", Value: int64(0)}}}, iceberg.OpOr},
		{&Predicate{Op: "AND", Children: []*Predicate{nil, {Op: "=", Value: int64(1)}}}, iceberg.OpEQ},
	} {
		got := icebergFilter(tc.p, cols)
		if got == nil || got.Op() != tc.want {
			t.Errorf("%#v: got %v, want %v", tc.p, got, tc.want)
		}
	}
	for _, value := range []any{true, int64(1), float64(1.5), "text", []byte{1}, Date(1), Time(1), Timestamp(1), TimestampTZ(1), TimestampNS(1), TimestampTZNS(1), mustDecimal(t, "1.25")} {
		if got := icebergFilter(&Predicate{Op: "=", Value: value}, cols); got == nil {
			t.Errorf("could not translate %T", value)
		}
	}
	cols[0].Type.Kind = FloatKind
	if icebergFilter(&Predicate{Op: "=", Value: float64(1.5)}, cols) == nil {
		t.Fatal("float filter")
	}
	if icebergFilter(&Predicate{Op: "=", Column: 1, Value: "00112233-4455-6677-8899-aabbccddeeff"}, cols) == nil {
		t.Fatal("UUID filter")
	}
	for _, p := range []*Predicate{
		nil, {Op: "AND"}, {Op: "OR", Children: []*Predicate{nil}},
		{Op: "OR", Children: []*Predicate{{Op: "=", Value: int64(1)}, nil}},
		{Op: "=", Column: -1}, {Op: "=", Column: 2}, {Op: "LIKE", Value: "a"},
		{Op: "=", Value: math.NaN()}, {Op: "=", Value: nil},
		{Op: "=", Column: 1, Value: "bad"},
	} {
		if got := icebergFilter(p, cols); got != nil {
			t.Errorf("%#v: unexpected %v", p, got)
		}
	}
}

func TestIcebergAdapterLifecycle(t *testing.T) {
	catalog, raw := newLocalCatalogTable(t)
	ctx := context.Background()
	if _, err := NewIcebergTable(nil); !IsCode(err, InvalidArgument) {
		t.Fatalf("nil table: %v", err)
	}
	if _, err := (*IcebergCatalog)(nil).Load(ctx, []string{"db", "events"}); !IsCode(err, InvalidArgument) {
		t.Fatalf("nil catalog: %v", err)
	}
	if _, err := catalog.Load(ctx, []string{"db", "missing"}); err == nil {
		t.Fatal("missing table")
	}
	table, err := NewIcebergTable(raw)
	if err != nil {
		t.Fatal(err)
	}
	s := NewSession()
	if err := s.Register("events", table); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(ctx, "INSERT INTO events VALUES (1, 'one'), (2, 'two')"); err != nil {
		t.Fatal(err)
	}
	if err := table.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	it, err := table.Scan(ctx, ScanRequest{Columns: []int{1, 0}})
	if err != nil {
		t.Fatal(err)
	}
	rows, err := collectRows(it)
	if err != nil || !reflect.DeepEqual(rows, []Row{{"one", int64(1)}, {"two", int64(2)}}) {
		t.Fatalf("scan: %#v, %v", rows, err)
	}
	it, err = table.Scan(ctx, ScanRequest{Columns: []int{}})
	if err != nil {
		t.Fatal(err)
	}
	rows, err = collectRows(it)
	if err != nil || len(rows) != 2 || len(rows[0]) != 0 {
		t.Fatalf("empty projection: %#v, %v", rows, err)
	}
	if _, err := table.Scan(ctx, ScanRequest{Columns: []int{9}}); !IsCode(err, InvalidArgument) {
		t.Fatalf("bad projection: %v", err)
	}
	for _, sel := range []*SnapshotSelection{{}, {ID: ptrInt64(0)}, {ID: ptrInt64(1), Ref: "main"}, {Ref: "missing"}, {ID: ptrInt64(123)}} {
		if _, err := table.Snapshot(ctx, sel); err == nil {
			t.Errorf("accepted %#v", sel)
		}
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := table.Snapshot(cancelled, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled snapshot: %v", err)
	}
	it, err = table.Scan(ctx, ScanRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := it.Next(); !isEOF(err) {
		t.Fatalf("closed scan: %v", err)
	}
	snap, err := table.Snapshot(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := table.Apply(ctx, rawTableForTest{}, TableChange{}); !IsCode(err, Conflict) {
		t.Fatalf("foreign snapshot: %v", err)
	}
	if err := table.Apply(ctx, snap, TableChange{Mode: "bad"}); !IsCode(err, InvalidOperation) {
		t.Fatalf("bad mode: %v", err)
	}
	if err := table.Apply(ctx, snap, TableChange{Mode: AppendRows, Rows: []Row{{"bad"}}}); err == nil {
		t.Fatal("invalid row")
	}
	if err := table.Apply(ctx, snap, TableChange{Mode: ReplacePartitions}); err != nil {
		t.Fatalf("empty partition overwrite: %v", err)
	}
	if err := table.Apply(ctx, snap, TableChange{Mode: AppendRows, Rows: []Row{{int64(3), "three"}}}); err != nil {
		t.Fatal(err)
	}
	if err := table.Apply(ctx, snap, TableChange{Mode: AppendRows}); !IsCode(err, Conflict) {
		t.Fatalf("stale snapshot: %v", err)
	}
	if err := table.Apply(ctx, snap, TableChange{Mode: ReplacePartitions}); !IsCode(err, Conflict) {
		t.Fatalf("stale empty partition overwrite: %v", err)
	}
}

func ptrInt64(n int64) *int64 { return &n }

type rawTableForTest struct{}

func (rawTableForTest) Columns() []Column { return nil }
func (rawTableForTest) Scan(context.Context, ScanRequest) (RowIterator, error) {
	return nil, io.EOF
}
