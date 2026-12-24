package icebergsql

import (
	"context"
	"errors"
	"math"
	"os"
	"reflect"
	"testing"
)

func TestSpillRowRoundTrip(t *testing.T) {
	d, err := ParseDecimal("-123.4500")
	if err != nil {
		t.Fatal(err)
	}
	v, err := ParseVariant(`{"a":[1,"two"]}`)
	if err != nil {
		t.Fatal(err)
	}
	g, err := ParseGeometry("POINT ZM (1 2 3 4)")
	if err != nil {
		t.Fatal(err)
	}
	geog, err := ParseGeography("POINT (5 6)")
	if err != nil {
		t.Fatal(err)
	}
	row := Row{nil, false, true, int64(-99), float64(1.25), "hello", []byte{0, 255}, d,
		Date(-3), Time(5), Timestamp(7), TimestampTZ(8), TimestampNS(9), TimestampTZNS(10),
		Interval{Months: -1, Days: 2, Microseconds: 3, Qualifier: "calendar"},
		[]any{int64(4), nil, StructValue{"x", MapValue{{"k", int64(5)}}}}, v, g, geog}
	data, err := encodeSpillRow(row)
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeSpillRow(data)
	if err != nil || !reflect.DeepEqual(got, row) {
		t.Fatalf("round trip: %#v, %v", got, err)
	}
	for _, bad := range [][]byte{nil, {255}, {spillArray, 255}, append(append([]byte(nil), data...), 0)} {
		if _, err := decodeSpillRow(bad); err == nil {
			t.Fatalf("accepted invalid spill data %v", bad)
		}
	}
	if _, err := encodeSpillRow(Row{struct{}{}}); err == nil {
		t.Fatal("accepted unsupported value")
	}
	nan, err := encodeSpillRow(Row{math.NaN()})
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := decodeSpillRow(nan)
	if err != nil || !math.IsNaN(testType[float64](t, decoded[0])) {
		t.Fatalf("NaN: %v, %v", decoded, err)
	}
}

func TestMergeSpillsAndCleansUp(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cols := []Column{{Name: "id", Type: Type{Kind: LongKind}, Nullable: true}, {Name: "label", Type: Type{Kind: StringKind}}}
	rows := make([]Row, 3000)
	for i := range rows {
		rows[i] = Row{int64(i), "source"}
	}
	rows = append(rows, Row{nil, "null"})
	source, err := NewMemoryTable(cols, rows)
	if err != nil {
		t.Fatal(err)
	}
	target, err := NewMemoryTable(cols, []Row{{int64(1), "old"}, {int64(5000), "gone"}, {nil, "null"}})
	if err != nil {
		t.Fatal(err)
	}
	limits := DefaultLimits()
	limits.MaxWorkingMemoryBytes = 4096
	limits.SpillDirectory = dir
	limits.MaxSpillBytes = 32 << 20
	s, err := NewSessionWithLimits(limits)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Register("src", source); err != nil {
		t.Fatal(err)
	}
	if err := s.Register("dst", target); err != nil {
		t.Fatal(err)
	}
	assertClean := func() {
		t.Helper()
		entries, err := os.ReadDir(dir)
		if err != nil || len(entries) != 0 {
			t.Fatalf("spill cleanup: %v, %v", entries, err)
		}
	}
	res, err := s.Exec(ctx, `MERGE INTO dst t USING src s ON t.id = s.id
		WHEN MATCHED THEN UPDATE SET label = s.label
		WHEN NOT MATCHED BY SOURCE AND t.id IS NOT NULL THEN DELETE`)
	if err != nil || res.RowsAffected != 2 {
		t.Fatalf("merge: %#v, %v", res, err)
	}
	assertClean()
	got, err := s.Query(ctx, "SELECT id, label FROM dst ORDER BY id NULLS LAST")
	if err != nil || !reflect.DeepEqual(got.Rows, []Row{{int64(1), "source"}, {nil, "null"}}) {
		t.Fatalf("result: %#v, %v", got, err)
	}

	// A non-equality condition uses the same bounded source without an index.
	res, err = s.Exec(ctx, "MERGE INTO dst t USING src s ON t.id + 0 = s.id WHEN MATCHED THEN DELETE")
	if err != nil || res.RowsAffected != 1 {
		t.Fatalf("non-equality merge: %#v, %v", res, err)
	}
	assertClean()

	limits.MaxSpillBytes = 1024
	limited, err := NewSessionWithLimits(limits)
	if err != nil {
		t.Fatal(err)
	}
	if err := limited.Register("src", source); err != nil {
		t.Fatal(err)
	}
	if err := limited.Register("dst", target); err != nil {
		t.Fatal(err)
	}
	if _, err := limited.Exec(ctx, "MERGE INTO dst t USING src s ON t.id = s.id WHEN MATCHED THEN DELETE"); !IsCode(err, LimitExceeded) {
		t.Fatalf("spill limit: %v", err)
	}
	assertClean()

	boom := errors.New("source close failed")
	broken := &failingTable{rows: rows, closeErr: boom}
	limits.MaxSpillBytes = 32 << 20
	limited, err = NewSessionWithLimits(limits)
	if err != nil {
		t.Fatal(err)
	}
	if err := limited.Register("src", broken); err != nil {
		t.Fatal(err)
	}
	if err := limited.Register("dst", target); err != nil {
		t.Fatal(err)
	}
	if _, err := limited.Exec(ctx, "MERGE INTO dst t USING src s ON t.id = s.x WHEN MATCHED THEN DELETE"); !errors.Is(err, boom) {
		t.Fatalf("source close: %v", err)
	}
	assertClean()
}
