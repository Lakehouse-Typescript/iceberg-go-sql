package icebergsql

import (
	"context"
	"errors"
	"math"
	"testing"

	icebergio "github.com/apache/iceberg-go/io"
	icebergtable "github.com/apache/iceberg-go/table"
)

func TestIcebergHistoricalContextBoundaries(t *testing.T) {
	ctx := context.Background()
	c, raw := newLocalCatalogTable(t)
	s := NewSession()
	if err := s.AttachCatalog("local", c, "db"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(ctx, "INSERT INTO events VALUES (1, 'one')"); err != nil {
		t.Fatal(err)
	}
	raw, err := c.catalog.LoadTable(ctx, raw.Identifier())
	if err != nil {
		t.Fatal(err)
	}
	table, err := NewIcebergTable(raw)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Register("raw", table); err != nil {
		t.Fatal(err)
	}
	if r, err := s.Query(ctx, "SELECT COUNT(*) FROM raw.files"); err != nil || len(r.Rows) != 1 {
		t.Fatalf("registered metadata: %#v, %v", r, err)
	}
	missing := int64(math.MaxInt64)
	if _, err := table.Snapshot(ctx, &SnapshotSelection{ID: &missing}); err == nil {
		t.Fatal("accepted an unknown snapshot")
	}
	snap, err := table.Snapshot(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	rangeTable := testType[*icebergSnapshot](t, snap)
	id := raw.Metadata().CurrentSnapshot().SnapshotID
	for _, selection := range []SnapshotRangeSelection{
		{Start: SnapshotSelection{}, End: SnapshotSelection{ID: &id}},
		{Start: SnapshotSelection{ID: &id}, End: SnapshotSelection{}},
	} {
		if _, err := rangeTable.SnapshotRange(ctx, selection); !IsCode(err, InvalidArgument) {
			t.Errorf("range %#v: %v", selection, err)
		}
	}
	if _, err := (&icebergRangeSnapshot{columns: table.Columns()}).Scan(ctx, ScanRequest{Columns: []int{99}}); !IsCode(err, InvalidArgument) {
		t.Fatalf("range projection: %v", err)
	}
	boom := errors.New("filesystem unavailable")
	broken := icebergtable.New(raw.Identifier(), raw.Metadata(), raw.MetadataLocation(),
		func(context.Context) (icebergio.IO, error) { return nil, boom }, c.catalog)
	if _, err := rewriteDataFiles(ctx, broken, nil); !errors.Is(err, boom) {
		t.Fatalf("rewrite planning: %v", err)
	}
}

func TestCombinedIcebergAlterationFailures(t *testing.T) {
	ctx := context.Background()
	c, _ := newLocalCatalogTable(t)
	for _, tc := range []struct {
		change Alteration
		code   ErrorCode
	}{
		{Alteration{Action: "add", Path: []string{"extra"}, Type: Type{Kind: IntKind}, HasDefault: true, Default: "bad"}, InvalidCast},
		{Alteration{Action: "set-default", Path: []string{"id"}, HasDefault: true, Default: "bad"}, InvalidCast},
		{Alteration{Action: "set-default", Path: []string{"missing"}, HasDefault: true, Default: int64(1)}, UnknownColumn},
	} {
		if err := c.AlterTable(ctx, []string{"db", "events"}, []Alteration{tc.change}, map[string]string{"owner": "me"}); !IsCode(err, tc.code) {
			t.Errorf("%s: %v", tc.change.Action, err)
		}
	}
}

func TestRegisteredViewAndSourceFailures(t *testing.T) {
	ctx := context.Background()
	s := NewSession()
	view, err := NewView(ViewDefinition{SQL: "SELECT 'bad' AS x", Columns: []Column{{Name: "x", Type: Type{Kind: IntKind}}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Register("v", view); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Query(ctx, "SELECT x FROM v"); !IsCode(err, InvalidCast) {
		t.Fatalf("view schema cast: %v", err)
	}
	boom := errors.New("catalog offline")
	if err := s.AttachCatalog("local", parentLookupFailure{boom}, "db"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Query(ctx, "SELECT * FROM unavailable"); !errors.Is(err, boom) {
		t.Fatalf("catalog failure: %v", err)
	}
	if err := s.Register("bad", &failingTable{rows: []Row{{int64(1)}, {"bad"}, {int64(2)}, {int64(3)}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Query(ctx, "SELECT x FROM bad ORDER BY x"); !IsCode(err, InvalidCast) {
		t.Fatalf("sort comparison: %v", err)
	}
}
