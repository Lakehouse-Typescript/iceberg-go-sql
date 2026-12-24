package icebergsql

import (
	"context"
	"errors"
	"iter"
	"testing"
	"time"

	icebergio "github.com/apache/iceberg-go/io"
	icebergtable "github.com/apache/iceberg-go/table"
)

type failedRemovalFS struct {
	icebergio.WriteFileIO
	err error
}

func (f *failedRemovalFS) Remove(context.Context, string) error { return f.err }

type readOnlyFS struct{ icebergio.IO }

type manifestOpenFailureFS struct {
	icebergio.IO
	path string
	err  error
}

func (f *manifestOpenFailureFS) Open(ctx context.Context, path string) (icebergio.File, error) {
	if path == f.path {
		return nil, f.err
	}
	return f.IO.Open(ctx, path)
}

type statisticsMetadata struct{ icebergtable.Metadata }

func (*statisticsMetadata) Statistics() iter.Seq[icebergtable.StatisticsFile] {
	return func(yield func(icebergtable.StatisticsFile) bool) {
		yield(icebergtable.StatisticsFile{StatisticsPath: "stats.puffin"})
	}
}

func (*statisticsMetadata) PartitionStatistics() iter.Seq[icebergtable.PartitionStatisticsFile] {
	return func(yield func(icebergtable.PartitionStatisticsFile) bool) {
		yield(icebergtable.PartitionStatisticsFile{StatisticsPath: "partition-stats.puffin"})
	}
}

func TestExpirationStorageFailuresAndCommittedCleanup(t *testing.T) {
	ctx := context.Background()
	c, raw := newLocalCatalogTable(t)
	s := NewSession()
	if err := s.AttachCatalog("local", c, "db"); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"INSERT INTO events VALUES (1, 'one')",
		"INSERT OVERWRITE events VALUES (2, 'two')",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := c.catalog.LoadTable(ctx, raw.Identifier())
	if err != nil {
		t.Fatal(err)
	}
	fs, err := raw.FS(ctx)
	if err != nil {
		t.Fatal(err)
	}
	wfs, ok := fs.(icebergio.WriteFileIO)
	if !ok {
		t.Fatal("local filesystem is not writable")
	}
	boom := errors.New("storage unavailable")
	makeTable := func(io icebergtable.FSysF) *icebergtable.Table {
		return icebergtable.New(raw.Identifier(), raw.Metadata(), raw.MetadataLocation(), io, c.catalog)
	}
	broken := makeTable(func(context.Context) (icebergio.IO, error) { return nil, boom })
	if _, err := c.expireSnapshots(ctx, broken, nil); !errors.Is(err, boom) {
		t.Fatalf("filesystem failure: %v", err)
	}
	readonly := makeTable(func(context.Context) (icebergio.IO, error) { return readOnlyFS{fs}, nil })
	if _, err := c.expireSnapshots(ctx, readonly, nil); !errors.Is(err, icebergtable.ErrWriteIORequired) {
		t.Fatalf("read-only storage: %v", err)
	}
	snap := raw.Metadata().CurrentSnapshot()
	manifests, err := snap.Manifests(ctx, fs)
	if err != nil || len(manifests) == 0 {
		t.Fatalf("manifests: %v", err)
	}
	failedFS := &manifestOpenFailureFS{IO: fs, path: manifests[0].FilePath(), err: boom}
	if _, err := expirationFiles(ctx, raw, failedFS); !errors.Is(err, boom) {
		t.Fatalf("manifest entries: %v", err)
	}
	before := len(raw.Metadata().Snapshots())
	time.Sleep(5 * time.Millisecond)
	cleanupFailure := makeTable(func(context.Context) (icebergio.IO, error) {
		return &failedRemovalFS{WriteFileIO: wfs, err: boom}, nil
	})
	_, err = c.expireSnapshots(ctx, cleanupFailure, map[string]any{
		"older_than": TimestampTZ(time.Now().Add(-time.Millisecond).UnixMicro()), "retain_last": int64(1),
	})
	if !IsCode(err, InvalidOperation) || !errors.Is(err, boom) {
		t.Fatalf("cleanup after commit: %v", err)
	}
	fresh, err := c.catalog.LoadTable(ctx, raw.Identifier())
	if err != nil || len(fresh.Metadata().Snapshots()) >= before {
		t.Fatalf("expiration did not commit: %v", err)
	}
}

func TestExpirationTracksStatistics(t *testing.T) {
	_, raw := newLocalCatalogTable(t)
	table := icebergtable.New(raw.Identifier(), &statisticsMetadata{raw.Metadata()}, raw.MetadataLocation(), nil, nil)
	files, err := expirationFiles(context.Background(), table, nil)
	if err != nil || files["stats.puffin"] != expiredStatistics || files["partition-stats.puffin"] != expiredStatistics {
		t.Fatalf("statistics: %v, %v", files, err)
	}
}

func TestMaintenanceValidationAndStorage(t *testing.T) {
	ctx := context.Background()
	c, raw := newLocalCatalogTable(t)
	cols, err := icebergColumns(raw.Schema())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := compactionConfig(raw, map[string]string{"target-file-size-bytes": "1000", "min-file-size-bytes": "2000"}); !IsCode(err, InvalidArgument) {
		t.Fatalf("invalid compaction configuration: %v", err)
	}
	for _, where := range []string{"id = 1 GROUP BY id", "id = 1 HAVING TRUE", "id = 1 UNION SELECT 1", "id = 1 LIMIT 2"} {
		if _, err := maintenanceFilter(ctx, where, cols); err == nil {
			t.Errorf("accepted non-predicate %s", where)
		}
	}
	if _, err := maintenanceSortOrder(raw, "("); err == nil {
		t.Fatal("invalid sort expression accepted")
	}
	s := NewSession()
	if err := s.AttachCatalog("local", c, "db"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(ctx, "INSERT INTO events VALUES (1, 'one')"); err != nil {
		t.Fatal(err)
	}
	raw, err = c.catalog.LoadTable(ctx, raw.Identifier())
	if err != nil {
		t.Fatal(err)
	}
	boom := errors.New("storage unavailable")
	broken := icebergtable.New(raw.Identifier(), raw.Metadata(), raw.MetadataLocation(),
		func(context.Context) (icebergio.IO, error) { return nil, boom }, c.catalog)
	for _, run := range []func() error{
		func() error { _, err := rewriteDataFiles(ctx, broken, nil); return err },
		func() error { _, err := rewritePositionDeleteFiles(ctx, broken, nil); return err },
		func() error { _, err := removeOrphanFiles(ctx, broken, map[string]any{"dry_run": true}); return err },
	} {
		if err := run(); err == nil {
			t.Error("storage failure was ignored")
		}
	}
	if _, err := removeOrphanFiles(ctx, raw, map[string]any{"prefix_mismatch_mode": 1}); !IsCode(err, InvalidArgument) {
		t.Fatalf("invalid prefix mode: %v", err)
	}
}

func TestIcebergAlterTableFailurePropagation(t *testing.T) {
	ctx := context.Background()
	c, _ := newLocalCatalogTable(t)
	name := []string{"db", "events"}
	for _, tc := range []struct {
		changes []Alteration
		props   map[string]string
	}{
		{changes: []Alteration{{Action: "remove-properties", Names: []string{"format-version"}}}},
		{changes: []Alteration{{Action: "set-location", NewName: ""}}},
		{changes: []Alteration{{Action: "write-order", Order: []SortFieldDefinition{
			{PartitionField: PartitionField{Transform: "identity", Source: "missing"}},
		}}}},
		{changes: []Alteration{{Action: "drop", Path: []string{"missing"}}}},
		{changes: []Alteration{{Action: "add-partition", Partition: &PartitionField{Transform: "identity", Source: "missing"}}}},
		{props: map[string]string{"format-version": "3"}},
	} {
		if err := c.AlterTable(ctx, name, tc.changes, tc.props); err == nil {
			t.Errorf("accepted invalid alteration %#v", tc)
		}
	}
	if _, err := c.CreateTable(ctx, []string{"db", "invalid"}, TableDefinition{
		Columns:    []Column{{Name: "id", Type: Type{Kind: IntKind}}},
		Partitions: []PartitionField{{Transform: "identity", Source: "missing"}},
	}); err == nil {
		t.Fatal("invalid partition accepted")
	}
}
