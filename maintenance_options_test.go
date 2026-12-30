package icebergsql

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/apache/iceberg-go/catalog/hadoop"
	icebergio "github.com/apache/iceberg-go/io"
	icebergtable "github.com/apache/iceberg-go/table"
)

func TestMaintenanceOptionValidation(t *testing.T) {
	c, table := newLocalCatalogTable(t)
	ctx := context.Background()
	for _, tc := range []struct {
		args map[string]any
		code ErrorCode
	}{
		{map[string]any{"older_than": "bad"}, InvalidCast},
		{map[string]any{"older_than": TimestampTZ(time.Now().Add(time.Hour).UnixMicro())}, InvalidArgument},
		{map[string]any{"location": 1}, InvalidArgument},
		{map[string]any{"dry_run": "true"}, InvalidArgument},
		{map[string]any{"max_concurrent_deletes": 0}, InvalidArgument},
		{map[string]any{"equal_schemes": 1}, InvalidArgument},
		{map[string]any{"prefix_mismatch_mode": "unknown"}, InvalidArgument},
		{map[string]any{"stream_results": 1}, InvalidArgument},
	} {
		if _, err := removeOrphanFiles(ctx, table, tc.args); !IsCode(err, tc.code) {
			t.Errorf("orphan options %v: %v", tc.args, err)
		}
	}
	for _, mode := range []string{"ERROR", "IGNORE", "DELETE"} {
		_, err := removeOrphanFiles(ctx, table, map[string]any{
			"older_than": TimestampTZ(time.Now().Add(-48 * time.Hour).UnixMicro()),
			"location":   table.Location(), "dry_run": true, "max_concurrent_deletes": int64(2),
			"equal_schemes":        MapValue{{"s3a,s3n", "s3"}},
			"equal_authorities":    MapValue{{"old", "new"}},
			"prefix_mismatch_mode": mode, "stream_results": true,
		})
		if err != nil {
			t.Errorf("orphan options %s: %v", mode, err)
		}
	}
	for _, args := range []map[string]any{
		{"clean_expired_metadata": 1}, {"stream_results": 1}, {"max_concurrent_deletes": "bad"},
		{"older_than": "bad"}, {"retain_last": "bad"},
	} {
		if _, err := c.expireSnapshots(ctx, table, args); err == nil {
			t.Errorf("accepted expiration options %v", args)
		}
	}
	for _, args := range []map[string]any{
		{"strategy": 1}, {"branch": 1}, {"where": 1}, {"sort_order": 1},
	} {
		if _, err := rewriteDataFiles(ctx, table, args); err == nil {
			t.Errorf("accepted rewrite options %v", args)
		}
	}
	if _, err := rewritePositionDeleteFiles(ctx, table, map[string]any{"options": MapValue{
		{"min-input-files", "2"}, {"max-file-group-size-bytes", "10000"}, {"rewrite-all", "true"},
	}}); err != nil {
		t.Fatalf("position deletes: %v", err)
	}
	if _, err := rewriteDataFiles(ctx, table, map[string]any{
		"strategy": "sort", "sort_order": "id DESC", "where": "id >= 1", "branch": "main",
	}); err != nil {
		t.Fatalf("sorted rewrite: %v", err)
	}
	cols, err := icebergColumns(table.Schema())
	if err != nil {
		t.Fatal(err)
	}
	for _, where := range []string{"(", "id", "id = 1 ORDER BY id", "missing = 1", "id NOT IN (1,2)", "id IN (1, 1 / 0)"} {
		if _, err := maintenanceFilter(ctx, where, cols); err == nil {
			t.Errorf("accepted filter %s", where)
		}
	}
}

func newLocalCatalogTable(t *testing.T) (*IcebergCatalog, *icebergtable.Table) {
	t.Helper()
	ctx := context.Background()
	c, err := hadoop.NewCatalog(ctx, "local", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	s := NewSession()
	catalog := NewIcebergCatalog(c)
	if err := s.AttachCatalog("local", catalog, "db"); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{"CREATE NAMESPACE db", "CREATE TABLE events (id INT, label STRING) USING ICEBERG"} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	table, err := c.LoadTable(ctx, []string{"db", "events"})
	if err != nil {
		t.Fatal(err)
	}
	return catalog, table
}

func TestMaintenanceOptionsAndFilters(t *testing.T) {
	c, table := newLocalCatalogTable(t)
	ctx := context.Background()
	for _, tc := range []struct {
		value any
		code  ErrorCode
	}{
		{42, InvalidArgument}, {MapValue{{int64(1), "x"}}, InvalidArgument},
		{MapValue{{"x", int64(1)}}, InvalidArgument}, {MapValue{{"x", "1"}, {"x", "2"}}, InvalidArgument},
	} {
		if _, err := stringOptions(tc.value, "options"); !IsCode(err, tc.code) {
			t.Errorf("%#v: %v", tc.value, err)
		}
	}
	if got, err := stringOptions(MapValue{{"x", "1"}}, "options"); err != nil || !reflect.DeepEqual(got, map[string]string{"x": "1"}) {
		t.Fatalf("options: %v %v", got, err)
	}
	for _, tc := range []struct {
		options map[string]string
		code    ErrorCode
	}{
		{map[string]string{"target-file-size-bytes": "bad"}, InvalidArgument},
		{map[string]string{"target-file-size-bytes": "0"}, InvalidArgument},
		{map[string]string{"min-file-size-bytes": "-1"}, InvalidArgument},
		{map[string]string{"min-input-files": "0"}, InvalidArgument},
		{map[string]string{"rewrite-all": "bad"}, InvalidArgument},
		{map[string]string{"unknown": "1"}, Unsupported},
	} {
		if _, err := compactionConfig(table, tc.options); !IsCode(err, tc.code) {
			t.Errorf("%v: %v", tc.options, err)
		}
	}
	cfg, err := compactionConfig(table, map[string]string{"target-file-size-bytes": "1000", "min-file-size-bytes": "500", "max-file-size-bytes": "1500", "max-file-group-size-bytes": "5000", "min-input-files": "2", "rewrite-all": "true"})
	if err != nil || cfg.TargetFileSizeBytes != 1000 || cfg.MinInputFiles != 2 || !cfg.RewriteAll {
		t.Fatalf("config: %#v %v", cfg, err)
	}
	cols, err := icebergColumns(table.Schema())
	if err != nil {
		t.Fatal(err)
	}
	for _, where := range []string{"id > 1", "id BETWEEN 1 AND 5", "id IN (1,2)", "id >= 2 AND label IS NOT NULL", "id = 1 OR id = 2"} {
		filter, err := maintenanceFilter(ctx, where, cols)
		if err != nil || filter == nil {
			t.Errorf("%s: %v %v", where, filter, err)
		}
	}
	for _, where := range []string{"id + 1 > 3", "label LIKE 'a%'", "id = 1 ORDER BY id"} {
		if _, err := maintenanceFilter(ctx, where, cols); err == nil {
			t.Errorf("accepted %s", where)
		}
	}
	for _, order := range []string{"id DESC NULLS FIRST, label ASC NULLS LAST", "label"} {
		if got, err := maintenanceSortOrder(table, order); err != nil || got.IsUnsorted() {
			t.Errorf("%s: %v %v", order, got, err)
		}
	}
	for _, order := range []string{"missing", "id + 1", "id LIMIT 1"} {
		if _, err := maintenanceSortOrder(table, order); err == nil {
			t.Errorf("accepted %s", order)
		}
	}
	for _, tc := range []struct {
		args map[string]any
		code ErrorCode
	}{
		{map[string]any{"strategy": "zorder"}, Unsupported},
		{map[string]any{"strategy": "binpack", "sort_order": "id"}, InvalidArgument},
		{map[string]any{"options": int64(2)}, InvalidArgument},
		{map[string]any{"where": "label LIKE 'a%'"}, Unsupported},
		{map[string]any{"strategy": "sort"}, InvalidArgument},
	} {
		if _, err := rewriteDataFiles(ctx, table, tc.args); !IsCode(err, tc.code) {
			t.Errorf("rewrite %v: %v", tc.args, err)
		}
	}
	for _, tc := range []struct {
		args map[string]any
		code ErrorCode
	}{
		{map[string]any{"where": "id = 1"}, Unsupported},
		{map[string]any{"options": MapValue{{"min-input-files", "0"}}}, InvalidArgument},
		{map[string]any{"options": MapValue{{"max-file-group-size-bytes", "0"}}}, InvalidArgument},
		{map[string]any{"options": MapValue{{"rewrite-all", "bad"}}}, InvalidArgument},
		{map[string]any{"options": MapValue{{"unknown", "1"}}}, Unsupported},
	} {
		if _, err := rewritePositionDeleteFiles(ctx, table, tc.args); !IsCode(err, tc.code) {
			t.Errorf("position rewrite %v: %v", tc.args, err)
		}
	}
	for _, tc := range []struct {
		args map[string]any
		code ErrorCode
	}{
		{map[string]any{"snapshot_ids": []any{int64(1)}}, Unsupported},
		{map[string]any{"clean_expired_metadata": true}, Unsupported},
		{map[string]any{"stream_results": "bad"}, InvalidArgument},
		{map[string]any{"max_concurrent_deletes": int64(0)}, InvalidArgument},
		{map[string]any{"older_than": TimestampTZ(time.Now().Add(time.Hour).UnixMicro())}, InvalidArgument},
		{map[string]any{"retain_last": int64(0)}, InvalidArgument},
	} {
		if _, err := c.expireSnapshots(ctx, table, tc.args); !IsCode(err, tc.code) {
			t.Errorf("expire %v: %v", tc.args, err)
		}
	}
	for _, tc := range []struct {
		args map[string]any
		code ErrorCode
	}{
		{map[string]any{"file_list_view": "files"}, Unsupported},
		{map[string]any{"prefix_listing": true}, Unsupported},
		{map[string]any{"older_than": TimestampTZ(time.Now().Add(time.Hour).UnixMicro())}, InvalidArgument},
		{map[string]any{"dry_run": "bad"}, InvalidArgument},
		{map[string]any{"max_concurrent_deletes": int64(0)}, InvalidArgument},
		{map[string]any{"equal_schemes": "bad"}, InvalidArgument},
		{map[string]any{"prefix_mismatch_mode": "bad"}, InvalidArgument},
		{map[string]any{"stream_results": "bad"}, InvalidArgument},
	} {
		if _, err := removeOrphanFiles(ctx, table, tc.args); !IsCode(err, tc.code) {
			t.Errorf("orphan %v: %v", tc.args, err)
		}
	}
	for _, mode := range []string{"ERROR", "IGNORE", "DELETE"} {
		args := map[string]any{"dry_run": true, "stream_results": true, "prefix_listing": false, "prefix_mismatch_mode": mode, "equal_schemes": MapValue{{"s3a,s3n", "s3"}}, "equal_authorities": MapValue{{"old", "new"}}}
		if _, err := removeOrphanFiles(ctx, table, args); err != nil {
			t.Errorf("%s: %v", mode, err)
		}
	}
}

type removalTestFS struct {
	icebergio.WriteFileIO
	mu      sync.Mutex
	removed []string
}

func (f *removalTestFS) Remove(_ context.Context, path string) error {
	if path == "fail" {
		return errors.New("remove failed")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.removed = append(f.removed, path)
	return nil
}

type bulkRemovalTestFS struct{ *removalTestFS }

func (f *bulkRemovalTestFS) DeleteFiles(ctx context.Context, paths []string) ([]string, error) {
	var removed []string
	var err error
	for _, path := range paths {
		if e := f.Remove(ctx, path); e != nil {
			err = errors.Join(err, e)
		} else {
			removed = append(removed, path)
		}
	}
	return removed, err
}

func TestExpirationRemovalTracking(t *testing.T) {
	for _, mode := range []string{"single", "parallel", "bulk"} {
		t.Run(mode, func(t *testing.T) {
			fs := &removalTestFS{}
			tracked := &expirationFS{WriteFileIO: fs, files: map[string]expirationFileKind{"data": expiredData, "manifest": expiredManifest, "fail": expiredPositionDelete}, removed: make(map[string]bool), concurrency: 1}
			if mode == "parallel" {
				tracked.concurrency = 3
			}
			if mode == "bulk" {
				tracked.WriteFileIO = &bulkRemovalTestFS{fs}
			}
			removed, err := tracked.DeleteFiles(context.Background(), []string{"data", "manifest", "data", "fail", "unknown"})
			if err == nil || len(removed) != 4 {
				t.Fatalf("removed %#v, %v", removed, err)
			}
			if tracked.counts[expiredData] != 1 || tracked.counts[expiredManifest] != 1 || tracked.counts[expiredPositionDelete] != 0 {
				t.Fatalf("counts: %v", tracked.counts)
			}
		})
	}
}
