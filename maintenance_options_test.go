package icebergsql

import (
	"context"
	"testing"
	"time"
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
