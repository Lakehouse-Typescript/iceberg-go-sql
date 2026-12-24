package icebergsql

import (
	"context"
	"errors"
	"testing"
	"time"

	icebergtable "github.com/apache/iceberg-go/table"
)

func TestMaintenanceCommitFailures(t *testing.T) {
	ctx := context.Background()
	c, _ := newLocalCatalogTable(t)
	s := NewSession()
	if err := s.AttachCatalog("local", c, "db"); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"ALTER TABLE events SET TBLPROPERTIES ('commit.retry.num-retries' = '0')",
		"INSERT INTO events VALUES (1, 'one')",
		"ALTER TABLE events CREATE BRANCH audit",
		"INSERT INTO events VALUES (2, 'two')",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	for _, cause := range []error{icebergtable.ErrCommitFailed, icebergtable.ErrCommitRejected} {
		failed := NewIcebergCatalog(&failingCommitCatalog{TableCatalog: c.catalog, cause: cause})
		table, err := failed.catalog.LoadTable(ctx, []string{"db", "events"})
		if err != nil {
			t.Fatal(err)
		}
		_, err = rewriteDataFiles(ctx, table, map[string]any{
			"branch": "audit", "options": MapValue{{"rewrite-all", "true"}},
		})
		if !errors.Is(err, cause) || errors.Is(cause, icebergtable.ErrCommitFailed) && !IsCode(err, Conflict) {
			t.Errorf("rewrite with %v: %v", cause, err)
		}
	}
	if _, err := s.Exec(ctx, "ALTER TABLE events DROP BRANCH audit"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond)
	for _, cause := range []error{icebergtable.ErrCommitFailed, icebergtable.ErrCommitRejected} {
		failed := NewIcebergCatalog(&failingCommitCatalog{TableCatalog: c.catalog, cause: cause})
		table, err := failed.catalog.LoadTable(ctx, []string{"db", "events"})
		if err != nil {
			t.Fatal(err)
		}
		_, err = failed.expireSnapshots(ctx, table, map[string]any{
			"older_than": TimestampTZ(time.Now().Add(-time.Millisecond).UnixMicro()), "retain_last": int64(1),
		})
		if !errors.Is(err, cause) || errors.Is(cause, icebergtable.ErrCommitFailed) && !IsCode(err, Conflict) {
			t.Errorf("expiration with %v: %v", cause, err)
		}
	}
	table, err := c.catalog.LoadTable(ctx, []string{"db", "events"})
	if err != nil {
		t.Fatal(err)
	}
	fs, err := table.FS(ctx)
	if err != nil {
		t.Fatal(err)
	}
	boom := errors.New("manifest unavailable")
	if _, err := expirationFiles(ctx, table, failingOpenFS{IO: fs, err: boom}); !errors.Is(err, boom) {
		t.Fatalf("manifest read: %v", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := expirationFiles(cancelled, table, fs); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled expiration: %v", err)
	}
}
