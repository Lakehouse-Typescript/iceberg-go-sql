//go:build sparkinterop

package icebergsql

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/apache/iceberg-go/catalog/hadoop"
)

func TestSparkInterop(t *testing.T) {
	jar := os.Getenv("SPARK_ICEBERG_JAR")
	if jar == "" {
		t.Fatal("SPARK_ICEBERG_JAR must point to the Spark 4 Iceberg runtime JAR")
	}
	if _, err := os.Stat(jar); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	warehouse := t.TempDir()
	cat, err := hadoop.NewCatalog(ctx, "local", warehouse, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestResource(t, cat)
	s := NewSession()
	if err := s.AttachCatalog("local", NewIcebergCatalog(cat), "db"); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"CREATE NAMESPACE db",
		"CREATE TABLE events (id BIGINT NOT NULL, kind STRING, ts TIMESTAMP) USING ICEBERG",
		"INSERT INTO events VALUES (1, 'go', TIMESTAMP '2025-01-01 12:00:00'), (2, 'go', TIMESTAMP '2025-01-02 12:00:00')",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	table, err := cat.LoadTable(ctx, []string{"db", "events"})
	if err != nil {
		t.Fatal(err)
	}
	millis := table.Metadata().CurrentSnapshot().TimestampMs
	python := os.Getenv("SPARK_PYTHON")
	if python == "" {
		python = "python3"
	}
	runSpark := func(extra ...string) {
		t.Helper()
		args := []string{filepath.Join("testdata", "spark-interop.py"), warehouse, strconv.FormatInt(millis, 10)}
		cmd := exec.CommandContext(ctx, python, append(args, extra...)...)
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("Spark round trip: %v\n%s", err, output)
		}
	}
	runSpark()
	for _, tc := range []struct {
		sql  string
		args []any
		want []Row
	}{
		{"SELECT id, kind, source FROM events ORDER BY id", nil, []Row{{int64(1), "go", nil}, {int64(2), "go", nil}, {int64(3), "spark", "spark"}}},
		{"SELECT id FROM events TIMESTAMP AS OF $1 ORDER BY id", []any{(millis + 999) / 1000}, []Row{{int64(1)}, {int64(2)}}},
	} {
		r, err := s.Query(ctx, tc.sql, tc.args...)
		if err != nil || !reflect.DeepEqual(r.Rows, tc.want) {
			t.Fatalf("%s: %#v, %v", tc.sql, r, err)
		}
	}
	for _, tc := range []struct {
		sql  string
		rows int64
	}{
		{"UPDATE events SET kind = 'updated' WHERE kind = 'spark'", 1},
		{"DELETE FROM events WHERE kind = 'go' AND id = 2", 1},
	} {
		result, err := s.Exec(ctx, tc.sql)
		if err != nil || result.RowsAffected != tc.rows {
			t.Fatalf("%s: %#v, %v", tc.sql, result, err)
		}
	}
	runSpark("verify")
}
