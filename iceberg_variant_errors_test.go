package icebergsql

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/iceberg-go"
	icebergio "github.com/apache/iceberg-go/io"
	icebergtable "github.com/apache/iceberg-go/table"
)

type failingOpenFS struct {
	icebergio.IO
	path string
	err  error
}

func (fs failingOpenFS) Open(ctx context.Context, _ string) (icebergio.File, error) {
	if fs.err != nil {
		return nil, fs.err
	}
	return fs.IO.Open(ctx, fs.path)
}

func TestNestedParquetOpenFailures(t *testing.T) {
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
	fs, err := raw.FS(ctx)
	if err != nil {
		t.Fatal(err)
	}
	invalid := filepath.Join(t.TempDir(), "invalid.parquet")
	if err := os.WriteFile(invalid, []byte("invalid parquet"), 0600); err != nil {
		t.Fatal(err)
	}
	cols, err := icebergColumns(raw.Schema())
	if err != nil {
		t.Fatal(err)
	}
	boom := errors.New("file open failed")
	for _, tc := range []struct {
		name   string
		fs     icebergio.IO
		schema *iceberg.Schema
		want   error
	}{
		{"open", failingOpenFS{IO: fs, err: boom}, raw.Schema(), boom},
		{"corrupt", failingOpenFS{IO: fs, path: invalid}, raw.Schema(), nil},
		{"schema mismatch", fs, iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.String}), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scan := raw.Scan()
			tasks, err := scan.PlanFiles(ctx)
			if err != nil || len(tasks) != 1 {
				closeTestResource(t, scan)
				t.Fatalf("plan: %v, %d tasks", err, len(tasks))
			}
			r := &nestedVariantRows{ctx: ctx, scan: scan, table: raw, fs: tc.fs, tasks: tasks, schema: tc.schema, columns: cols, indexes: []int{0}}
			_, err = r.Next()
			if err == nil || tc.want != nil && !errors.Is(err, tc.want) || !r.closed {
				t.Fatalf("read: %v, closed %t", err, r.closed)
			}
		})
	}
}

func TestNestedScanSetupFailures(t *testing.T) {
	ctx := context.Background()
	_, raw := newLocalCatalogTable(t)
	boom := errors.New("filesystem unavailable")
	broken := icebergtable.New(raw.Identifier(), raw.Metadata(), raw.MetadataLocation(),
		func(context.Context) (icebergio.IO, error) { return nil, boom }, nil)
	snapshot := &icebergSnapshot{table: broken, schema: raw.Schema()}
	if _, err := snapshot.scanNestedVariants(ctx, nil); !errors.Is(err, boom) {
		t.Fatalf("filesystem: %v", err)
	}
	snapshot.selection = &SnapshotSelection{}
	if _, err := snapshot.scanNestedVariants(ctx, nil); !IsCode(err, InvalidArgument) {
		t.Fatalf("selection: %v", err)
	}
}
