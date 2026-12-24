package icebergsql

import (
	"context"
	"errors"
	"iter"
	"reflect"
	"testing"

	"github.com/apache/iceberg-go"
	icebergcatalog "github.com/apache/iceberg-go/catalog"
	icebergio "github.com/apache/iceberg-go/io"
	icebergtable "github.com/apache/iceberg-go/table"
	icebergview "github.com/apache/iceberg-go/view"
)

type listingFailureCatalog struct {
	icebergcatalog.TableCatalog
	icebergcatalog.ViewCatalog
	icebergcatalog.NamespaceCatalog
	err error
}

func (c *listingFailureCatalog) ListTables(context.Context, icebergtable.Identifier) iter.Seq2[icebergtable.Identifier, error] {
	return func(yield func(icebergtable.Identifier, error) bool) { yield(nil, c.err) }
}

func (c *listingFailureCatalog) ListViews(context.Context, icebergtable.Identifier) iter.Seq2[icebergtable.Identifier, error] {
	return func(yield func(icebergtable.Identifier, error) bool) { yield(nil, c.err) }
}

func (c *listingFailureCatalog) ListNamespaces(context.Context, icebergtable.Identifier) ([]icebergtable.Identifier, error) {
	return nil, c.err
}

func (c *listingFailureCatalog) LoadTable(context.Context, icebergtable.Identifier) (*icebergtable.Table, error) {
	return nil, icebergcatalog.ErrNoSuchTable
}

func (c *listingFailureCatalog) LoadView(context.Context, icebergtable.Identifier) (*icebergview.View, error) {
	return nil, c.err
}

func TestIcebergListingAndViewLookupErrors(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("catalog unavailable")
	for _, c := range []*IcebergCatalog{nil, NewIcebergCatalog(nil)} {
		if _, err := c.ListTables(ctx, nil); !IsCode(err, InvalidArgument) {
			t.Errorf("nil tables: %v", err)
		}
		if _, err := c.ListViews(ctx, nil); !IsCode(err, InvalidArgument) {
			t.Errorf("nil views: %v", err)
		}
		if _, err := c.ListNamespaces(ctx, nil); !IsCode(err, InvalidArgument) {
			t.Errorf("nil namespaces: %v", err)
		}
	}
	c := NewIcebergCatalog(&listingFailureCatalog{err: boom})
	if _, err := c.ListTables(ctx, nil); !IsCode(err, InvalidArgument) {
		t.Fatalf("missing namespace: %v", err)
	}
	if views, err := c.ListViews(ctx, nil); err != nil || len(views) != 0 {
		t.Fatalf("empty namespace: %v, %v", views, err)
	}
	for _, list := range []func(context.Context, []string) ([][]string, error){c.ListTables, c.ListViews, c.ListNamespaces} {
		if _, err := list(ctx, []string{"db"}); !errors.Is(err, boom) {
			t.Errorf("listing failure: %v", err)
		}
	}
	if _, err := c.Load(ctx, []string{"db", "v"}); !errors.Is(err, boom) {
		t.Fatalf("view lookup: %v", err)
	}
	for _, err := range []error{iceberg.ErrNotImplemented, icebergcatalog.ErrNoSuchView} {
		c := NewIcebergCatalog(&listingFailureCatalog{err: err})
		if views, listErr := c.ListViews(ctx, []string{"db"}); len(views) != 0 || (errors.Is(err, iceberg.ErrNotImplemented) && listErr != nil) {
			t.Errorf("views: %v, %v", views, listErr)
		}
		if _, got := c.Load(ctx, []string{"db", "v"}); !IsCode(got, NotFound) {
			t.Errorf("missing view: %v", got)
		}
	}
	tableOnly := NewIcebergCatalog(&tableOnlyCatalog{})
	if _, err := tableOnly.ListNamespaces(ctx, nil); !IsCode(err, Unsupported) {
		t.Fatalf("namespace capability: %v", err)
	}
	if views, err := tableOnly.ListViews(ctx, []string{"db"}); len(views) != 0 || err != nil {
		t.Fatalf("view capability: %v, %v", views, err)
	}
}

type schemaMetadata struct {
	icebergtable.Metadata
	schema *iceberg.Schema
}

func (m *schemaMetadata) CurrentSchema() *iceberg.Schema { return m.schema }

type schemaRefreshCatalog struct {
	icebergcatalog.TableCatalog
	table *icebergtable.Table
}

func (c *schemaRefreshCatalog) LoadTable(context.Context, icebergtable.Identifier) (*icebergtable.Table, error) {
	return c.table, nil
}

func TestIcebergRejectsInvalidSchemaOnLoadAndRefresh(t *testing.T) {
	ctx := context.Background()
	_, raw := newLocalCatalogTable(t)
	bad := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "bad", Type: iceberg.PrimitiveTypes.Int32, WriteDefault: "bad"})
	fs, err := raw.FS(ctx)
	if err != nil {
		t.Fatal(err)
	}
	catalog := &schemaRefreshCatalog{}
	broken := icebergtable.New(raw.Identifier(), &schemaMetadata{Metadata: raw.Metadata(), schema: bad}, raw.MetadataLocation(),
		func(context.Context) (icebergio.IO, error) { return fs, nil }, catalog)
	catalog.table = broken
	if _, err := NewIcebergTable(broken); !IsCode(err, InvalidCast) {
		t.Fatalf("invalid schema: %v", err)
	}
	missing := icebergtable.New(raw.Identifier(), &schemaMetadata{Metadata: raw.Metadata()}, raw.MetadataLocation(), nil, nil)
	if _, err := NewIcebergTable(missing); !IsCode(err, InvalidArgument) {
		t.Fatalf("missing schema: %v", err)
	}
	valid := icebergtable.New(raw.Identifier(), raw.Metadata(), raw.MetadataLocation(),
		func(context.Context) (icebergio.IO, error) { return fs, nil }, catalog)
	table, err := NewIcebergTable(valid)
	if err != nil {
		t.Fatal(err)
	}
	original := table.Columns()
	if err := table.Refresh(ctx); !IsCode(err, InvalidCast) {
		t.Fatalf("invalid refresh: %v", err)
	}
	if !reflect.DeepEqual(original, table.Columns()) {
		t.Fatal("invalid refresh replaced the current schema")
	}
}

func TestDescribeIcebergDocumentationAndLocation(t *testing.T) {
	ctx := context.Background()
	c, _ := newLocalCatalogTable(t)
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Doc: "Event identifier"},
		iceberg.NestedField{ID: 2, Name: "label", Type: iceberg.PrimitiveTypes.String})
	raw, err := c.catalog.CreateTable(ctx, icebergtable.Identifier{"db", "documented"}, schema)
	if err != nil {
		t.Fatal(err)
	}
	s := NewSession()
	if err := s.AttachCatalog("local", c, "db"); err != nil {
		t.Fatal(err)
	}
	r, err := s.Query(ctx, "DESCRIBE EXTENDED documented")
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Rows) < 6 || !reflect.DeepEqual(r.Rows[:2], []Row{{"id", "int", "Event identifier"}, {"label", "string", nil}}) ||
		!reflect.DeepEqual(r.Rows[len(r.Rows)-1], Row{"Location", raw.Metadata().Location(), ""}) {
		t.Fatalf("describe: %#v", r.Rows)
	}
	if _, err := NewSession().Query(ctx, "SHOW TABLES IN missing"); !IsCode(err, NotFound) {
		t.Fatalf("missing catalog: %v", err)
	}
}
