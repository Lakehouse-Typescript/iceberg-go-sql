package icebergsql

import (
	"context"
	"errors"
	"testing"

	icebergcatalog "github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/hadoop"
	icebergtable "github.com/apache/iceberg-go/table"
	icebergview "github.com/apache/iceberg-go/view"
)

type viewOnlyCatalog struct {
	icebergcatalog.TableCatalog
	icebergcatalog.ViewCatalog
}

type failingViewUpdates struct {
	*memoryViewCatalog
	err error
}

func (c *failingViewUpdates) UpdateView(context.Context, icebergtable.Identifier, []icebergview.Requirement, []icebergview.Update) (*icebergview.View, error) {
	return nil, c.err
}

type parentLookupFailure struct{ err error }

func (c parentLookupFailure) Load(_ context.Context, name []string) (Table, error) {
	if len(name) > 1 && name[len(name)-1] == "files" {
		return nil, failure(NotFound, "metadata table not found")
	}
	return nil, c.err
}

func TestViewCatalogCapabilitiesAndConflicts(t *testing.T) {
	ctx := context.Background()
	local, err := hadoop.NewCatalog(ctx, "local", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestResource(t, local)
	views := &memoryViewCatalog{Catalog: local, views: make(map[string]*icebergview.View)}
	c := NewIcebergCatalog(views)
	s := NewSession()
	if err := s.AttachCatalog("local", c, "db"); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"CREATE NAMESPACE db",
		"CREATE OR REPLACE VIEW v AS SELECT 1 AS id",
		"ALTER VIEW v SET TBLPROPERTIES ('owner' = 'me')",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	if _, err := s.Exec(ctx, "CREATE TEMP VIEW tmp TBLPROPERTIES ('owner' = 'me') AS SELECT 1"); !IsCode(err, Unsupported) {
		t.Fatalf("temporary properties: %v", err)
	}
	if s.catalogName([]string{"LOCAL", "db", "v"}) != "local" || s.catalogName([]string{"db", "v"}) != "local" {
		t.Fatal("catalog resolution failed")
	}
	def := ViewDefinition{SQL: "SELECT 2 AS id", Columns: []Column{{Name: "id", Type: Type{Kind: IntKind}}}}
	name := []string{"db", "v"}
	limited := NewIcebergCatalog(&viewOnlyCatalog{TableCatalog: views, ViewCatalog: views})
	if err := limited.ReplaceView(ctx, name, def); !IsCode(err, Unsupported) {
		t.Fatalf("read-only view catalog: %v", err)
	}
	if err := limited.AlterViewProperties(ctx, name, nil, nil, false); !IsCode(err, Unsupported) {
		t.Fatalf("read-only view properties: %v", err)
	}
	if err := c.AlterViewProperties(ctx, name, nil, []string{"missing"}, false); !IsCode(err, InvalidArgument) {
		t.Fatalf("missing property: %v", err)
	}
	invalid := ViewDefinition{SQL: "SELECT 1", Columns: []Column{{Name: "id", Type: Type{Kind: NullKind}}}}
	if err := c.CreateView(ctx, []string{"db", "invalid"}, invalid); !IsCode(err, Unsupported) {
		t.Fatalf("invalid view schema: %v", err)
	}
	for _, cause := range []error{icebergtable.ErrCommitFailed, errors.New("catalog unavailable")} {
		failed := NewIcebergCatalog(&failingViewUpdates{memoryViewCatalog: views, err: cause})
		for _, err := range []error{
			failed.ReplaceView(ctx, name, def),
			failed.AlterViewProperties(ctx, name, map[string]string{"owner": "other"}, nil, false),
		} {
			if !errors.Is(err, cause) || errors.Is(cause, icebergtable.ErrCommitFailed) && !IsCode(err, Conflict) {
				t.Errorf("view update with %v: %v", cause, err)
			}
		}
	}
}

func TestMetadataLookupPreservesParentErrors(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("parent catalog unavailable")
	s := NewSession()
	if err := s.AttachCatalog("local", parentLookupFailure{boom}, "db"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Query(ctx, "SELECT * FROM events.files"); !errors.Is(err, boom) {
		t.Fatalf("metadata parent failure: %v", err)
	}
	bad := &MemoryTable{columns: []Column{{Name: "", Type: Type{Kind: IntKind}}}}
	if err := s.Register("bad", bad); !IsCode(err, InvalidArgument) {
		t.Fatalf("invalid registered schema: %v", err)
	}
}
