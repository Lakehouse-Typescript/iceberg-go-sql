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

type readOnlyViewCatalog struct {
	icebergcatalog.TableCatalog
	icebergcatalog.ViewCatalog
}

type failingViewCatalog struct {
	*memoryViewCatalog
	err error
}

func (c *failingViewCatalog) UpdateView(context.Context, icebergtable.Identifier, []icebergview.Requirement, []icebergview.Update) (*icebergview.View, error) {
	return nil, c.err
}

func TestIcebergViewUpdateFailures(t *testing.T) {
	ctx := context.Background()
	local, err := hadoop.NewCatalog(ctx, "local", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestResource(t, local)
	views := &memoryViewCatalog{Catalog: local, views: make(map[string]*icebergview.View)}
	c := NewIcebergCatalog(views)
	name := []string{"db", "v"}
	def := ViewDefinition{SQL: "SELECT 1", Columns: []Column{{Name: "x", Type: Type{Kind: IntKind}}}}
	if err := c.CreateView(ctx, name, def); err != nil {
		t.Fatal(err)
	}
	readonly := NewIcebergCatalog(&readOnlyViewCatalog{views, views})
	if err := readonly.ReplaceView(ctx, name, def); !IsCode(err, Unsupported) {
		t.Fatalf("read-only replace: %v", err)
	}
	if err := readonly.AlterViewProperties(ctx, name, nil, nil, false); !IsCode(err, Unsupported) {
		t.Fatalf("read-only properties: %v", err)
	}
	if err := c.AlterViewProperties(ctx, []string{"db", "missing"}, nil, nil, false); !IsCode(err, NotFound) {
		t.Fatalf("missing view: %v", err)
	}
	for _, cause := range []error{icebergtable.ErrCommitFailed, errors.New("catalog unavailable")} {
		failed := NewIcebergCatalog(&failingViewCatalog{views, cause})
		for _, err := range []error{
			failed.ReplaceView(ctx, name, def),
			failed.AlterViewProperties(ctx, name, map[string]string{"owner": "new"}, nil, false),
		} {
			if !errors.Is(err, cause) || errors.Is(cause, icebergtable.ErrCommitFailed) && !IsCode(err, Conflict) {
				t.Errorf("update with %v: %v", cause, err)
			}
		}
	}
}
