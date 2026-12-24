package icebergsql

import (
	"context"
	"maps"
	"reflect"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	icebergcatalog "github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/hadoop"
	icebergtable "github.com/apache/iceberg-go/table"
	icebergview "github.com/apache/iceberg-go/view"
)

type propertyCatalog struct {
	*memoryViewCatalog
	namespaceProperties map[string]iceberg.Properties
}

func (c *propertyCatalog) CreateNamespace(ctx context.Context, id icebergtable.Identifier, props iceberg.Properties) error {
	if err := c.Catalog.CreateNamespace(ctx, id, nil); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.namespaceProperties[strings.Join(id, ".")] = maps.Clone(props)
	return nil
}

func (c *propertyCatalog) UpdateNamespaceProperties(ctx context.Context, id icebergtable.Identifier, removals []string, updates iceberg.Properties) (icebergcatalog.PropertiesUpdateSummary, error) {
	if _, err := c.LoadNamespaceProperties(ctx, id); err != nil {
		return icebergcatalog.PropertiesUpdateSummary{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	key := strings.Join(id, ".")
	props := c.namespaceProperties[key]
	if props == nil {
		props = make(iceberg.Properties)
		c.namespaceProperties[key] = props
	}
	for _, k := range removals {
		delete(props, k)
	}
	maps.Copy(props, updates)
	return icebergcatalog.PropertiesUpdateSummary{}, nil
}

func TestCatalogPropertyChanges(t *testing.T) {
	ctx := context.Background()
	local, err := hadoop.NewCatalog(ctx, "local", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestResource(t, local)
	cat := &propertyCatalog{
		memoryViewCatalog:   &memoryViewCatalog{Catalog: local, views: make(map[string]*icebergview.View)},
		namespaceProperties: make(map[string]iceberg.Properties),
	}
	s := NewSession()
	if err := s.AttachCatalog("local", NewIcebergCatalog(cat), "db"); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"CREATE NAMESPACE db COMMENT 'sales' WITH PROPERTIES (owner = 'team')",
		"ALTER NAMESPACE db SET DBPROPERTIES ('region' = 'west', owner = 'data')",
		"ALTER SCHEMA db UNSET PROPERTIES ('comment', missing)",
		"CREATE TABLE sales (id INT) TBLPROPERTIES ('owner' = 'data', 'a.b' = 'value')",
		"ALTER TABLE sales UNSET TBLPROPERTIES ('owner', a.b, 'missing')",
		"ALTER TABLE sales SET TBLPROPERTIES ('owner' = 'new')",
		"CREATE VIEW v TBLPROPERTIES ('owner' = 'data', 'extra' = 'yes') AS SELECT id FROM sales",
		"ALTER VIEW v SET TBLPROPERTIES ('owner' = 'new')",
		"ALTER VIEW v UNSET TBLPROPERTIES IF EXISTS ('extra', 'missing')",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	if got := cat.namespaceProperties["db"]; !reflect.DeepEqual(got, iceberg.Properties{"owner": "data", "region": "west"}) {
		t.Fatalf("namespace properties: %#v", got)
	}
	for _, tc := range []struct {
		sql  string
		want []Row
	}{
		{"SHOW TBLPROPERTIES sales ('owner')", []Row{{"new"}}},
		{"SHOW TBLPROPERTIES sales ('a.b')", []Row{{nil}}},
		{"SHOW TBLPROPERTIES v", []Row{{"owner", "new"}}},
	} {
		r, err := s.Query(ctx, tc.sql)
		if err != nil || !reflect.DeepEqual(r.Rows, tc.want) {
			t.Fatalf("%s: %#v, %v", tc.sql, r, err)
		}
	}
	if _, err := s.Exec(ctx, "ALTER VIEW v UNSET TBLPROPERTIES ('missing')"); !IsCode(err, InvalidArgument) {
		t.Fatalf("missing view property: %v", err)
	}
}
