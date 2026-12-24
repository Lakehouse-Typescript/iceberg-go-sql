package icebergsql

import (
	"context"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/apache/iceberg-go"
	icebergcatalog "github.com/apache/iceberg-go/catalog"
	icebergtable "github.com/apache/iceberg-go/table"
)

type recordingTableCatalog struct {
	icebergcatalog.TableCatalog
	from, to     icebergtable.Identifier
	purged       bool
	createConfig *icebergcatalog.CreateTableCfg
}

func (c *recordingTableCatalog) CreateTable(_ context.Context, _ icebergtable.Identifier, _ *iceberg.Schema, opts ...icebergcatalog.CreateTableOpt) (*icebergtable.Table, error) {
	cfg := icebergcatalog.NewCreateTableCfg()
	for _, opt := range opts {
		opt(&cfg)
	}
	c.createConfig = &cfg
	return nil, icebergcatalog.ErrNoSuchNamespace
}

func (c *recordingTableCatalog) RenameTable(_ context.Context, from, to icebergtable.Identifier) (*icebergtable.Table, error) {
	c.from, c.to = from, to
	return nil, icebergcatalog.ErrNoSuchTable
}

func (c *recordingTableCatalog) PurgeTable(_ context.Context, id icebergtable.Identifier) error {
	c.from, c.purged = id, true
	return icebergcatalog.ErrNoSuchTable
}

func TestIcebergRenameAndPurgeErrors(t *testing.T) {
	ctx := context.Background()
	raw := &recordingTableCatalog{}
	c := NewIcebergCatalog(raw)
	from, to := []string{"db", "old"}, []string{"db", "new"}
	if err := c.RenameTable(ctx, from, to); !IsCode(err, NotFound) || !reflect.DeepEqual([]string(raw.from), from) || !reflect.DeepEqual([]string(raw.to), to) {
		t.Fatalf("rename: %v, %v, %v", err, raw.from, raw.to)
	}
	if err := c.DropTable(ctx, from, true); !IsCode(err, NotFound) || !raw.purged {
		t.Fatalf("purge: %v, %t", err, raw.purged)
	}
}

func TestIcebergPartitionLookupAndAlterValidation(t *testing.T) {
	c, _ := newLocalCatalogTable(t)
	ctx := context.Background()
	name := []string{"db", "events"}
	for _, change := range []Alteration{
		{Action: "add-partition", Partition: &PartitionField{Transform: "identity", Source: "id", Name: "id_part"}},
		{Action: "add-partition", Partition: &PartitionField{Transform: "bucket", Source: "id", Width: 4, Name: "shard"}},
	} {
		if err := c.AlterTable(ctx, name, []Alteration{change}, nil); err != nil {
			t.Fatalf("%s: %v", change.Action, err)
		}
	}
	table, err := c.catalog.LoadTable(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		field PartitionField
		want  string
	}{
		{PartitionField{Transform: "identity", Source: "id_part"}, "id_part"},
		{PartitionField{Transform: "identity", Source: "id"}, "id_part"},
		{PartitionField{Transform: "bucket", Source: "id", Width: 4}, "shard"},
	} {
		got, err := partitionFieldName(table, tc.field)
		if err != nil || got != tc.want {
			t.Errorf("%v: %q, %v", tc.field, got, err)
		}
	}
	for _, field := range []PartitionField{
		{Transform: "identity", Source: "missing"},
		{Transform: "unknown", Source: "id"},
		{Transform: "bucket", Source: "id", Width: 8},
	} {
		if _, err := partitionFieldName(table, field); err == nil {
			t.Errorf("accepted %v", field)
		}
	}
	for _, change := range []Alteration{
		{Action: "unknown"}, {Action: "add", Type: Type{Kind: NullKind}},
		{Action: "set-default", Path: []string{"missing"}, HasDefault: true, Default: int64(1)},
		{Action: "set-default", Path: []string{"id"}, HasDefault: true, Default: "bad"},
		{Action: "drop-identifiers", Names: []string{"missing"}},
		{Action: "add-partition"},
		{Action: "drop-partition", Partition: &PartitionField{Transform: "identity", Source: "missing"}},
		{Action: "add-partition", Partition: &PartitionField{Transform: "invalid", Source: "id"}},
		{Action: "write-order", Order: []SortFieldDefinition{{PartitionField: PartitionField{Transform: "invalid", Source: "id"}}}},
	} {
		if err := c.AlterTable(ctx, name, []Alteration{change}, map[string]string{"owner": "test"}); err == nil {
			t.Errorf("accepted %#v", change)
		}
	}
	for _, change := range []Alteration{
		{Action: "set-default", Path: []string{"missing"}, HasDefault: true, Default: int64(1)},
		{Action: "set-default", Path: []string{"id"}, HasDefault: true, Default: "bad"},
	} {
		if err := c.AlterTable(ctx, name, []Alteration{change}, nil); err == nil {
			t.Errorf("accepted %#v", change)
		}
	}
}

func TestIcebergCreateTableLocation(t *testing.T) {
	raw := &recordingTableCatalog{}
	c := NewIcebergCatalog(raw)
	location := filepath.Join(t.TempDir(), "custom")
	_, err := c.CreateTable(context.Background(), []string{"db", "custom"}, TableDefinition{
		Columns:  []Column{{Name: "id", Type: Type{Kind: IntKind}, Nullable: true}},
		Location: location, Properties: map[string]string{"owner": "test"},
		Partitions: []PartitionField{{Transform: "identity", Source: "id"}},
	})
	if !IsCode(err, NotFound) || raw.createConfig == nil || raw.createConfig.Location != location ||
		raw.createConfig.PartitionSpec == nil || raw.createConfig.Properties["owner"] != "test" {
		t.Fatalf("create: %v, %#v", err, raw.createConfig)
	}
}
