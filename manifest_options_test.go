package icebergsql

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/apache/iceberg-go/catalog/hadoop"
	icebergtable "github.com/apache/iceberg-go/table"
)

func TestRewriteManifestsByPartitionField(t *testing.T) {
	ctx := context.Background()
	cat, err := hadoop.NewCatalog(ctx, "local", t.TempDir(), nil)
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
		"CREATE TABLE events (id BIGINT, category STRING) USING ICEBERG PARTITIONED BY (category)",
		"ALTER TABLE events SET TBLPROPERTIES ('commit.manifest-merge.enabled' = 'false')",
		"INSERT INTO events VALUES (1, 'a'), (2, 'b')",
		"INSERT INTO events VALUES (3, 'a'), (4, 'b')",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	for _, sort := range []string{"'category'", "array('missing')", "array('category', 'CATEGORY')", "array(1)"} {
		if _, err := s.Query(ctx, "CALL system.rewrite_manifests(table => 'events', sort_by => "+sort+")"); !IsCode(err, InvalidArgument) {
			t.Errorf("sort_by %s: %v", sort, err)
		}
	}
	if _, err := s.Query(ctx, "CALL system.rewrite_manifests(table => 'events', spec_id => 999, sort_by => array('category'))"); !IsCode(err, InvalidArgument) {
		t.Fatalf("unknown spec: %v", err)
	}
	if _, err := s.Query(ctx, "CALL system.rewrite_manifests(table => 'events', sort_by => array('category'))"); err != nil {
		t.Fatal(err)
	}
	table, err := cat.LoadTable(ctx, []string{"db", "events"})
	if err != nil {
		t.Fatal(err)
	}
	fs, err := table.FS(ctx)
	if err != nil {
		t.Fatal(err)
	}
	spec := table.Spec()
	fieldID := spec.Field(0).FieldID
	manifests, err := table.CurrentSnapshot().Manifests(ctx, fs)
	if err != nil {
		t.Fatal(err)
	}
	groups := make(map[any]bool)
	for _, manifest := range manifests {
		var category any
		for entry, err := range manifest.Entries(ctx, fs, true) {
			if err != nil {
				t.Fatal(err)
			}
			value := entry.DataFile().Partition()[fieldID]
			if category != nil && category != value {
				t.Fatalf("manifest contains multiple categories: %v and %v", category, value)
			}
			category = value
			groups[value] = true
		}
	}
	if !reflect.DeepEqual(groups, map[any]bool{"a": true, "b": true}) {
		t.Fatalf("partition groups: %#v", groups)
	}
	if _, err := s.Query(ctx, "CALL system.rewrite_manifests(table => 'events', sort_by => array())"); err != nil {
		t.Fatalf("default partition fields: %v", err)
	}
}

func TestRewriteManifestsDefaultsToCurrentSpec(t *testing.T) {
	ctx := context.Background()
	cat, err := hadoop.NewCatalog(ctx, "local", t.TempDir(), nil)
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
		"CREATE TABLE events (id BIGINT) USING ICEBERG",
		"ALTER TABLE events SET TBLPROPERTIES ('commit.manifest-merge.enabled' = 'false')",
		"INSERT INTO events VALUES (1)",
		"INSERT INTO events VALUES (2)",
		"ALTER TABLE events ADD PARTITION FIELD bucket(4, id) AS shard",
		"INSERT INTO events VALUES (3)",
		"INSERT INTO events VALUES (4)",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	manifests := func() map[int32]map[string]bool {
		t.Helper()
		table, err := cat.LoadTable(ctx, []string{"db", "events"})
		if err != nil {
			t.Fatal(err)
		}
		fs, err := table.FS(ctx)
		if err != nil {
			t.Fatal(err)
		}
		files, err := table.CurrentSnapshot().Manifests(ctx, fs)
		if err != nil {
			t.Fatal(err)
		}
		result := make(map[int32]map[string]bool)
		for _, file := range files {
			id := file.PartitionSpecID()
			if result[id] == nil {
				result[id] = make(map[string]bool)
			}
			result[id][file.FilePath()] = true
		}
		return result
	}
	before := manifests()
	if len(before[0]) != 2 || len(before[1]) != 2 {
		t.Fatalf("initial manifests: %#v", before)
	}
	if _, err := s.Query(ctx, "CALL system.rewrite_manifests('events')"); err != nil {
		t.Fatal(err)
	}
	after := manifests()
	if !reflect.DeepEqual(before[0], after[0]) || len(after[1]) != 1 {
		t.Fatalf("current spec rewrite: before %#v, after %#v", before, after)
	}
	if _, err := s.Query(ctx, "CALL system.rewrite_manifests(table => 'events', spec_id => 0)"); err != nil {
		t.Fatal(err)
	}
	if after := manifests(); len(after[0]) != 1 {
		t.Fatalf("explicit spec rewrite: %#v", after)
	}
}

func TestManifestRewriteCommitAndErrors(t *testing.T) {
	ctx := context.Background()
	c, _ := newLocalCatalogTable(t)
	s := NewSession()
	if err := s.AttachCatalog("local", c, "db"); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"ALTER TABLE events SET TBLPROPERTIES ('commit.retry.num-retries' = '0', 'commit.manifest-merge.enabled' = 'false')",
		"INSERT INTO events VALUES (1, 'one')",
		"INSERT INTO events VALUES (2, 'two')",
		"INSERT INTO events VALUES (3, 'three')",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	call := ProcedureCall{Name: "rewrite_manifests", DefaultNamespace: []string{"db"}, Arguments: []ProcedureArgument{
		{Value: "events"}, {Name: "spec_id", Value: int64(0)},
	}}
	for _, cause := range []error{icebergtable.ErrCommitFailed, icebergtable.ErrCommitRejected} {
		failed := NewIcebergCatalog(&failingCommitCatalog{TableCatalog: c.catalog, cause: cause})
		if _, err := failed.CallProcedure(ctx, call); !errors.Is(err, cause) || errors.Is(cause, icebergtable.ErrCommitFailed) && !IsCode(err, Conflict) {
			t.Fatalf("rewrite with %v: %v", cause, err)
		}
	}
	result, err := c.CallProcedure(ctx, call)
	if err != nil || !reflect.DeepEqual(result.Rows, []Row{{int64(3), int64(1)}}) {
		t.Fatalf("manifest rewrite: %#v, %v", result, err)
	}
	result, err = c.CallProcedure(ctx, call)
	if err != nil || !reflect.DeepEqual(result.Rows, []Row{{int64(0), int64(0)}}) {
		t.Fatalf("repeat rewrite: %#v, %v", result, err)
	}
	call.Arguments[1].Value = int64(999)
	if _, err := c.CallProcedure(ctx, call); err == nil {
		t.Fatal("unknown partition spec accepted")
	}
	if _, err := s.Exec(ctx, "CALL local.system.ancestors_of('events')"); err != nil {
		t.Fatalf("procedure execution: %v", err)
	}
}
