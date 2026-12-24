package icebergsql

import (
	"context"
	"errors"
	"reflect"
	"testing"

	icebergtable "github.com/apache/iceberg-go/table"
)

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
