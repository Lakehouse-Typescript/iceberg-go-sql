package icebergsql

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

type namespaceOperationFailure struct {
	ddlTestCatalog
	createErr, dropErr error
}

func (c *namespaceOperationFailure) CreateNamespace(context.Context, []string, map[string]string) error {
	return c.createErr
}
func (c *namespaceOperationFailure) DropNamespace(context.Context, []string) error {
	return c.dropErr
}
func (c *namespaceOperationFailure) ListTables(context.Context, []string) ([][]string, error) {
	return [][]string{{"z", "second"}, {"a", "first"}}, nil
}

func TestStatementBoundaryFailures(t *testing.T) {
	ctx := context.Background()
	s := NewSession()
	for _, sql := range []string{"SHOW CATALOGS", "CALL system.anything()"} {
		//nolint:staticcheck // Exercise nil context validation.
		if _, err := s.Stream(nil, sql); !IsCode(err, InvalidArgument) {
			t.Errorf("%s with nil context: %v", sql, err)
		}
	}
	for _, sql := range []string{"CREATE VIEW v AS SELECT 1", "ALTER VIEW v SET TBLPROPERTIES ('owner'='me')"} {
		if _, err := s.Exec(ctx, sql); !IsCode(err, InvalidOperation) {
			t.Errorf("%s without catalog: %v", sql, err)
		}
	}
	boom := errors.New("source unavailable")
	catalog := &ddlTestCatalog{}
	if err := s.AttachCatalog("local", catalog, "db"); err != nil {
		t.Fatal(err)
	}
	for _, table := range []*failingTable{{openErr: boom}, {rows: []Row{{int64(1)}}, nextErr: boom}} {
		s.Unregister("broken")
		if err := s.Register("broken", table); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Exec(ctx, "CREATE TABLE dest AS SELECT x FROM broken"); !errors.Is(err, boom) {
			t.Errorf("create table from failed source: %v", err)
		}
	}
	for _, sql := range []string{
		"CREATE TABLE dest (x INT) AS SELECT 'bad'",
		"CREATE TABLE dest (x INT, x INT)",
		"SELECT * FROM missing LATERAL VIEW EXPLODE(array(1)) e AS x",
		"SHOW TBLPROPERTIES dest(1)",
		"SELECT INTERVAL TRUE",
		"SELECT (1",
	} {
		if _, err := s.Exec(ctx, sql); err == nil {
			t.Errorf("accepted %s", sql)
		}
	}
	readOnly := NewSession()
	if err := readOnly.AttachCatalog("local", parentLookupFailure{boom}, "db"); err != nil {
		t.Fatal(err)
	}
	if _, err := readOnly.Exec(ctx, "CREATE TABLE dest (x INT)"); !IsCode(err, Unsupported) {
		t.Fatalf("read-only catalog: %v", err)
	}
}

func TestNamespaceAndInspectionBoundaries(t *testing.T) {
	ctx := context.Background()
	c := &namespaceOperationFailure{
		createErr: failure(AlreadyExists, "exists"),
		dropErr:   failure(NotFound, "missing"),
	}
	s := NewSession()
	for _, name := range []string{"z", "a"} {
		if err := s.AttachCatalog(name, c, "db"); err != nil {
			t.Fatal(err)
		}
	}
	for _, sql := range []string{
		"CREATE NAMESPACE IF NOT EXISTS db WITH DBPROPERTIES ('owner'='me')",
		"DROP NAMESPACE IF EXISTS missing",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Errorf("%s: %v", sql, err)
		}
	}
	for _, sql := range []string{"CREATE NAMESPACE db", "DROP NAMESPACE missing"} {
		if _, err := s.Exec(ctx, sql); err == nil {
			t.Errorf("accepted %s", sql)
		}
	}
	table, err := NewMemoryTable([]Column{{Name: "x", Type: Type{Kind: IntKind}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Register("temp", table); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{"SHOW CATALOGS", "SHOW TABLES"} {
		r, err := s.Query(ctx, sql)
		if err != nil || len(r.Rows) == 0 {
			t.Errorf("%s: %#v, %v", sql, r, err)
		}
	}
	if _, err := s.Explain(ctx, "DROP TABLE t", false); !IsCode(err, InvalidOperation) {
		t.Fatalf("explain non-query: %v", err)
	}
}

func TestMergeAndMutationBoundaryContracts(t *testing.T) {
	ctx := context.Background()
	s := NewSession()
	table, err := NewMemoryTable([]Column{
		{Name: "id", Type: Type{Kind: IntKind}},
		{Name: "label", Type: Type{Kind: StringKind}, HasDefault: true, Default: "default"},
	}, []Row{{int64(1), "one"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Register("target", table); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"MERGE INTO target t USING (SELECT 2 AS id) s ON t.id=s.id WHEN NOT MATCHED AND FALSE THEN INSERT (id) VALUES (s.id)",
		"MERGE INTO target t USING (SELECT 2 AS id) s ON t.id=s.id WHEN NOT MATCHED THEN INSERT (id,label) VALUES (s.id,DEFAULT)",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	r, err := s.Query(ctx, "SELECT id,label FROM target ORDER BY id")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{int64(1), "one"}, {int64(2), "default"}}) {
		t.Fatalf("merged rows: %#v, %v", r, err)
	}
	for _, sql := range []string{
		"MERGE INTO target t USING (SELECT 3 AS id) s ON t.id=s.id WHEN MATCHED AND missing THEN DELETE",
		"UPDATE target SET label=missing",
	} {
		if _, err := s.Exec(ctx, sql); !IsCode(err, UnknownColumn) {
			t.Errorf("%s: %v", sql, err)
		}
	}
	p, e, err := s.newPlanner(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, _, _, err := p.mutationTarget(&relation{name: []string{"target"}, alias: "t", columns: []string{"a"}}, e); !IsCode(err, InvalidArgument) {
		t.Fatalf("invalid target alias width: %v", err)
	}
}

func TestRecursiveExecutionBoundaries(t *testing.T) {
	ctx := context.Background()
	outer := &recursiveSource{name: "outer"}
	inner := &recursiveSource{name: "inner"}
	e := &execution{ctx: ctx, recursive: map[*recursiveSource][]Row{outer: {{int64(7)}}}}
	step := &plan{open: func(e *execution) (RowIterator, error) {
		if !reflect.DeepEqual(e.recursive[outer], []Row{{int64(7)}}) || !reflect.DeepEqual(e.recursive[inner], []Row{{int64(1)}}) {
			t.Fatalf("recursive scope: %#v", e.recursive)
		}
		return &sliceRows{ctx: ctx}, nil
	}}
	r := &recursiveRows{env: e, source: inner, step: step, input: &failingRows{rows: []Row{{int64(1)}}},
		currentLease: e.lease(), seenLease: e.lease()}
	if _, err := r.Next(); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Next(); !isEOF(err) {
		t.Fatalf("recursive completion: %v", err)
	}
	e = &execution{ctx: ctx, budget: &queryBudget{limits: Limits{MaxWorkingMemoryBytes: 1}}}
	r = &recursiveRows{env: e, input: &failingRows{rows: []Row{{int64(1)}}}, currentLease: e.lease()}
	if _, err := r.Next(); !IsCode(err, LimitExceeded) {
		t.Fatalf("recursive memory limit: %v", err)
	}
}
