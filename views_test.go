package icebergsql

import (
	"context"
	"errors"
	"iter"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/apache/iceberg-go"
	icebergcatalog "github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/hadoop"
	icebergtable "github.com/apache/iceberg-go/table"
	icebergview "github.com/apache/iceberg-go/view"
)

func TestTemporaryViews(t *testing.T) {
	s, _ := testSession(t)
	ctx := context.Background()
	exec := func(sql string) {
		t.Helper()
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	query := func(sql string, want []Row) {
		t.Helper()
		r, err := s.Query(ctx, sql)
		if err != nil || !reflect.DeepEqual(r.Rows, want) {
			t.Fatalf("%s: %#v, %v", sql, r, err)
		}
	}
	exec("CREATE TEMPORARY VIEW session.v (key, value) AS SELECT id, amount FROM sales WHERE id < 3")
	exec("CREATE TEMP VIEW w AS SELECT key FROM system.session.v WHERE value > 10")
	query("SELECT * FROM w", []Row{{int64(2)}})
	query("SHOW VIEWS LIKE 'v|w'", []Row{{"", "v", true}, {"", "w", true}})
	exec("CREATE OR REPLACE TEMP VIEW v AS SELECT id AS key, amount AS value FROM sales WHERE id = 1")
	query("SELECT * FROM w", nil)
	exec("ALTER VIEW v AS SELECT id AS key, amount AS value FROM sales WHERE id = 2")
	query("SELECT * FROM w", []Row{{int64(2)}})
	for _, sql := range []string{
		"CREATE OR REPLACE TEMP VIEW v AS SELECT * FROM w",
		"CREATE TEMP VIEW bad AS SELECT ? AS n",
		"CREATE TEMP VIEW db.bad AS SELECT 1 AS n",
	} {
		if _, err := s.Exec(ctx, sql); err == nil {
			t.Errorf("expected error for %s", sql)
		}
	}
	other := NewSession()
	if _, err := other.Query(ctx, "SELECT * FROM v"); !IsCode(err, UnknownTable) {
		t.Fatalf("temporary view leaked to another session: %v", err)
	}
	exec("DROP VIEW session.v")
	exec("DROP VIEW system.session.w")
	exec("DROP VIEW IF EXISTS session.w")
}

func TestConcurrentViewQueries(t *testing.T) {
	s, _ := testSession(t)
	ctx := context.Background()
	if _, err := s.Exec(ctx, "CREATE TEMP VIEW totals AS SELECT dept, SUM(amount) AS total FROM sales GROUP BY dept"); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := s.Query(ctx, "SELECT * FROM totals ORDER BY dept")
			if err != nil || len(r.Rows) != 3 {
				t.Errorf("view query: %#v, %v", r, err)
			}
		}()
	}
	wg.Wait()
}

// memoryViewCatalog adds view support to a local table catalog for integration tests.
type memoryViewCatalog struct {
	icebergcatalog.Catalog
	mu    sync.Mutex
	views map[string]*icebergview.View
}

func (c *memoryViewCatalog) ListViews(_ context.Context, namespace icebergtable.Identifier) iter.Seq2[icebergtable.Identifier, error] {
	return func(yield func(icebergtable.Identifier, error) bool) {
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, v := range c.views {
			id := v.Identifier()
			if len(id) == len(namespace)+1 && strings.EqualFold(strings.Join(id[:len(id)-1], "."), strings.Join(namespace, ".")) {
				if !yield(id, nil) {
					return
				}
			}
		}
	}
}

func (c *memoryViewCatalog) LoadView(_ context.Context, id icebergtable.Identifier) (*icebergview.View, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	v, ok := c.views[strings.Join(id, ".")]
	if !ok {
		return nil, icebergcatalog.ErrNoSuchView
	}
	return v, nil
}

func (c *memoryViewCatalog) CheckViewExists(ctx context.Context, id icebergtable.Identifier) (bool, error) {
	_, err := c.LoadView(ctx, id)
	if errors.Is(err, icebergcatalog.ErrNoSuchView) {
		return false, nil
	}
	return err == nil, err
}

func (c *memoryViewCatalog) CreateView(_ context.Context, id icebergtable.Identifier, version *icebergview.Version, schema *iceberg.Schema, opts ...icebergcatalog.CreateViewOpt) (*icebergview.View, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	key := strings.Join(id, ".")
	if _, ok := c.views[key]; ok {
		return nil, icebergcatalog.ErrViewAlreadyExists
	}
	cfg := icebergcatalog.NewCreateViewCfg()
	for _, opt := range opts {
		opt(&cfg)
	}
	meta, err := icebergview.NewMetadata(version, schema, "memory://warehouse/"+key, cfg.Properties)
	if err != nil {
		return nil, err
	}
	v := icebergview.New(id, meta, "memory://warehouse/"+key)
	c.views[key] = v
	return v, nil
}

func (c *memoryViewCatalog) DropView(_ context.Context, id icebergtable.Identifier) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	key := strings.Join(id, ".")
	if _, ok := c.views[key]; !ok {
		return icebergcatalog.ErrNoSuchView
	}
	delete(c.views, key)
	return nil
}

func (c *memoryViewCatalog) UpdateView(_ context.Context, id icebergtable.Identifier, requirements []icebergview.Requirement, updates []icebergview.Update) (*icebergview.View, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	key := strings.Join(id, ".")
	current, ok := c.views[key]
	if !ok {
		return nil, icebergcatalog.ErrNoSuchView
	}
	for _, requirement := range requirements {
		if err := requirement.Validate(current.Metadata()); err != nil {
			return nil, err
		}
	}
	builder, err := icebergview.MetadataBuilderFromBase(current.Metadata())
	if err != nil {
		return nil, err
	}
	for _, update := range updates {
		if err := update.Apply(builder); err != nil {
			return nil, err
		}
	}
	built, err := builder.Build()
	if err != nil {
		return nil, err
	}
	v := icebergview.New(id, built.Metadata, current.MetadataLocation())
	c.views[key] = v
	return v, nil
}

func TestIcebergViews(t *testing.T) {
	ctx := context.Background()
	local, err := hadoop.NewCatalog(ctx, "local", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestResource(t, local)
	cat := &memoryViewCatalog{Catalog: local, views: make(map[string]*icebergview.View)}
	s := NewSession()
	if err := s.AttachCatalog("prod", NewIcebergCatalog(cat), "db"); err != nil {
		t.Fatal(err)
	}
	exec := func(sql string) {
		t.Helper()
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	for _, sql := range []string{
		"CREATE NAMESPACE db", "CREATE NAMESPACE other",
		"CREATE TABLE db.sales (id INT, amount INT)",
		"CREATE TABLE other.sales (id INT, amount INT)",
		"INSERT INTO db.sales VALUES (1, 10), (2, 20)",
		"INSERT INTO other.sales VALUES (3, 30)",
		"CREATE VIEW v (key, value) COMMENT 'sales' AS SELECT id, amount FROM sales",
		"CREATE VIEW db.w AS SELECT key FROM v WHERE value > 10",
	} {
		exec(sql)
	}
	second := NewSession()
	if err := second.AttachCatalog("prod", NewIcebergCatalog(cat), "other"); err != nil {
		t.Fatal(err)
	}
	r, err := second.Query(ctx, "SELECT * FROM prod.db.w")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{int64(2)}}) {
		t.Fatalf("view namespace: %#v, %v", r, err)
	}
	stored, err := cat.LoadView(ctx, []string{"db", "v"})
	if err != nil || stored.Properties()["comment"] != "sales" || stored.CurrentVersion().DefaultCatalog != "prod" {
		t.Fatalf("view metadata: %#v, %v", stored, err)
	}
	r, err = s.Query(ctx, "SHOW VIEWS IN db")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{"db", "v", false}, {"db", "w", false}}) {
		t.Fatalf("view listing: %#v, %v", r, err)
	}
	r, err = s.Query(ctx, "SHOW TABLES IN db")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{"db", "sales", false}, {"db", "v", false}, {"db", "w", false}}) {
		t.Fatalf("table listing: %#v, %v", r, err)
	}
	exec("CREATE VIEW IF NOT EXISTS v AS SELECT id FROM sales")
	exec("CREATE OR REPLACE VIEW v (key, value) AS SELECT id, amount FROM sales WHERE id = 1")
	r, err = second.Query(ctx, "SELECT * FROM prod.db.w")
	if err != nil || len(r.Rows) != 0 {
		t.Fatalf("replaced dependency: %#v, %v", r, err)
	}
	exec("ALTER VIEW v AS SELECT id AS key, amount AS value FROM sales WHERE id = 2")
	r, err = second.Query(ctx, "SELECT * FROM prod.db.w")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{int64(2)}}) {
		t.Fatalf("altered dependency: %#v, %v", r, err)
	}
	exec("CREATE TEMP VIEW temp_sales AS SELECT id FROM sales")
	for _, sql := range []string{
		"CREATE VIEW invalid AS SELECT * FROM temp_sales",
		"CREATE OR REPLACE VIEW v AS SELECT * FROM w",
	} {
		if _, err := s.Exec(ctx, sql); err == nil {
			t.Errorf("expected error for %s", sql)
		}
	}
	exec("DROP VIEW db.w")
	exec("DROP VIEW v")
	exec("DROP VIEW IF EXISTS v")
	if _, err := s.Query(ctx, "SELECT * FROM v"); !IsCode(err, UnknownTable) {
		t.Fatalf("dropped view: %v", err)
	}
}

func TestTemporaryViewDDLFailures(t *testing.T) {
	ctx := context.Background()
	s, _ := testSession(t)
	if _, err := s.Exec(ctx, "CREATE TEMP VIEW v AS SELECT 1 AS x"); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		sql  string
		code ErrorCode
	}{
		{"CREATE TEMP VIEW sales AS SELECT 1 AS x", AlreadyExists},
		{"CREATE TEMP VIEW v AS SELECT 1 AS x", AlreadyExists},
		{"CREATE TEMP VIEW wrong (x, y) AS SELECT 1", InvalidArgument},
		{"CREATE TEMP VIEW duplicate AS SELECT 1 AS x, 2 AS x", InvalidArgument},
		{"DROP VIEW session.missing", NotFound},
		{"ALTER VIEW v SET TBLPROPERTIES ('owner' = 'me')", Unsupported},
	} {
		if _, err := s.Exec(ctx, tc.sql); !IsCode(err, tc.code) {
			t.Errorf("%s: %v, want %s", tc.sql, err, tc.code)
		}
	}
	if _, err := s.Exec(ctx, "DROP VIEW IF EXISTS session.missing"); err != nil {
		t.Fatal(err)
	}
	v, err := NewView(ViewDefinition{SQL: "SELECT 'bad'", Columns: []Column{{Name: "x", Type: Type{Kind: IntKind}}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Register("typed", v); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Query(ctx, "SELECT x FROM typed"); !IsCode(err, InvalidCast) {
		t.Fatalf("view cast: %v", err)
	}
}

func TestViewRelationResolution(t *testing.T) {
	c, _ := newLocalCatalogTable(t)
	s := NewSession()
	if err := s.AttachCatalog("local", c, "db"); err != nil {
		t.Fatal(err)
	}
	p := &planner{names: s, viewCatalog: "local", viewNamespace: []string{"db"}}
	for _, tc := range []struct {
		name []string
		want int
	}{
		{[]string{"events"}, 3},
		{[]string{"db", "events"}, 3},
		{[]string{"local", "db", "events"}, 3},
	} {
		got, err := p.viewRelationName(tc.name)
		if err != nil || len(got) != tc.want {
			t.Errorf("%v: %v, %v", tc.name, got, err)
		}
	}
	p.viewCatalog = "missing"
	if _, err := p.viewRelationName([]string{"events"}); !IsCode(err, InvalidOperation) {
		t.Fatalf("missing catalog: %v", err)
	}
}
