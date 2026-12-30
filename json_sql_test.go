package icebergsql

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog/hadoop"
	icebergio "github.com/apache/iceberg-go/io"
	icebergtable "github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/table/dv"
)

func TestJSONFunctions(t *testing.T) {
	s := NewSession()
	cases := []struct {
		sql  string
		args []any
		want Row
	}{
		{"SELECT variant_get(parse_json(?), '$.items[1].id', 'bigint'), variant_get(parse_json(?), '$.missing', 'int')", []any{"{\"items\":[{\"id\":1},{\"id\":9007199254740993}]}", "{}"}, Row{int64(9007199254740993), nil}},
		{"SELECT try_variant_get(parse_json(?), '$.x', 'int'), variant_get(parse_json(?), '$.x', 'string')", []any{"{\"x\":\"bad\"}", "{\"x\":\"hello\"}"}, Row{nil, "hello"}},
		{"SELECT get_json_object(?, '$.items[*].x'), get_json_object(?, '$[1]'), get_json_object(?, '$.missing')", []any{"{\"items\":[{\"x\":1},{\"x\":2}]}", "[1,\"hi\"]", "{}"}, Row{"[1,2]", "hi", nil}},
		{"SELECT to_json(from_json(?, 'id BIGINT, tags ARRAY<STRING>, detail STRUCT<x:INT>'))", []any{"{\"id\":9007199254740993,\"tags\":[\"a\",null],\"detail\":{\"x\":3}}"}, Row{"{\"id\":9007199254740993,\"tags\":[\"a\",null],\"detail\":{\"x\":3}}"}},
		{"SELECT to_json(from_json(?, 'MAP<STRING,INT>')), from_json(?, 'x INT')", []any{"{\"b\":2,\"a\":1}", "broken"}, Row{"{\"b\":2,\"a\":1}", nil}},
		{"SELECT to_json(named_struct('a', 1, 'b', NULL)), to_json(array(1, 2, 3))", nil, Row{"{\"a\":1}", "[1,2,3]"}},
		{"SELECT to_json(variant_get(parse_json(?), '$.a'))", []any{"{\"a\":{\"z\":1}}"}, Row{"{\"z\":1}"}},
	}
	for _, tc := range cases {
		t.Run(tc.sql, func(t *testing.T) {
			r, err := s.Query(context.Background(), tc.sql, tc.args...)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(r.Rows, []Row{tc.want}) {
				t.Fatalf("got %#v, want %#v", r.Rows, tc.want)
			}
		})
	}
	for _, sql := range []string{
		"SELECT parse_json('1 trailing')",
		"SELECT parse_json('{\"x\":1,\"x\":2}')",
		"SELECT variant_get(parse_json('\"bad\"'), '$', 'int')",
	} {
		if _, err := s.Query(context.Background(), sql); !IsCode(err, InvalidCast) {
			t.Errorf("%s: %v", sql, err)
		}
	}
	for _, sql := range []string{
		"SELECT variant_get(parse_json('{}'), '$', upper('int'))",
		"SELECT from_json('{}', upper('x INT'))",
	} {
		if _, err := s.Query(context.Background(), sql); !IsCode(err, InvalidArgument) {
			t.Errorf("%s: %v", sql, err)
		}
	}
}

func TestNestedVariantWithDeletionVector(t *testing.T) {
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
		"CREATE TABLE docs (id INT, payload ARRAY<VARIANT>) TBLPROPERTIES ('format-version'='3')",
		"INSERT INTO docs SELECT 1, array(parse_json('1')) UNION ALL SELECT 2, array(parse_json('2')) UNION ALL SELECT 3, array(parse_json('3'))",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	table, err := cat.LoadTable(ctx, []string{"db", "docs"})
	if err != nil {
		t.Fatal(err)
	}
	scan := table.Scan()
	tasks, err := scan.PlanFiles(ctx)
	closeTestResource(t, scan)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("plan: %d tasks, %v", len(tasks), err)
	}
	writer := dv.NewDVWriter(icebergio.LocalFS{}, func(id int32) *iceberg.PartitionSpec {
		return table.Metadata().PartitionSpecByID(int(id))
	})
	if err := writer.Add(tasks[0].File.FilePath(), []int64{1}, 0, nil); err != nil {
		t.Fatal(err)
	}
	files, err := writer.Flush(ctx, table.Metadata().Location()+"/data/variant-deletes.puffin")
	if err != nil {
		t.Fatal(err)
	}
	tx := table.NewTransaction()
	if err := tx.NewRowDelta(nil).AddDeletes(files...).Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	table, err = cat.LoadTable(ctx, []string{"db", "docs"})
	if err != nil {
		t.Fatal(err)
	}
	dvScan := table.Scan()
	dvTasks, err := dvScan.PlanFiles(ctx)
	if err != nil || len(dvTasks) != 1 {
		t.Fatalf("deletion vector plan: %d tasks, %v", len(dvTasks), err)
	}
	dvFS, err := table.FS(ctx)
	if err != nil {
		t.Fatal(err)
	}
	dvCols, err := icebergColumns(table.Schema())
	if err != nil {
		t.Fatal(err)
	}
	dvRows := &nestedVariantRows{ctx: ctx, scan: dvScan, table: table, fs: dvFS, tasks: dvTasks,
		schema: table.Schema(), columns: dvCols, indexes: []int{0, 1}}
	if err := dvRows.openNext(); err != nil {
		t.Fatal(err)
	}
	if dvRows.live != nil || dvRows.deleted == nil || !dvRows.deleted.Contains(1) {
		t.Fatal("expected direct deletion-vector filtering")
	}
	closeTestResource(t, dvRows)
	r, err := s.Query(ctx, "SELECT id, to_json(payload[0]) FROM docs ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(r.Rows, []Row{{int64(1), "1"}, {int64(3), "3"}}) {
		t.Fatalf("got %#v", r.Rows)
	}
	table, err = cat.LoadTable(ctx, []string{"db", "docs"})
	if err != nil {
		t.Fatal(err)
	}
	idField, ok := table.Schema().FindFieldByName("id")
	if !ok {
		t.Fatal("id field missing")
	}
	deleteSchema, err := icebergtable.SchemaToArrowSchema(iceberg.NewSchema(0, idField), nil, true, false)
	if err != nil {
		t.Fatal(err)
	}
	record, _, err := array.RecordFromJSON(memory.DefaultAllocator, deleteSchema, strings.NewReader(`[{"id":3}]`))
	if err != nil {
		t.Fatal(err)
	}
	defer record.Release()
	tx = table.NewTransaction()
	equalityFiles, err := tx.WriteEqualityDeletes(ctx, []int{idField.ID}, func(yield func(arrow.RecordBatch, error) bool) {
		yield(record, nil)
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.NewRowDelta(nil).AddDeletes(equalityFiles...).Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	r, err = s.Query(ctx, "SELECT id, to_json(payload[0]) FROM docs ORDER BY id")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{int64(1), "1"}}) {
		t.Fatalf("equality delete: %#v, %v", r, err)
	}
	table, err = cat.LoadTable(ctx, []string{"db", "docs"})
	if err != nil {
		t.Fatal(err)
	}
	fs, err := table.FS(ctx)
	if err != nil {
		t.Fatal(err)
	}
	filesByKind, err := expirationFiles(ctx, table, fs)
	if err != nil {
		t.Fatal(err)
	}
	kinds := make(map[expirationFileKind]int)
	for _, kind := range filesByKind {
		kinds[kind]++
	}
	if kinds[expiredPositionDelete] == 0 || kinds[expiredEqualityDelete] == 0 {
		t.Fatalf("missing delete files in expiration plan: %v", kinds)
	}
	if result, err := s.Exec(ctx, "UPDATE docs SET payload = array(parse_json('42')) WHERE id = 1"); err != nil || result.RowsAffected != 1 {
		t.Fatalf("update with deletes: %#v, %v", result, err)
	}
	r, err = s.Query(ctx, "SELECT id, to_json(payload[0]) FROM docs ORDER BY id")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{int64(1), "42"}}) {
		t.Fatalf("updated rows: %#v, %v", r, err)
	}
}

func TestIcebergVariantRoundTrip(t *testing.T) {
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
		"CREATE TABLE docs (id INT, payload VARIANT, nested ARRAY<VARIANT>) USING ICEBERG TBLPROPERTIES ('format-version'='3')",
		"INSERT INTO docs SELECT 1, parse_json('{\"x\":42,\"v\":[1,2]}'), array(parse_json('true'))",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	r, err := s.Query(ctx, "SELECT id, variant_get(payload, '$.x', 'int'), to_json(payload), to_json(nested[0]) FROM docs")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(r.Rows, []Row{{int64(1), int64(42), "{\"v\":[1,2],\"x\":42}", "true"}}) {
		t.Fatalf("got %#v", r.Rows)
	}
}

func TestNestedVariantSchemaEvolution(t *testing.T) {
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
		"CREATE TABLE docs (id INT, payload STRUCT<x:INT, items:ARRAY<VARIANT>>) TBLPROPERTIES ('format-version'='3')",
		"INSERT INTO docs SELECT 1, named_struct('x', 7, 'items', array(parse_json('{\"a\":1}')))",
		"ALTER TABLE docs RENAME COLUMN payload.x TO renamed",
		"ALTER TABLE docs ALTER COLUMN payload.renamed TYPE BIGINT",
		"ALTER TABLE docs ADD COLUMN payload.extra STRING DEFAULT 'old'",
		"ALTER TABLE docs ADD COLUMN label STRING DEFAULT 'default'",
		"ALTER TABLE docs ALTER COLUMN payload.extra SET DEFAULT 'new'",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	r, err := s.Query(ctx, "SELECT id, payload.renamed, payload.extra, to_json(payload.items[0]), label FROM docs")
	if err != nil {
		t.Fatal(err)
	}
	want := []Row{{int64(1), int64(7), "old", "{\"a\":1}", "default"}}
	if !reflect.DeepEqual(r.Rows, want) {
		t.Fatalf("got %#v, want %#v", r.Rows, want)
	}
	if _, err := s.Exec(ctx, "UPDATE docs SET payload.extra = DEFAULT WHERE id = 1"); err != nil {
		t.Fatal(err)
	}
	r, err = s.Query(ctx, "SELECT payload.extra FROM docs")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{"new"}}) {
		t.Fatalf("nested default: %#v, %v", r, err)
	}
}

func TestJSONPathEscapesAndLimits(t *testing.T) {
	for _, path := range []string{
		"", "a", "$.", "$.*", "$[", "$[x]", "$[999999999999999999999999]",
		"$['abc\\", "$['\\u1", "$['\\uZZZZ']", "$['unterminated", "$..a",
		"$" + strings.Repeat(".x", maxJSONDepth+1),
	} {
		if _, err := parseJSONPath(path, false); !IsCode(err, InvalidArgument) {
			t.Errorf("%q: %v", path, err)
		}
	}
	steps, err := parseJSONPath("$['\\b\\f\\n\\r\\t\\u0041\\\\']", false)
	if err != nil || len(steps) != 1 || steps[0].field != "\b\f\n\r\tA\\" {
		t.Fatalf("escaped field: %#v, %v", steps, err)
	}
	if _, err := parseJSONPath("$[*]", false); err == nil {
		t.Fatal("wildcard accepted")
	}
	if _, err := parseJSONPath("$[*]", true); err != nil {
		t.Fatal(err)
	}
	if got := documentJSON(true); got != "true" {
		t.Fatal(got)
	}
	if got := documentJSON(struct{}{}); got != "null" {
		t.Fatal(got)
	}
	if _, err := decodeJSON(strings.Repeat("[", maxJSONDepth+2) + strings.Repeat("]", maxJSONDepth+2)); err == nil {
		t.Fatal("accepted excessive nesting")
	}
	for _, input := range []string{"{", "[1", "{\"x\":", "null true", "]"} {
		if _, err := decodeJSON(input); err == nil {
			t.Errorf("accepted %q", input)
		}
	}
}

func TestJSONConversionEdges(t *testing.T) {
	for _, tc := range []struct {
		v   any
		typ Type
	}{
		{"wrong", Type{Kind: StructKind}},
		{"wrong", Type{Kind: ArrayKind}},
		{"wrong", Type{Kind: MapKind}},
		{"not base64!", Type{Kind: BinaryKind}},
		{json.Number("1e9999"), Type{Kind: DoubleKind}},
	} {
		if _, err := jsonToSQL(tc.v, tc.typ); err == nil {
			t.Errorf("accepted %#v as %s", tc.v, tc.typ)
		}
	}
	if _, err := jsonToSQL(jsonObject{{name: "a", value: json.Number("1")}}, Type{Kind: VariantKind}); err != nil {
		t.Fatal(err)
	}
	if _, err := jsonToSQL(json.Number("1e2"), Type{Kind: DoubleKind}); err != nil {
		t.Fatal(err)
	}
	if _, err := sqlJSON(TimestampNS(0), Type{Kind: TimestampNSKind}); err != nil {
		t.Fatal(err)
	}
}
