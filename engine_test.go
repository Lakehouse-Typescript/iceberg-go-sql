package icebergsql

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
)

func testSession(t *testing.T) (*Session, *MemoryTable) {
	t.Helper()
	cols := []Column{
		{Name: "id", Type: Type{Kind: IntKind}},
		{Name: "dept", Type: Type{Kind: StringKind}},
		{Name: "amount", Type: Type{Kind: IntKind}, Nullable: true},
	}
	sales, err := NewMemoryTable(cols, []Row{
		{int64(1), "A", int64(10)}, {int64(2), "B", int64(20)},
		{int64(3), "A", int64(5)}, {int64(4), "B", nil}, {int64(5), "C", int64(7)},
	})
	if err != nil {
		t.Fatal(err)
	}
	depts, err := NewMemoryTable([]Column{{Name: "dept", Type: Type{Kind: StringKind}}, {Name: "label", Type: Type{Kind: StringKind}}},
		[]Row{{"A", "Alpha"}, {"B", "Beta"}, {"D", "Delta"}})
	if err != nil {
		t.Fatal(err)
	}
	s := NewSession()
	if err := s.Register("sales", sales); err != nil {
		t.Fatal(err)
	}
	if err := s.Register("departments", depts); err != nil {
		t.Fatal(err)
	}
	return s, sales
}

func TestQueries(t *testing.T) {
	s, _ := testSession(t)
	cases := []struct {
		name, sql string
		args      []any
		want      []Row
	}{
		{"filter", "SELECT id, amount * 2 AS doubled FROM sales WHERE amount >= ? ORDER BY doubled DESC, id", []any{int64(8)}, []Row{{int64(2), int64(40)}, {int64(1), int64(20)}}},
		{"nulls", "SELECT NULL = NULL, NULL <=> NULL, TRUE AND NULL, FALSE AND NULL, TRUE OR NULL, 1 NOT IN (2, NULL)", nil, []Row{{nil, true, nil, false, true, nil}}},
		{"case", "SELECT CASE WHEN 3 BETWEEN 1 AND 4 THEN upper('ice') ELSE 'no' END, 'iceberg' LIKE 'ice%'", nil, []Row{{"ICE", true}}},
		{"casts", "SELECT CAST('12.345' AS DECIMAL(5,2)), TRY_CAST('bad' AS INT), 1 / 2", nil, []Row{{mustDecimal(t, "12.35"), nil, float64(0.5)}}},
		{"parameters", "SELECT $2 + $1, $1", []any{3, 4}, []Row{{int64(7), int64(3)}}},
		{"aggregate", "SELECT dept, COUNT(*) AS n, SUM(amount) AS total FROM sales GROUP BY dept HAVING SUM(amount) > 10 ORDER BY dept", nil, []Row{{"A", int64(2), int64(15)}, {"B", int64(2), int64(20)}}},
		{"empty aggregate", "SELECT COUNT(*), SUM(amount), AVG(amount) FROM sales WHERE id > 99", nil, []Row{{int64(0), nil, nil}}},
		{"distinct", "SELECT COUNT(DISTINCT dept), COUNT(amount) FILTER (WHERE amount > 7) FROM sales", nil, []Row{{int64(3), int64(2)}}},
		{"join", "SELECT s.id, d.label FROM sales s LEFT JOIN departments d ON s.dept = d.dept ORDER BY s.id", nil, []Row{{int64(1), "Alpha"}, {int64(2), "Beta"}, {int64(3), "Alpha"}, {int64(4), "Beta"}, {int64(5), nil}}},
		{"using", "SELECT dept, COUNT(*) FROM sales JOIN departments USING (dept) GROUP BY dept ORDER BY dept", nil, []Row{{"A", int64(2)}, {"B", int64(2)}}},
		{"full join", "SELECT s.id, d.label FROM sales s FULL JOIN departments d ON s.dept = d.dept ORDER BY s.id NULLS LAST", nil, []Row{{int64(1), "Alpha"}, {int64(2), "Beta"}, {int64(3), "Alpha"}, {int64(4), "Beta"}, {int64(5), nil}, {nil, "Delta"}}},
		{"cte", "WITH a AS (SELECT dept, SUM(amount) AS total FROM sales GROUP BY dept), b AS (SELECT dept FROM a WHERE total > 10) SELECT dept FROM b ORDER BY dept", nil, []Row{{"A"}, {"B"}}},
		{"set", "SELECT dept FROM sales INTERSECT SELECT dept FROM departments ORDER BY 1", nil, []Row{{"A"}, {"B"}}},
		{"union all", "SELECT 1 AS n UNION ALL SELECT 1 UNION ALL SELECT 2 ORDER BY n", nil, []Row{{int64(1)}, {int64(1)}, {int64(2)}}},
		{"correlated", "SELECT s.id FROM sales s WHERE EXISTS (SELECT 1 FROM departments d WHERE d.dept = s.dept AND d.dept = 'A') ORDER BY s.id", nil, []Row{{int64(1)}, {int64(3)}}},
		{"scalar subquery", "SELECT s.id, (SELECT MAX(d.label) FROM departments d WHERE d.dept = s.dept) FROM sales s ORDER BY s.id", nil, []Row{{int64(1), "Alpha"}, {int64(2), "Beta"}, {int64(3), "Alpha"}, {int64(4), "Beta"}, {int64(5), nil}}},
		{"window", "SELECT id, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY id), SUM(amount) OVER (PARTITION BY dept ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM sales ORDER BY id", nil, []Row{{int64(1), int64(1), int64(10)}, {int64(2), int64(1), int64(20)}, {int64(3), int64(2), int64(15)}, {int64(4), int64(2), int64(20)}, {int64(5), int64(1), int64(7)}}},
		{"lag", "SELECT id, LAG(amount, 1, 0) OVER (ORDER BY id) FROM sales ORDER BY id", nil, []Row{{int64(1), int64(0)}, {int64(2), int64(10)}, {int64(3), int64(20)}, {int64(4), int64(5)}, {int64(5), nil}}},
		{"offset", "SELECT id FROM sales ORDER BY id DESC LIMIT 2 OFFSET 1", nil, []Row{{int64(4)}, {int64(3)}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r, err := s.Query(context.Background(), tc.sql, tc.args...)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(r.Rows, tc.want) {
				t.Fatalf("got %#v, want %#v", r.Rows, tc.want)
			}
		})
	}
}

func TestExplainAndNumericLiterals(t *testing.T) {
	s, _ := testSession(t)
	ctx := context.Background()
	plan, err := s.Explain(ctx, "SELECT id FROM sales WHERE id > 2 ORDER BY id", false)
	if err != nil || !strings.Contains(plan, "Scan") || !strings.Contains(plan, "Sort") || strings.Contains(plan, "ScannedRows=") {
		t.Fatalf("plan: %q, %v", plan, err)
	}
	plan, err = s.Explain(ctx, "SELECT id FROM sales WHERE id > 2 ORDER BY id", true)
	if err != nil || !strings.Contains(plan, "ScannedRows=") || !strings.Contains(plan, "rows=") {
		t.Fatalf("analyzed plan: %q, %v", plan, err)
	}
	r, err := s.Query(ctx, "SELECT 1L, 1.5F, 2D, 1.25e1BD, 1e-2BD, 2147483648")
	if err != nil {
		t.Fatal(err)
	}
	want := []Row{{int64(1), float64(1.5), float64(2), mustDecimal(t, "12.5"), mustDecimal(t, "0.01"), int64(2147483648)}}
	if !reflect.DeepEqual(r.Rows, want) {
		t.Fatalf("numeric literals: got %#v, want %#v", r.Rows, want)
	}
	if r.Columns[0].Type.Kind != LongKind || r.Columns[1].Type.Kind != FloatKind || r.Columns[2].Type.Kind != DoubleKind {
		t.Fatalf("numeric types: %#v", r.Columns)
	}
}

func mustDecimal(t *testing.T, s string) Decimal {
	t.Helper()
	d, err := ParseDecimal(s)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestErrorsAndCancellation(t *testing.T) {
	s, _ := testSession(t)
	for _, tc := range []struct {
		sql  string
		code ErrorCode
	}{
		{"SELECT id FROM missing", UnknownTable},
		{"SELECT absent FROM sales", UnknownColumn},
		{"SELECT id FROM sales s JOIN sales t ON s.id = t.id", AmbiguousColumn},
		{"SELECT CAST('no' AS INT)", InvalidCast},
		{"SELECT 1 / 0", DivisionByZero},
		{"SELECT $2", MissingParameter},
		{"SELECT CAST(2147483648 AS INT)", Overflow},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			_, err := s.Query(context.Background(), tc.sql)
			if !IsCode(err, tc.code) {
				t.Fatalf("got %v, want %s", err, tc.code)
			}
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.Query(ctx, "SELECT * FROM sales"); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	c, err := s.Stream(context.Background(), "SELECT id FROM sales")
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Next(); !isEOF(err) {
		t.Fatalf("got %v", err)
	}
}

func TestWrites(t *testing.T) {
	s, _ := testSession(t)
	for _, tc := range []struct {
		sql      string
		affected int64
	}{
		{"INSERT INTO sales (id, dept, amount) VALUES (6, 'A', 3), (7, 'D', 9)", 2},
		{"UPDATE sales SET amount = amount + 1 WHERE dept = 'A'", 3},
		{"DELETE FROM sales WHERE amount IS NULL", 1},
	} {
		r, err := s.Exec(context.Background(), tc.sql)
		if err != nil {
			t.Fatalf("%s: %v", tc.sql, err)
		}
		if r.RowsAffected != tc.affected {
			t.Fatalf("%s: affected %d", tc.sql, r.RowsAffected)
		}
	}
	r, err := s.Query(context.Background(), "SELECT id, amount FROM sales ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	want := []Row{{int64(1), int64(11)}, {int64(2), int64(20)}, {int64(3), int64(6)}, {int64(5), int64(7)}, {int64(6), int64(4)}, {int64(7), int64(9)}}
	if !reflect.DeepEqual(r.Rows, want) {
		t.Fatalf("got %#v, want %#v", r.Rows, want)
	}
	before := copyRows(r.Rows)
	if _, err := s.Exec(context.Background(), "UPDATE sales SET amount = 1 / (id - 3)"); !IsCode(err, DivisionByZero) {
		t.Fatalf("got %v", err)
	}
	r, err = s.Query(context.Background(), "SELECT id, amount FROM sales ORDER BY id")
	if err != nil || !reflect.DeepEqual(r.Rows, before) {
		t.Fatalf("failed write changed table: %#v, %v", r, err)
	}
}

func TestMerge(t *testing.T) {
	s, _ := testSession(t)
	incoming, err := NewMemoryTable([]Column{{Name: "id", Type: Type{Kind: IntKind}}, {Name: "dept", Type: Type{Kind: StringKind}}, {Name: "amount", Type: Type{Kind: IntKind}, Nullable: true}},
		[]Row{{int64(1), "A", int64(30)}, {int64(2), "B", int64(-1)}, {int64(8), "D", int64(8)}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Register("incoming", incoming); err != nil {
		t.Fatal(err)
	}
	r, err := s.Exec(context.Background(), "MERGE INTO sales t USING incoming s ON t.id = s.id WHEN MATCHED AND s.amount < 0 THEN DELETE WHEN MATCHED THEN UPDATE SET amount = s.amount WHEN NOT MATCHED THEN INSERT (id, dept, amount) VALUES (s.id, s.dept, s.amount)")
	if err != nil {
		t.Fatal(err)
	}
	if r.RowsAffected != 3 {
		t.Fatalf("affected %d", r.RowsAffected)
	}
	got, err := s.Query(context.Background(), "SELECT id, amount FROM sales ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	want := []Row{{int64(1), int64(30)}, {int64(3), int64(5)}, {int64(4), nil}, {int64(5), int64(7)}, {int64(8), int64(8)}}
	if !reflect.DeepEqual(got.Rows, want) {
		t.Fatalf("got %#v, want %#v", got.Rows, want)
	}
}

func TestSnapshotConflict(t *testing.T) {
	_, tbl := testSession(t)
	ctx := context.Background()
	snap, err := tbl.Snapshot(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	change := TableChange{Mode: AppendRows, Rows: []Row{{int64(6), "D", int64(1)}}}
	if err := tbl.Apply(ctx, snap, change); err != nil {
		t.Fatal(err)
	}
	if err := tbl.Apply(ctx, snap, change); !IsCode(err, Conflict) {
		t.Fatalf("got %v", err)
	}
	it, err := snap.Scan(ctx, ScanRequest{})
	if err != nil {
		t.Fatal(err)
	}
	rows, err := collectRows(it)
	if err != nil || len(rows) != 5 {
		t.Fatalf("snapshot changed: %d, %v", len(rows), err)
	}
}

func FuzzParse(f *testing.F) {
	for _, s := range []string{
		"SELECT 1", "SELECT a FROM t WHERE a > 3", "WITH a AS (SELECT 1) SELECT * FROM a",
		"MERGE INTO t USING s ON t.id=s.id WHEN MATCHED THEN DELETE", "SELECT ((((",
		"SELECT INTERVAL '1 02:03:04.5' DAY TO SECOND",
		"SELECT INTERVAL 1 DAY 2 HOURS",
		"WITH RECURSIVE t(n) MAX RECURSION LEVEL 3 AS (SELECT 1 UNION ALL SELECT n+1 FROM t WHERE n<3) SELECT * FROM t",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, sql string) {
		_, _ = parse(sql)
	})
}

func TestArrayLength(t *testing.T) {
	s := NewSession()
	r, err := s.Query(context.Background(), "SELECT array_length(array(1, NULL, 3), 1), array_length(array(1), 2), array_length(array(), 1), cardinality(array())")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{int64(3), nil, nil, int64(0)}}) {
		t.Fatalf("array lengths: %#v, %v", r, err)
	}
	for _, sql := range []string{"SELECT array_length(map('a', 1), 1)", "SELECT array_length(array(1), 1.5)"} {
		if _, err := s.Query(context.Background(), sql); !IsCode(err, InvalidArgument) {
			t.Errorf("%s: expected invalid argument, got %v", sql, err)
		}
	}
}

func TestRelations(t *testing.T) {
	s, _ := testSession(t)
	for _, tc := range []struct {
		sql  string
		want []Row
	}{
		{"SELECT * FROM VALUES (1, 'x'), (2, 'y') AS t(id, label) ORDER BY id", []Row{{int64(1), "x"}, {int64(2), "y"}}},
		{"SELECT dept, s.dept, d.dept FROM sales s FULL JOIN departments d USING (dept) ORDER BY dept, s.id", []Row{{"A", "A", "A"}, {"A", "A", "A"}, {"B", "B", "B"}, {"B", "B", "B"}, {"C", "C", nil}, {"D", nil, "D"}}},
		{"SELECT s.* FROM sales s NATURAL JOIN departments ORDER BY s.id", []Row{{int64(1), "A", int64(10)}, {int64(2), "B", int64(20)}, {int64(3), "A", int64(5)}, {int64(4), "B", nil}}},
		{"SELECT element, ordinality FROM UNNEST(array('a', 'b')) WITH ORDINALITY ORDER BY ordinality", []Row{{"a", int64(1)}, {"b", int64(2)}}},
		{"SELECT t.id, x FROM VALUES (1, array(2,3)), (2, array(4)) AS t(id, a) LATERAL VIEW EXPLODE(t.a) e AS x ORDER BY t.id, x", []Row{{int64(1), int64(2)}, {int64(1), int64(3)}, {int64(2), int64(4)}}},
		{"SELECT t.id, e.x FROM VALUES (1, array(2,3)), (2, array()) AS t(id, a) LEFT JOIN LATERAL UNNEST(t.a) AS e(x) ON e.x > 2 ORDER BY t.id", []Row{{int64(1), int64(3)}, {int64(2), nil}}},
		{"SELECT k, v FROM UNNEST(map('a', 1, 'b', 2)) AS t(k,v) ORDER BY k", []Row{{"a", int64(1)}, {"b", int64(2)}}},
		{"SELECT p, x FROM (SELECT array('a','b') AS a) t LATERAL VIEW POSEXPLODE(t.a) e AS p,x ORDER BY p", []Row{{int64(0), "a"}, {int64(1), "b"}}},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			r, err := s.Query(context.Background(), tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(r.Rows, tc.want) {
				t.Fatalf("got %#v, want %#v", r.Rows, tc.want)
			}
		})
	}
}

func TestRecursiveQueries(t *testing.T) {
	s := NewSession()
	for _, tc := range []struct {
		sql  string
		want []Row
	}{
		{"WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 5) SELECT i FROM n ORDER BY i", []Row{{int64(1)}, {int64(2)}, {int64(3)}, {int64(4)}, {int64(5)}}},
		{"WITH RECURSIVE n(i) AS (SELECT 1 UNION SELECT i FROM n) SELECT * FROM n", []Row{{int64(1)}}},
		{"WITH RECURSIVE a AS (SELECT 1 AS x), b AS (SELECT x + 1 AS y FROM a) SELECT y FROM b", []Row{{int64(2)}}},
		{"WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n) SELECT i FROM n LIMIT 4", []Row{{int64(1)}, {int64(2)}, {int64(3)}, {int64(4)}}},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			r, err := s.Query(context.Background(), tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(r.Rows, tc.want) {
				t.Fatalf("got %#v, want %#v", r.Rows, tc.want)
			}
		})
	}
	limits := DefaultLimits()
	limits.MaxRecursionLevels = 3
	limited, err := NewSessionWithLimits(limits)
	if err != nil {
		t.Fatal(err)
	}
	_, err = limited.Query(context.Background(), "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n) SELECT * FROM n")
	if !IsCode(err, LimitExceeded) {
		t.Fatalf("got %v", err)
	}
}

func TestResourceLimits(t *testing.T) {
	for _, tc := range []struct {
		field  string
		limits Limits
		sql    string
	}{
		{MaxResultRowsField, Limits{MaxResultRows: 2}, "SELECT id FROM sales ORDER BY id"},
		{MaxScannedRowsField, Limits{MaxScannedRows: 2}, "SELECT id FROM sales"},
		{MaxWorkingMemoryBytesField, Limits{MaxWorkingMemoryBytes: 64}, "SELECT id FROM sales ORDER BY id"},
		{MaxStringBytesField, Limits{MaxStringBytes: 3}, "SELECT concat('ab', 'cd')"},
		{MaxRecursionLevelsField, Limits{MaxRecursionLevels: 2}, "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<4) SELECT * FROM n"},
		{MaxRecursionRowsField, Limits{MaxRecursionRows: 2}, "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<4) SELECT * FROM n"},
	} {
		t.Run(tc.field, func(t *testing.T) {
			s, err := NewSessionWithLimits(tc.limits)
			if err != nil {
				t.Fatal(err)
			}
			_, base := testSession(t)
			if err := s.Register("sales", base); err != nil {
				t.Fatal(err)
			}
			_, err = s.Query(context.Background(), tc.sql)
			if !IsCode(err, LimitExceeded) {
				t.Fatalf("got %v", err)
			}
			var limit *LimitError
			if !errors.As(err, &limit) || limit.Field() != tc.field || limit.Actual <= limit.Limit {
				t.Fatalf("invalid limit error: %v", err)
			}
		})
	}
}

func TestSelectGenerators(t *testing.T) {
	s := NewSession()
	for _, tc := range []struct {
		sql  string
		want []Row
	}{
		{"SELECT explode(array(2,3)) AS x", []Row{{int64(2)}, {int64(3)}}},
		{"SELECT posexplode(array('a','b')) AS (p, x)", []Row{{int64(0), "a"}, {int64(1), "b"}}},
		{"SELECT explode(map('a',1,'b',2)) AS (k,v)", []Row{{"a", int64(1)}, {"b", int64(2)}}},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			r, err := s.Query(context.Background(), tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(r.Rows, tc.want) {
				t.Fatalf("got %#v, want %#v", r.Rows, tc.want)
			}
		})
	}
}

func TestConditionalFunctions(t *testing.T) {
	s, _ := testSession(t)
	r, err := s.Query(context.Background(), "SELECT nullifzero(0), nullifzero(7), zeroifnull(CAST(NULL AS INT)), nvl2(NULL, 1, 2), nanvl(CAST('NaN' AS DOUBLE), 3.0D)")
	if err != nil {
		t.Fatal(err)
	}
	want := []Row{{nil, int64(7), int64(0), int64(2), float64(3)}}
	if !reflect.DeepEqual(r.Rows, want) {
		t.Fatalf("got %#v, want %#v", r.Rows, want)
	}
}

func TestTemporalFunctions(t *testing.T) {
	s, _ := testSession(t)
	r, err := s.Query(context.Background(), `SELECT
		EXTRACT(YEAR FROM DATE '2024-02-29'),
		EXTRACT(SECOND FROM TIMESTAMP '2024-02-29 12:34:56.123456'),
		date_part('week', DATE '2021-01-01'),
		quarter(DATE '2024-11-05'),
		weekday(DATE '2024-03-04'),
		trunc(DATE '2024-02-29', 'MONTH'),
		date_trunc('week', TIMESTAMP '2024-03-03 12:34:56'),
		date_trunc('unknown', TIMESTAMP '2024-03-03 12:34:56')`)
	if err != nil {
		t.Fatal(err)
	}
	month, err := ParseDate("2024-02-01")
	if err != nil {
		t.Fatal(err)
	}
	week, err := ParseTimestamp("2024-02-26 00:00:00", true)
	if err != nil {
		t.Fatal(err)
	}
	want := []Row{{int64(2024), mustDecimal(t, "56.123456"), int64(53), int64(4), int64(0), month, week, nil}}
	if !reflect.DeepEqual(r.Rows, want) {
		t.Fatalf("got %#v, want %#v", r.Rows, want)
	}
}

func TestStringAndCollectionFunctions(t *testing.T) {
	s, _ := testSession(t)
	r, err := s.Query(context.Background(), `SELECT repeat('ab', 3), lpad('猫', 4, 'xy'),
		rpad('abcd', 2, 'x'), left('猫ab', 2), right('猫ab', 2),
		split_part('a:b:c', ':', -2), substring_index('a.b.c', '.', -2),
		translate('abcabc', 'abc', 'X'), initcap('hELLO world'),
		regexp_extract('abc123', '([0-9]+)', 1), regexp_instr('猫a', 'a'),
		regexp_count('a1b2', '[0-9]'), regexp_like('abc', '^a'),
		concat(array(1, 2), array(3))`)
	if err != nil {
		t.Fatal(err)
	}
	want := []Row{{"ababab", "xyx猫", "ab", "猫a", "ab", "b", "b.c", "XX", "Hello World",
		"123", int64(2), int64(2), true, []any{int64(1), int64(2), int64(3)}}}
	if !reflect.DeepEqual(r.Rows, want) {
		t.Fatalf("got %#v, want %#v", r.Rows, want)
	}
	limits := DefaultLimits()
	limits.MaxStringBytes = 8
	limited, err := NewSessionWithLimits(limits)
	if err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{"SELECT repeat('x', 100)", "SELECT lpad('x', 100, 'a')", "SELECT regexp_replace('aaaa', '(a)', '$1$1$1')"} {
		if _, err := limited.Query(context.Background(), sql); !IsCode(err, LimitExceeded) {
			t.Fatalf("%s: %v", sql, err)
		}
	}
}

func TestConcurrentSessionWrites(t *testing.T) {
	s, _ := testSession(t)
	ctx := context.Background()
	const workers, writes = 8, 4
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for worker := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for n := range writes {
				for attempts := 0; ; attempts++ {
					_, err := s.Exec(ctx, "INSERT INTO sales VALUES ($1, 'C', 1)", worker*writes+n+100)
					if err == nil {
						break
					}
					if !IsCode(err, Conflict) || attempts >= 100 {
						errs <- err
						return
					}
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	r, err := s.Query(ctx, "SELECT COUNT(*) FROM sales")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{int64(5 + workers*writes)}}) {
		t.Fatalf("rows: %#v, %v", r, err)
	}
}
