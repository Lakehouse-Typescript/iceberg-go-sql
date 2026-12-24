package icebergsql

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

func TestJoinVariantsAndErrors(t *testing.T) {
	s, _ := testSession(t)
	ctx := context.Background()
	for _, tc := range []struct {
		sql  string
		want []Row
	}{
		{"SELECT s.id FROM sales s LEFT SEMI JOIN departments d ON d.dept = s.dept ORDER BY s.id", []Row{{int64(1)}, {int64(2)}, {int64(3)}, {int64(4)}}},
		{"SELECT s.id FROM sales s LEFT ANTI JOIN departments d ON s.dept = d.dept", []Row{{int64(5)}}},
		{"SELECT a.x, b.x FROM VALUES (1),(NULL),(2) a(x) LEFT JOIN VALUES (NULL),(1) b(x) ON a.x <=> b.x ORDER BY a.x NULLS FIRST", []Row{{nil, nil}, {int64(1), int64(1)}, {int64(2), nil}}},
		{"SELECT a.x, b.x FROM VALUES (1),(2) a(x) RIGHT JOIN VALUES (2),(3) b(x) ON a.x + 0 = b.x ORDER BY b.x", []Row{{int64(2), int64(2)}, {nil, int64(3)}}},
		{"SELECT s.id FROM sales s JOIN departments d ON s.dept = d.dept AND s.id > 2 ORDER BY s.id", []Row{{int64(3)}, {int64(4)}}},
		{"SELECT a.x, b.x FROM VALUES (1),(2) a(x) CROSS JOIN VALUES (2),(3) b(x) WHERE a.x = b.x", []Row{{int64(2), int64(2)}}},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			r, err := s.Query(ctx, tc.sql)
			if err != nil || !reflect.DeepEqual(r.Rows, tc.want) {
				t.Fatalf("got %#v, %v; want %#v", r, err, tc.want)
			}
		})
	}
	for _, sql := range []string{
		"SELECT * FROM sales JOIN departments USING (absent)",
		"SELECT * FROM sales JOIN departments USING (dept, dept)",
		"SELECT * FROM sales JOIN departments ON 3",
		"SELECT * FROM sales JOIN departments ON 1 / 0 > 1",
	} {
		if _, err := s.Query(ctx, sql); err == nil {
			t.Errorf("accepted %s", sql)
		}
	}
	boom := errors.New("scan failed")
	for _, sql := range []string{
		"SELECT * FROM broken b JOIN sales s ON b.x = s.id",
		"SELECT * FROM sales s JOIN broken b ON s.id = b.x",
	} {
		broken := &failingTable{openErr: boom}
		if err := s.Register("broken", broken); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Query(ctx, sql); !errors.Is(err, boom) {
			t.Errorf("%s: %v", sql, err)
		}
		s.Unregister("broken")
	}
}

func TestGeneratorsAndValidation(t *testing.T) {
	s := NewSession()
	ctx := context.Background()
	for _, tc := range []struct {
		sql  string
		want []Row
	}{
		{"SELECT * FROM INLINE(array(named_struct('a', 1, 'b', 'x'), NULL, named_struct('a', 2, 'b', 'y'))) AS t", []Row{{int64(1), "x"}, {nil, nil}, {int64(2), "y"}}},
		{"SELECT pos, col FROM POSEXPLODE(array(3,4))", []Row{{int64(0), int64(3)}, {int64(1), int64(4)}}},
		{"SELECT key, value FROM EXPLODE(map('a',1,'b',2))", []Row{{"a", int64(1)}, {"b", int64(2)}}},
		{"SELECT inline(array(named_struct('x',1)))", []Row{{int64(1)}}},
		{"SELECT t.x, e.v FROM VALUES (1,array(2)), (2,CAST(NULL AS ARRAY<INT>)) t(x,a) LATERAL VIEW OUTER EXPLODE(t.a) e AS v ORDER BY t.x", []Row{{int64(1), int64(2)}, {int64(2), nil}}},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			r, err := s.Query(ctx, tc.sql)
			if err != nil || !reflect.DeepEqual(r.Rows, tc.want) {
				t.Fatalf("got %#v, %v; want %#v", r, err, tc.want)
			}
		})
	}
	for _, sql := range []string{
		"SELECT * FROM UNNEST()", "SELECT * FROM UNNEST(1)",
		"SELECT * FROM INLINE(array(1))", "SELECT * FROM INLINE(map('x',1))",
		"SELECT * FROM UNNEST(array(1)) t(a,b)",
		"SELECT explode(array(1)), explode(array(2))",
		"SELECT explode(array(1),array(2))",
		"SELECT * FROM VALUES (array(1)) t(a) LEFT JOIN LATERAL UNNEST(t.a) e(x) ON 3",
		"SELECT * FROM VALUES (array(1)) t(a) LEFT JOIN LATERAL UNNEST(t.a) e(x) ON 1 / 0 > 0",
	} {
		if _, err := s.Query(ctx, sql); err == nil {
			t.Errorf("accepted %s", sql)
		}
	}
}

func TestRecursiveReferences(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want bool
	}{
		{"SELECT 1 FROM r", true}, {"SELECT 1 FROM other", false},
		{"SELECT (SELECT 1 FROM r)", true}, {"VALUES ((SELECT 1 FROM r))", true},
		{"SELECT sum(1) FILTER (WHERE EXISTS (SELECT 1 FROM r))", true},
		{"SELECT row_number() OVER (PARTITION BY (SELECT 1 FROM r))", true},
		{"SELECT row_number() OVER (ORDER BY (SELECT 1 FROM r))", true},
		{"SELECT 1 FROM UNNEST(array((SELECT 1 FROM r)))", true},
		{"SELECT 1 ORDER BY (SELECT 1 FROM r)", true},
		{"SELECT 1 LIMIT (SELECT 1 FROM r)", true},
		{"SELECT 1 GROUP BY (SELECT 1 FROM r)", true},
		{"SELECT 1 GROUP BY GROUPING SETS (((SELECT 1 FROM r)))", true},
		{"WITH r AS (SELECT 1) SELECT 1 FROM r", false},
		{"WITH a AS (SELECT 1 FROM r) SELECT 1 FROM a", true},
		{"(SELECT 1 FROM r)", true},
		{"SELECT 1 UNION ALL SELECT 1 FROM r", true},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmt, err := parse(tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			if got := queryReferences(testType[*query](t, stmt), "r"); got != tc.want {
				t.Fatalf("reference %v, want %v", got, tc.want)
			}
		})
	}
	if queryReferences(nil, "r") {
		t.Fatal("nil query has a reference")
	}
	for _, sql := range []string{
		"WITH RECURSIVE r(n) AS (SELECT n FROM r UNION ALL SELECT n FROM r) SELECT * FROM r",
		"WITH RECURSIVE r(a,b) AS (SELECT 1 UNION ALL SELECT n FROM r) SELECT * FROM r",
		"WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n, n FROM r) SELECT * FROM r",
		"WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT CAST(n AS BIGINT) FROM r) SELECT * FROM r",
		"WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n FROM r ORDER BY 1) SELECT * FROM r",
	} {
		if _, err := NewSession().Query(context.Background(), sql); err == nil {
			t.Errorf("accepted %s", sql)
		}
	}
}
