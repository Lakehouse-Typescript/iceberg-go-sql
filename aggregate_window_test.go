package icebergsql

import (
	"context"
	"math"
	"reflect"
	"testing"
)

func checkQueryRows(t *testing.T, sql string, want []Row) {
	t.Helper()
	result, err := NewSession().Query(context.Background(), sql)
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	if len(result.Rows) != len(want) {
		t.Fatalf("%s: got %#v, want %#v", sql, result.Rows, want)
	}
	for i := range want {
		if len(result.Rows[i]) != len(want[i]) {
			t.Fatalf("row %d: got %#v, want %#v", i, result.Rows[i], want[i])
		}
		for j, expected := range want[i] {
			got := result.Rows[i][j]
			if n, ok := expected.(float64); ok {
				if v, ok := got.(float64); ok && math.Abs(v-n) <= 1e-12*max(1, math.Abs(n)) {
					continue
				}
			}
			if !reflect.DeepEqual(got, expected) {
				t.Errorf("row %d column %d: got %#v, want %#v", i, j, got, expected)
			}
		}
	}
}

func TestAggregateFamilies(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
		want      []Row
	}{
		{"selection", "SELECT min(x), max(x), min_by(y,x), max_by(y,x), first(x), last(x), any_value(x) FROM VALUES (3,6), (1,2), (2,4), (NULL,NULL) t(x,y)", []Row{{int64(1), int64(3), int64(2), int64(6), int64(3), nil, int64(3)}}},
		{"ignore null", "SELECT first(x, TRUE), last(x, TRUE), any_value(x) FROM VALUES (NULL), (2), (3), (NULL) t(x)", []Row{{int64(2), int64(3), int64(2)}}},
		{"collections", "SELECT collect_list(x), collect_set(x), array_agg(x), approx_count_distinct(x), count_if(x > 1), count(DISTINCT x) FROM VALUES (1), (2), (1), (NULL) t(x)", []Row{{[]any{int64(1), int64(2), int64(1)}, []any{int64(1), int64(2)}, []any{int64(1), int64(2), int64(1)}, int64(2), int64(1), int64(2)}}},
		{"boolean", "SELECT bool_and(x), bool_or(x), every(x) FROM VALUES (TRUE), (FALSE), (NULL) t(x)", []Row{{false, true, false}}},
		{"bitwise", "SELECT bit_and(x), bit_or(x), bit_xor(x) FROM VALUES (3), (5), (NULL) t(x)", []Row{{int64(1), int64(7), int64(6)}}},
		{"statistics", "SELECT var_pop(x), var_samp(x), stddev_pop(x), stddev_samp(x), covar_pop(y,x), covar_samp(y,x), corr(y,x), regr_count(y,x), regr_slope(y,x), regr_intercept(y,x), regr_r2(y,x) FROM VALUES (1,2), (2,4), (3,6), (NULL,NULL) t(x,y)", []Row{{2.0 / 3, 1.0, math.Sqrt(2.0 / 3), 1.0, 4.0 / 3, 2.0, 1.0, int64(3), 2.0, 0.0, 1.0}}},
		{"single stats", "SELECT var_pop(x), var_samp(x), stddev_pop(x), stddev_samp(x), corr(x,x), regr_slope(x,x), covar_samp(x,x) FROM VALUES (1) t(x)", []Row{{0.0, nil, 0.0, nil, nil, nil, nil}}},
		{"constant stats", "SELECT corr(y,x), regr_r2(y,x), regr_slope(y,x) FROM VALUES (1,2), (1,3) t(x,y)", []Row{{nil, nil, nil}}},
		{"decimal", "SELECT sum(x), avg(x) FROM VALUES (cast(1.25 as decimal(5,2))), (cast(2.75 as decimal(5,2))) t(x)", []Row{{mustDecimal(t, "4.00"), mustDecimal(t, "2.000000")}}},
		{"interval", "SELECT sum(x), avg(x) FROM VALUES (INTERVAL '1' DAY), (INTERVAL '3' DAY) t(x)", []Row{{Interval{Microseconds: 4 * microsPerDay, Qualifier: "day"}, Interval{Microseconds: 2 * microsPerDay, Qualifier: "day to second"}}}},
		{"empty", "SELECT collect_list(x), collect_set(x), min_by(x,x), sum(x), avg(x), bool_or(x > 0) FROM VALUES (1) t(x) WHERE FALSE", []Row{{[]any{}, []any{}, nil, nil, nil, nil}}},
		{"rollup", "SELECT x, grouping(x), count(*) FROM VALUES (1), (2) t(x) GROUP BY ROLLUP(x) ORDER BY grouping(x), x", []Row{{int64(1), int64(0), int64(1)}, {int64(2), int64(0), int64(1)}, {nil, int64(1), int64(2)}}},
		{"cube", "SELECT grouping_id(x,y), count(*) FROM VALUES (1,2) t(x,y) GROUP BY CUBE(x,y) ORDER BY 1", []Row{{int64(0), int64(1)}, {int64(1), int64(1)}, {int64(2), int64(1)}, {int64(3), int64(1)}}},
		{"explicit sets", "SELECT grouping_id(x,y), count(*) FROM VALUES (1,2), (1,3) t(x,y) GROUP BY GROUPING SETS ((x), (y), ()) ORDER BY 1", []Row{{int64(1), int64(2)}, {int64(2), int64(1)}, {int64(2), int64(1)}, {int64(3), int64(2)}}},
	} {
		t.Run(tc.name, func(t *testing.T) { checkQueryRows(t, tc.sql, tc.want) })
	}
}

func TestWindowFamilies(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
		want      []Row
	}{
		{"ranks", "SELECT x, rank() OVER (ORDER BY x), dense_rank() OVER (ORDER BY x), percent_rank() OVER (ORDER BY x), cume_dist() OVER (ORDER BY x) FROM VALUES (1),(1),(3),(4) t(x) ORDER BY x", []Row{{int64(1), int64(1), int64(1), 0.0, 0.5}, {int64(1), int64(1), int64(1), 0.0, 0.5}, {int64(3), int64(3), int64(2), 2.0 / 3, 0.75}, {int64(4), int64(4), int64(3), 1.0, 1.0}}},
		{"buckets", "SELECT x, ntile(3) OVER (ORDER BY x), ntile(8) OVER (ORDER BY x), percent_rank() OVER (PARTITION BY x ORDER BY x) FROM VALUES (1),(2),(3),(4),(5) t(x) ORDER BY x", []Row{{int64(1), int64(1), int64(1), 0.0}, {int64(2), int64(1), int64(2), 0.0}, {int64(3), int64(2), int64(3), 0.0}, {int64(4), int64(2), int64(4), 0.0}, {int64(5), int64(3), int64(5), 0.0}}},
		{"navigation", "SELECT id, lag(x, 1, -1) IGNORE NULLS OVER (ORDER BY id), lead(x, 1, -1) IGNORE NULLS OVER (ORDER BY id) FROM VALUES (1,10),(2,NULL),(3,30) t(id,x) ORDER BY id", []Row{{int64(1), int64(-1), int64(30)}, {int64(2), int64(10), int64(30)}, {int64(3), int64(10), int64(-1)}}},
		{"values", "SELECT id, first_value(x) IGNORE NULLS OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), last_value(x) IGNORE NULLS OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), nth_value(x, 2) IGNORE NULLS OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM VALUES (1,NULL),(2,20),(3,30) t(id,x) ORDER BY id", []Row{{int64(1), int64(20), int64(30), int64(30)}, {int64(2), int64(20), int64(30), int64(30)}, {int64(3), int64(20), int64(30), int64(30)}}},
		{"rows", "SELECT x, sum(x) OVER (ORDER BY x ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM VALUES (1),(2),(4) t(x) ORDER BY x", []Row{{int64(1), int64(3)}, {int64(2), int64(7)}, {int64(4), int64(6)}}},
		{"range", "SELECT x, sum(x) OVER (ORDER BY x RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM VALUES (1),(2),(4) t(x) ORDER BY x", []Row{{int64(1), int64(3)}, {int64(2), int64(3)}, {int64(4), int64(4)}}},
		{"descending range", "SELECT x, sum(x) OVER (ORDER BY x DESC RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM VALUES (1),(2),(4) t(x) ORDER BY x", []Row{{int64(1), int64(3)}, {int64(2), int64(2)}, {int64(4), int64(4)}}},
		{"range peers", "SELECT x, count(*) OVER (ORDER BY x RANGE BETWEEN CURRENT ROW AND CURRENT ROW) FROM VALUES (NULL),(1),(1),(2) t(x) ORDER BY x NULLS LAST", []Row{{int64(1), int64(2)}, {int64(1), int64(2)}, {int64(2), int64(1)}, {nil, int64(1)}}},
	} {
		t.Run(tc.name, func(t *testing.T) { checkQueryRows(t, tc.sql, tc.want) })
	}
}
