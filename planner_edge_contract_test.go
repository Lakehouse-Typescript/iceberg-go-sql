package icebergsql

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"
)

func TestPlannerValidationContracts(t *testing.T) {
	for _, expr := range []string{
		"count_if()", "approx_count_distinct(1, 2)", "bool_and()",
		"bit_and()", "var_pop()", "count(*) FILTER (WHERE missing)",
		"array_remove(1)", "sequence(1)", "hash()", "sha2('x')",
	} {
		t.Run(expr, func(t *testing.T) {
			if _, err := NewSession().Query(t.Context(), "SELECT "+expr+" FROM VALUES (1) t(x)"); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
	for _, sql := range []string{
		"SELECT row_number() OVER (ROWS BETWEEN missing PRECEDING AND CURRENT ROW) FROM VALUES (1) t(x)",
		"SELECT row_number() OVER (ROWS BETWEEN CURRENT ROW AND missing FOLLOWING) FROM VALUES (1) t(x)",
		"SELECT row_number() OVER (PARTITION BY missing) FROM VALUES (1) t(x)",
		"SELECT row_number() OVER (ORDER BY missing) FROM VALUES (1) t(x)",
		"SELECT sum(missing) OVER () FROM VALUES (1) t(x)",
		"SELECT 1 AS (a, b)",
		"SELECT * FROM UNNEST()",
		"SELECT * FROM UNNEST(missing)",
		"SELECT * FROM VALUES (1) t(x) LEFT JOIN LATERAL UNNEST(array(1)) u(y) ON missing",
		"SELECT * FROM VALUES (1) t(x) LEFT JOIN LATERAL UNNEST(array(1)) u(y) ON 1",
		"WITH RECURSIVE n(x) AS (SELECT missing UNION ALL SELECT x + 1 FROM n) SELECT * FROM n",
		"WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT missing FROM n) SELECT * FROM n",
		"WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x, x FROM n) SELECT * FROM n",
	} {
		t.Run(sql, func(t *testing.T) {
			if _, err := NewSession().Query(t.Context(), sql); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
	keys := make([]string, 64)
	for i := range keys {
		keys[i] = fmt.Sprintf("x + %d", i)
	}
	if _, err := NewSession().Query(t.Context(), "SELECT count(*) FROM VALUES (1) t(x) GROUP BY "+strings.Join(keys, ",")); err == nil {
		t.Fatal("expected grouping key limit")
	}
}

func TestPlannerGroupingAndRecursiveBindings(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want []Row
	}{
		{"SELECT x, grouping_id(), count(*) FROM VALUES (1),(2) t(x) GROUP BY ROLLUP(x) ORDER BY grouping_id(), x", []Row{{int64(1), int64(0), int64(1)}, {int64(2), int64(0), int64(1)}, {nil, int64(1), int64(2)}}},
		{"SELECT count(1, NULL), var_pop(CAST(NULL AS INT)) FROM VALUES (1) t(x)", []Row{{int64(0), nil}}},
		{"WITH RECURSIVE seed AS (SELECT 1 AS x), n(x) AS (SELECT x FROM seed UNION ALL SELECT x + 1 FROM n WHERE x < 3) SELECT x FROM n ORDER BY x", []Row{{int64(1)}, {int64(2)}, {int64(3)}}},
		{"SELECT x, sum(x), rank() OVER (ORDER BY sum(x) DESC) FROM VALUES (1),(1),(2) t(x) GROUP BY x ORDER BY x", []Row{{int64(1), int64(2), int64(1)}, {int64(2), int64(2), int64(1)}}},
		{"SELECT array_remove(NULL, 1)", []Row{{nil}}},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			got, err := NewSession().Query(t.Context(), tc.sql)
			if err != nil || !reflect.DeepEqual(got.Rows, tc.want) {
				t.Fatalf("got %#v, %v, want %#v", got, err, tc.want)
			}
		})
	}
	for _, sql := range []string{
		"SELECT 1 FROM a JOIN b ON EXISTS (SELECT 1 FROM n)",
		"SELECT 1 FROM a JOIN n ON true",
	} {
		q, err := parse(sql)
		if err != nil || !queryReferences(testType[*query](t, q), "n") {
			t.Errorf("reference in %q: %v", sql, err)
		}
	}
}

func TestTemporalAndFunctionBoundaries(t *testing.T) {
	for _, sql := range []string{
		"SELECT 999999999999999999999999999999999999999.0BD",
		"SELECT INTERVAL -'bad DAY'",
		"SELECT INTERVAL '1' DAY 2 MONTHS",
		"SELECT INTERVAL '1' DAY TO MONTH",
		"SELECT * FROM t FOR invalid",
		"SELECT * FROM LATERAL (SELECT 1)",
		"SELECT make_interval(2147483648L)",
		"SELECT make_interval(0,0,0,0,0,0,CAST('NaN' AS DOUBLE))",
	} {
		t.Run(sql, func(t *testing.T) {
			if _, err := NewSession().Query(t.Context(), sql); err == nil {
				t.Fatal("expected invalid temporal value")
			}
		})
	}
	for _, tc := range []struct {
		value  Interval
		factor any
		divide bool
	}{
		{Interval{Months: math.MaxInt32, Qualifier: calendarQualifier}, int64(2), false},
		{Interval{Microseconds: math.MaxInt64, Qualifier: calendarQualifier}, int64(2), false},
		{Interval{Qualifier: calendarQualifier}, int64(0), true},
		{Interval{Qualifier: calendarQualifier}, "bad", false},
	} {
		if _, err := scaleCalendar(tc.value, tc.factor, tc.divide); err == nil {
			t.Errorf("accepted %v, %v", tc.value, tc.factor)
		}
	}
	if got := (Interval{Qualifier: "invalid"}).String(); got != "INTERVAL" {
		t.Fatalf("invalid interval display: %s", got)
	}
	if _, _, ok := intervalRange("day to hour to minute"); ok {
		t.Fatal("accepted invalid interval range")
	}
	if _, err := parseQualifiedInterval("1", "day to second", 1); err == nil {
		t.Fatal("accepted incomplete interval")
	}
	if _, err := negateInterval(Interval{Months: math.MinInt32, Qualifier: "month"}); !IsCode(err, Overflow) {
		t.Fatalf("negation overflow: %v", err)
	}
	if _, err := extractTemporal("YEAR", true); err == nil {
		t.Fatal("accepted non-temporal value")
	}
	if _, err := truncateTemporal("DAY", true, false); err == nil {
		t.Fatal("accepted non-temporal value")
	}
	if _, err := bindMakeInterval(make([]boundExpr, 8)); err == nil {
		t.Fatal("accepted too many interval components")
	}
}

func TestWindowCancellationDuringEvaluation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	order := boundExpr{typ: Type{Kind: LongKind}, eval: func(*execution, Row) (any, error) {
		cancel()
		return int64(1), nil
	}}
	err := evaluateWindow(&execution{ctx: ctx}, []Row{{}}, 0, windowBinding{name: "ROW_NUMBER", order: []boundSort{{expr: order}}})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled window: %v", err)
	}
}
