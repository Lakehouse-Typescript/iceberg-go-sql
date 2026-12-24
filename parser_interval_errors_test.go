package icebergsql

import (
	"testing"
)

func TestQuotedIntervalUnits(t *testing.T) {
	for _, sql := range []string{
		"SELECT INTERVAL '2' WEEK 1 DAY",
		"SELECT INTERVAL -'2' WEEK 1 DAY",
		"SELECT INTERVAL '100' MILLISECONDS 2 SECONDS",
		"SELECT INTERVAL '2' DAYS - 3 HOURS",
		"SELECT INTERVAL '-2' DAYS - 3 HOURS",
	} {
		t.Run(sql, func(t *testing.T) {
			if _, err := NewSession().Query(t.Context(), sql); err != nil {
				t.Fatal(err)
			}
		})
	}
	for _, sql := range []string{
		"SELECT INTERVAL 'bad' WEEK",
		"SELECT INTERVAL 'bad' DAY 2 HOURS",
		"SELECT INTERVAL '1' YEAR 2 DAYS",
		"SELECT CAST(NULL AS DECIMAL(foo))",
		"SELECT CAST(NULL AS DECIMAL(1.5))",
		"SELECT 0.1e-38BD",
		"SELECT * FROM t RIGHT JOIN UNNEST(array(1)) AS u(x) ON TRUE",
		"SELECT * FROM t FULL JOIN UNNEST(array(1)) AS u(x) ON TRUE",
	} {
		t.Run(sql, func(t *testing.T) {
			if _, err := parse(sql); err == nil {
				t.Fatal("accepted invalid SQL")
			}
		})
	}
}
