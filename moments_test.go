package icebergsql

import (
	"context"
	"math"
	"testing"
)

func TestCentralMoments(t *testing.T) {
	cases := []struct {
		sql  string
		want [][]any
	}{
		{"SELECT SKEWNESS(x), KURTOSIS(x) FROM VALUES (1), (2), (3), (NULL) t(x)", [][]any{{0.0, -1.5}}},
		{"SELECT SKEWNESS(x), KURTOSIS(x) FROM VALUES (2), (2), (2) t(x)", [][]any{{nil, nil}}},
		{"SELECT SKEWNESS(x), KURTOSIS(x) FROM VALUES (CAST(NULL AS DOUBLE)) t(x)", [][]any{{nil, nil}}},
		{"SELECT SKEWNESS(DISTINCT x), KURTOSIS(DISTINCT x) FROM VALUES (1), (1), (2), (3) t(x)", [][]any{{0.0, -1.5}}},
		{"SELECT x, SKEWNESS(x) OVER (ORDER BY x ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), KURTOSIS(x) OVER (ORDER BY x ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM VALUES (1), (2), (3) t(x) ORDER BY x", [][]any{{int64(1), nil, nil}, {int64(2), 0.0, -2.0}, {int64(3), 0.0, -1.5}}},
	}
	for _, tc := range cases {
		t.Run(tc.sql, func(t *testing.T) {
			r, err := NewSession().Query(context.Background(), tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			if len(r.Rows) != len(tc.want) {
				t.Fatalf("got %d rows, want %d", len(r.Rows), len(tc.want))
			}
			for i, row := range r.Rows {
				for j, value := range row {
					want := tc.want[i][j]
					if number, ok := want.(float64); ok {
						got, ok := value.(float64)
						if !ok || math.Abs(got-number) > 1e-12 {
							t.Errorf("row %d column %d: got %v, want %v", i, j, value, want)
						}
					} else if value != want {
						t.Errorf("row %d column %d: got %v, want %v", i, j, value, want)
					}
				}
			}
		})
	}
}
