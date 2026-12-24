package icebergsql

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"testing"
)

func TestSparkIntervalReference(t *testing.T) {
	data, err := os.ReadFile("testdata/spark-interval-reference.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Version string
		Queries []struct {
			SQL   string
			Types []string
			Rows  [][]any
		}
	}
	if err := json.Unmarshal(data, &fixture); err != nil || len(fixture.Queries) == 0 {
		t.Fatalf("invalid reference fixture: %v", err)
	}
	for _, q := range fixture.Queries {
		t.Run(q.SQL, func(t *testing.T) {
			result, err := NewSession().Query(context.Background(), q.SQL)
			if err != nil {
				t.Fatal(err)
			}
			if len(result.Columns) != len(q.Types) {
				t.Fatalf("got %d columns, want %d", len(result.Columns), len(q.Types))
			}
			for i, column := range result.Columns {
				if column.Type.String() != q.Types[i] {
					t.Errorf("column %d: got %s, want %s", i, column.Type, q.Types[i])
				}
			}
			rows := make([][]any, len(result.Rows))
			for i, row := range result.Rows {
				rows[i] = make([]any, len(row))
				for j, v := range row {
					switch x := v.(type) {
					case Interval, Date, Timestamp, TimestampTZ, TimestampNS, TimestampTZNS, Decimal:
						rows[i][j] = valueString(x)
					case int64:
						rows[i][j] = float64(x)
					default:
						rows[i][j] = v
					}
				}
			}
			if !reflect.DeepEqual(rows, q.Rows) {
				t.Errorf("got %#v, want %#v", rows, q.Rows)
			}
		})
	}
}
