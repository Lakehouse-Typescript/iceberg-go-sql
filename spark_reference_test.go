package icebergsql

import (
	"context"
	"encoding/json"
	"math"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

type sparkReference struct {
	Queries []struct {
		Name, SQL string
		Expected  struct {
			Columns []struct{ Name, Type string }
			Rows    [][]any
			Error   string
		}
	}
}

func referenceValue(t *testing.T, value any, typ string) any {
	t.Helper()
	if value == nil {
		return nil
	}
	if strings.HasPrefix(typ, "array<") && strings.HasSuffix(typ, ">") {
		items, ok := value.([]any)
		if !ok {
			t.Fatalf("expected array, got %T", value)
		}
		out := make([]any, len(items))
		for i, item := range items {
			out[i] = referenceValue(t, item, typ[6:len(typ)-1])
		}
		return out
	}
	if strings.HasPrefix(typ, "decimal(") {
		var text string
		switch v := value.(type) {
		case Decimal:
			text = v.String()
		case string:
			text = v
		default:
			t.Fatalf("expected decimal, got %T", value)
		}
		if strings.Contains(text, ".") {
			text = strings.TrimSuffix(strings.TrimRight(text, "0"), ".")
		}
		return text
	}
	switch v := value.(type) {
	case int64:
		if typ == "bigint" {
			return strconv.FormatInt(v, 10)
		}
		return float64(v)
	case Date:
		return v.String()
	case float64:
		if math.IsNaN(v) {
			return "NaN"
		}
		if math.IsInf(v, 1) {
			return "Infinity"
		}
		if math.IsInf(v, -1) {
			return "-Infinity"
		}
	}
	return value
}

func TestSparkANSIReference(t *testing.T) {
	data, err := os.ReadFile("testdata/spark-ansi-reference.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture sparkReference
	if err := json.Unmarshal(data, &fixture); err != nil || len(fixture.Queries) == 0 {
		t.Fatalf("invalid reference fixture: %v", err)
	}
	codes := map[string]ErrorCode{
		"AMBIGUOUS_REFERENCE":                         AmbiguousColumn,
		"ARITHMETIC_OVERFLOW":                         Overflow,
		"CAST_INVALID_INPUT":                          InvalidCast,
		"CAST_OVERFLOW":                               Overflow,
		"DATATYPE_MISMATCH.CAST_WITH_FUNC_SUGGESTION": InvalidArgument,
		"DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE":     InvalidArgument,
		"DIVIDE_BY_ZERO":                              DivisionByZero,
		"INVALID_ARRAY_INDEX":                         InvalidArgument,
		"INVALID_INDEX_OF_ZERO":                       InvalidArgument,
	}
	for _, query := range fixture.Queries {
		t.Run(query.Name, func(t *testing.T) {
			result, err := NewSession().Query(context.Background(), query.SQL)
			if query.Expected.Error != "" {
				code, ok := codes[query.Expected.Error]
				if !ok || !IsCode(err, code) {
					t.Fatalf("expected %s, got %v", query.Expected.Error, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(result.Columns) != len(query.Expected.Columns) {
				t.Fatalf("column count: got %d, want %d", len(result.Columns), len(query.Expected.Columns))
			}
			for i, column := range result.Columns {
				want := query.Expected.Columns[i]
				if column.Name != want.Name || column.Type.String() != want.Type {
					t.Fatalf("column %d: got %s %s, want %s %s", i, column.Name, column.Type, want.Name, want.Type)
				}
			}
			if len(result.Rows) != len(query.Expected.Rows) {
				t.Fatalf("row count: got %d, want %d", len(result.Rows), len(query.Expected.Rows))
			}
			for i, row := range result.Rows {
				if len(row) != len(query.Expected.Columns) || len(query.Expected.Rows[i]) != len(row) {
					t.Fatalf("invalid row width at %d", i)
				}
				for j, value := range row {
					typ := query.Expected.Columns[j].Type
					got := referenceValue(t, value, typ)
					want := referenceValue(t, query.Expected.Rows[i][j], typ)
					if !reflect.DeepEqual(got, want) {
						t.Errorf("row %d column %d: got %#v, want %#v", i, j, got, want)
					}
				}
			}
		})
	}
}
