package icebergsql

import (
	"context"
	"math"
	"reflect"
	"testing"
)

func TestScalarTemporalResults(t *testing.T) {
	d, err := ParseDate("2024-02-29")
	if err != nil {
		t.Fatal(err)
	}
	next, err := ParseDate("2024-03-02")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		sql  string
		want []Row
	}{
		{"SELECT year(timestamp_ntz'2024-02-29 13:04:05'), month(date'2024-02-29'), day(date'2024-02-29'), dayofmonth(date'2024-02-29')", []Row{{int64(2024), int64(2), int64(29), int64(29)}}},
		{"SELECT hour(timestamp_ntz'2024-02-29 13:04:05'), minute(timestamp_ntz'2024-02-29 13:04:05'), second(timestamp_ntz'2024-02-29 13:04:05')", []Row{{int64(13), int64(4), int64(5)}}},
		{"SELECT dayofweek(date'2024-02-29'), dayofyear(date'2024-02-29'), quarter(date'2024-02-29'), weekday(date'2024-02-29'), weekofyear(date'2024-02-29')", []Row{{int64(5), int64(60), int64(1), int64(3), int64(9)}}},
		{"SELECT date_add(date'2024-02-29', 2), date_sub(date'2024-03-02', 2), datediff(date'2024-03-02', date'2024-02-29'), date_diff(date'2024-02-29', date'2024-03-02')", []Row{{next, d, int64(2), int64(-2)}}},
		{"SELECT to_date('2024-02-29'), date_part('second', timestamp_ntz'2024-02-29 13:04:05.123456')", []Row{{d, mustDecimal(t, "5.123456")}}},
		{"SELECT current_timestamp_ntz(), localtimestamp(), current_timestamp(), now()", nil},
		{"SELECT typeof(NULL), concat_ws(',', array('a', NULL, 'b'), 1), replace('abc', '', 'x'), regexp_replace('abc', 'a', 'x', 9)", []Row{{"void", "a,b,1", "abc", "abc"}}},
		{"SELECT floor(-2.51D, 1), ceil(-2.51D, 1), floor(2.51D, 1), ceil(2.51D, 1)", []Row{{mustDecimal(t, "-2.6"), mustDecimal(t, "-2.5"), mustDecimal(t, "2.5"), mustDecimal(t, "2.6")}}},
		{"SELECT round(-2.5D), bround(-2.5D), bround(-3.5D), round(123, -1), round(1.25, 1)", []Row{{float64(-3), float64(-2), float64(-4), int64(120), mustDecimal(t, "1.3")}}},
		{"SELECT abs(0), signum(0), signum(-2.5), floor(3), ceil(3), pow(2, 3)", []Row{{int64(0), int64(0), mustDecimal(t, "-1.0"), int64(3), int64(3), float64(8)}}},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			if tc.want == nil {
				r, err := NewSession().Query(context.Background(), tc.sql)
				if err != nil || len(r.Rows) != 1 || len(r.Rows[0]) != 4 {
					t.Fatalf("current times: %#v, %v", r, err)
				}
				if _, ok := r.Rows[0][0].(Timestamp); !ok {
					t.Fatalf("local timestamp: %#v", r.Rows[0][0])
				}
				if _, ok := r.Rows[0][2].(TimestampTZ); !ok || r.Rows[0][2] != r.Rows[0][3] {
					t.Fatalf("timestamp: %#v", r.Rows[0])
				}
				return
			}
			checkQueryRows(t, tc.sql, tc.want)
		})
	}
}

func TestScalarArityAndValidation(t *testing.T) {
	s, _ := testSession(t)
	for _, expr := range []string{
		"coalesce()", "if(true)", "nvl2(1)", "nanvl(1)", "nullifzero()", "nullif(1)",
		"greatest()", "current_date(1)", "current_timestamp_ntz(1)", "array_length(array(1))",
		"size()", "element_at(array(1))", "array_contains(array(1))", "repeat('x')",
		"lpad('x')", "initcap()", "lower()", "concat()", "concat_ws()", "substring('x')",
		"startswith('x')", "replace('x')", "split('x')", "regexp_replace('x','x')",
		"abs()", "power(2)", "date_part('year')", "date_trunc('day')", "year()",
		"date_add(date'2024-01-01')", "to_date()", "to_timestamp()",
		"round(1.23, id)", "round(1.23, 1L)", "floor(1.23, NULL)",
		"date_part(id, date'2024-01-01')", "date_part(1, date'2024-01-01')",
		"date_part('century', date'2024-01-01')",
		"concat(array(1), 'x')", "concat_ws(1, 'x')", "substring(1, 1)",
		"replace('abc', 'a', 1)", "regexp_replace('abc', 'a', 1)",
		"split('a', '[')", "array_length(array(1), 2147483648L)",
		"element_at(array(1), 'bad')", "date_add(date'2024-01-01', 'bad')",
		"datediff(date'2024-01-01', 'bad')", "date_add(date'2024-01-01', 2147483647)",
	} {
		t.Run(expr, func(t *testing.T) {
			if _, err := s.Query(context.Background(), "SELECT "+expr+" FROM sales"); err == nil {
				t.Fatalf("accepted %s", expr)
			}
		})
	}
	for _, expr := range []string{
		"coalesce(1, 1 / 0)", "if(true, 1, 1 / 0)", "nvl2(1, 1, 1 / 0)",
		"nullif(1, NULL)", "greatest(NULL, 1)", "least(2, 3)",
		"nullifzero(NULL)", "zeroifnull(NULL)", "concat_ws(NULL, 'x')",
	} {
		if _, err := s.Query(context.Background(), "SELECT "+expr); err != nil {
			t.Errorf("%s: %v", expr, err)
		}
	}
}

func TestNumericScalarSpecialValues(t *testing.T) {
	for _, name := range []string{"ROUND", "BROUND", "FLOOR", "CEIL"} {
		for _, v := range []float64{math.Inf(1), math.Inf(-1), math.NaN()} {
			got, err := numericScalar(name, []any{v, int64(1)}, Type{Kind: DoubleKind})
			if err != nil {
				t.Fatal(err)
			}
			f, ok := got.(float64)
			if !ok || !(math.IsNaN(v) && math.IsNaN(f) || v == f) {
				t.Errorf("%s %v: %#v", name, v, got)
			}
		}
	}
	if _, err := numericScalar("unknown", []any{int64(1)}, Type{Kind: LongKind}); !IsCode(err, Unsupported) {
		t.Fatalf("unknown numeric function: %v", err)
	}
	if _, err := dateScalar("unknown", []any{Date(0)}); !IsCode(err, Unsupported) {
		t.Fatalf("unknown date function: %v", err)
	}
	for _, tc := range []struct {
		name string
		args []any
	}{
		{"YEAR", []any{1}}, {"DATE_ADD", []any{Date(0), "bad"}},
		{"DATEDIFF", []any{Date(0), "bad"}},
	} {
		if _, err := dateScalar(tc.name, tc.args); err == nil {
			t.Errorf("%s accepted %#v", tc.name, tc.args)
		}
	}
	for _, tc := range []struct {
		typ   Type
		scale int64
		want  Type
	}{
		{Type{Kind: DecimalKind, Precision: 5, Scale: 2}, -2, Type{Kind: DecimalKind, Precision: 4}},
		{Type{Kind: DecimalKind, Precision: 5, Scale: 2}, 1, Type{Kind: DecimalKind, Precision: 5, Scale: 1}},
	} {
		if got := roundingDecimalType(tc.typ, tc.scale); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%v at %d: %v", tc.typ, tc.scale, got)
		}
	}
}
