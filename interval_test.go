package icebergsql

import (
	"context"
	"encoding/json"
	"math"
	"os"
	"reflect"
	"testing"
)

func intervalTestDate(t *testing.T, s string) Date {
	t.Helper()
	d, err := ParseDate(s)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func intervalTestTimestamp(t *testing.T, s string, zone bool) any {
	t.Helper()
	v, err := ParseTimestamp(s, zone)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestIntervals(t *testing.T) {
	cases := []struct {
		name, sql string
		want      []Row
	}{
		{"literals", "SELECT INTERVAL '2-3' YEAR TO MONTH, INTERVAL -'4' DAY, INTERVAL '1 02:03:04.1234567' DAY TO SECOND, INTERVAL 1 DAY 2 HOURS 3.25 SECONDS",
			[]Row{{Interval{Months: 27, Qualifier: "year to month"}, Interval{Microseconds: -4 * microsPerDay, Qualifier: "day"}, Interval{Microseconds: microsPerDay + 2*microsPerHour + 3*microsPerMinute + 4_123_456, Qualifier: "day to second"}, Interval{Microseconds: microsPerDay + 2*microsPerHour + 3_250_000, Qualifier: "day to second"}}}},
		{"multi units", "SELECT INTERVAL '2 years 3 months', INTERVAL '1' HOUR '30' MINUTES, INTERVAL 2 WEEKS, INTERVAL 123 MICROSECONDS",
			[]Row{{Interval{Months: 27, Qualifier: "year to month"}, Interval{Microseconds: 90 * microsPerMinute, Qualifier: "hour to minute"}, Interval{Microseconds: 14 * microsPerDay, Qualifier: "day"}, Interval{Microseconds: 123, Qualifier: "second"}}}},
		{"date arithmetic", "SELECT DATE '2024-01-31' + INTERVAL 1 MONTH, INTERVAL 2 DAYS + DATE '2024-02-28', DATE '2024-03-31' - INTERVAL 1 MONTH, DATE '2024-03-01' - DATE '2024-02-28', DATE '2024-03-01' - 2",
			[]Row{{intervalTestDate(t, "2024-02-29"), intervalTestDate(t, "2024-03-01"), intervalTestDate(t, "2024-02-29"), Interval{Microseconds: 2 * microsPerDay, Qualifier: "day"}, intervalTestDate(t, "2024-02-28")}}},
		{"timestamp arithmetic", "SELECT DATE '2024-02-29' + INTERVAL 12 HOURS, TIMESTAMP_NTZ '2024-01-31 23:30:00.123456' + INTERVAL 1 MONTH, TIMESTAMP '2024-01-02 01:02:03' - TIMESTAMP '2024-01-01 00:00:00'",
			[]Row{{intervalTestTimestamp(t, "2024-02-29 12:00:00", true), intervalTestTimestamp(t, "2024-02-29 23:30:00.123456", false), Interval{Microseconds: 25*microsPerHour + 2*microsPerMinute + 3*microsPerSecond, Qualifier: "day to second"}}}},
		{"interval arithmetic", "SELECT -INTERVAL 2 DAYS, INTERVAL 1 DAY + INTERVAL 3 HOURS, INTERVAL '1' MONTH / 2, 2 * INTERVAL 3 SECONDS, INTERVAL 1 YEAR = INTERVAL 12 MONTHS",
			[]Row{{Interval{Microseconds: -2 * microsPerDay, Qualifier: "day"}, Interval{Microseconds: microsPerDay + 3*microsPerHour, Qualifier: "day to hour"}, Interval{Months: 1, Qualifier: "year to month"}, Interval{Microseconds: 6 * microsPerSecond, Qualifier: "day to second"}, true}}},
		{"casts", "SELECT CAST('1-6' AS INTERVAL YEAR TO MONTH), CAST(INTERVAL '1-6' YEAR TO MONTH AS INTERVAL YEAR), TRY_CAST('bad' AS INTERVAL DAY), CAST(CAST(INTERVAL '1 02:03:04.5' DAY TO SECOND AS STRING) AS INTERVAL DAY TO SECOND)",
			[]Row{{Interval{Months: 18, Qualifier: "year to month"}, Interval{Months: 12, Qualifier: "year"}, nil, Interval{Microseconds: microsPerDay + 2*microsPerHour + 3*microsPerMinute + 4_500_000, Qualifier: "day to second"}}}},
		{"extract", "SELECT EXTRACT(YEAR FROM INTERVAL '2-3' YEAR TO MONTH), EXTRACT(MONTH FROM INTERVAL '2-3' YEAR TO MONTH), DATE_PART('second', INTERVAL '1 02:03:04.5' DAY TO SECOND)",
			[]Row{{int64(2), int64(3), mustDecimal(t, "4.500000")}}},
		{"aggregates", "SELECT SUM(x), AVG(x), MIN(x), MAX(x) FROM VALUES (INTERVAL 1 DAY), (INTERVAL 3 DAYS) AS t(x)",
			[]Row{{Interval{Microseconds: 4 * microsPerDay, Qualifier: "day"}, Interval{Microseconds: 2 * microsPerDay, Qualifier: "day to second"}, Interval{Microseconds: microsPerDay, Qualifier: "day"}, Interval{Microseconds: 3 * microsPerDay, Qualifier: "day"}}}},
		{"date range window", "SELECT d, COUNT(*) OVER (ORDER BY d RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW) FROM VALUES (DATE '2024-01-01'), (DATE '2024-01-02'), (DATE '2024-01-04') AS t(d) ORDER BY d",
			[]Row{{intervalTestDate(t, "2024-01-01"), int64(1)}, {intervalTestDate(t, "2024-01-02"), int64(2)}, {intervalTestDate(t, "2024-01-04"), int64(1)}}},
		{"timestamp range window", "SELECT t, COUNT(*) OVER (ORDER BY t DESC RANGE BETWEEN INTERVAL 1 HOUR PRECEDING AND CURRENT ROW) FROM VALUES (TIMESTAMP '2024-01-01 00:00:00'), (TIMESTAMP '2024-01-01 00:30:00'), (TIMESTAMP '2024-01-01 02:00:00') AS v(t) ORDER BY t",
			[]Row{{intervalTestTimestamp(t, "2024-01-01 00:00:00", true), int64(2)}, {intervalTestTimestamp(t, "2024-01-01 00:30:00", true), int64(1)}, {intervalTestTimestamp(t, "2024-01-01 02:00:00", true), int64(1)}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := NewSession().Query(context.Background(), tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got.Rows, tc.want) {
				t.Fatalf("got %#v, want %#v", got.Rows, tc.want)
			}
		})
	}
}

func TestIntervalErrors(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		code ErrorCode
	}{
		{"SELECT INTERVAL 1 YEAR 1 DAY", InvalidArgument},
		{"SELECT INTERVAL '1-12' YEAR TO MONTH", InvalidCast},
		{"SELECT INTERVAL '1 24:00:00' DAY TO SECOND", InvalidCast},
		{"SELECT INTERVAL 1 YEAR + INTERVAL 1 DAY", InvalidArgument},
		{"SELECT INTERVAL 1 DAY / 0", DivisionByZero},
		{"SELECT INTERVAL '2147483648' MONTH", Overflow},
		{"SELECT INTERVAL '9223372036854.775808' SECOND", Overflow},
		{"SELECT EXTRACT(YEAR FROM INTERVAL 1 DAY)", InvalidArgument},
		{"SELECT COUNT(*) OVER (ORDER BY DATE '2024-01-01' RANGE BETWEEN INTERVAL 1 HOUR PRECEDING AND CURRENT ROW)", InvalidArgument},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			_, err := NewSession().Query(context.Background(), tc.sql)
			if !IsCode(err, tc.code) {
				t.Fatalf("got %v, want %s", err, tc.code)
			}
		})
	}
}

func TestNullTemporalArithmetic(t *testing.T) {
	cases := []struct {
		sql, typ string
	}{
		{"DATE '2024-01-01' + NULL", "date"},
		{"NULL + DATE '2024-01-01'", "date"},
		{"DATE '2024-01-01' - NULL", "date"},
		{"NULL - DATE '2024-01-01'", "interval day"},
		{"TIMESTAMP '2024-01-01 00:00:00' - NULL", "interval day to second"},
		{"NULL - TIMESTAMP '2024-01-01 00:00:00'", "interval day to second"},
		{"NULL + INTERVAL 1 DAY", "interval day"},
		{"INTERVAL 1 DAY - NULL", "interval day"},
		{"NULL - INTERVAL 1 DAY", "interval day"},
		{"NULL * INTERVAL 1 DAY", "interval day to second"},
		{"INTERVAL 1 DAY / NULL", "interval day to second"},
	}
	for _, tc := range cases {
		t.Run(tc.sql, func(t *testing.T) {
			r, err := NewSession().Query(context.Background(), "SELECT "+tc.sql+" AS v")
			if err != nil {
				t.Fatal(err)
			}
			if r.Columns[0].Type.String() != tc.typ || !reflect.DeepEqual(r.Rows, []Row{{nil}}) {
				t.Fatalf("got %s %#v, want %s NULL", r.Columns[0].Type, r.Rows, tc.typ)
			}
		})
	}
	for _, sql := range []string{"NULL / INTERVAL 1 DAY", "INTERVAL 1 DAY % NULL", "TIMESTAMP '2024-01-01 00:00:00' + NULL"} {
		if _, err := NewSession().Query(context.Background(), "SELECT "+sql); !IsCode(err, InvalidArgument) {
			t.Errorf("%s: expected type error, got %v", sql, err)
		}
	}
}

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

func TestIntervalTypeAndValueEdges(t *testing.T) {
	null := Type{Kind: NullKind}
	date := Type{Kind: DateKind}
	integer := Type{Kind: LongKind}
	ts := Type{Kind: TimestampNSKind}
	invalid := Type{Kind: IntervalKind, Interval: "invalid"}
	day := Type{Kind: IntervalKind, Interval: "day"}
	cal := Type{Kind: IntervalKind, Interval: calendarQualifier}
	for _, tc := range []struct {
		op   string
		a, b Type
		want Kind
		bad  bool
	}{
		{"+", null, day, IntervalKind, false},
		{"*", null, cal, IntervalKind, false},
		{"*", null, invalid, "", true},
		{"/", null, day, "", true},
		{"+", null, date, DateKind, false},
		{"-", null, date, IntervalKind, false},
		{"-", null, ts, IntervalKind, false},
		{"*", integer, invalid, "", true},
		{"+", date, invalid, "", true},
		{"+", integer, date, DateKind, false},
		{"+", day, date, DateKind, false},
		{"-", ts, date, IntervalKind, false},
	} {
		got, handled, err := intervalArithmeticType(tc.op, tc.a, tc.b)
		if !handled || (err != nil) != tc.bad || !tc.bad && got.Kind != tc.want {
			t.Errorf("%s %s %s: %s, %v, %v", tc.a, tc.op, tc.b, got, handled, err)
		}
	}
	for _, tc := range []struct {
		op   string
		a, b any
		typ  Type
		bad  bool
	}{
		{"+", int64(2), Date(0), date, false},
		{"+", Date(0), "bad", date, true},
		{"+", Date(math.MaxInt32), int64(1), date, true},
		{"-", "bad", Timestamp(0), Type{Kind: IntervalKind, Interval: "day to second"}, true},
		{"-", Timestamp(0), "bad", Type{Kind: IntervalKind, Interval: "day to second"}, true},
		{"+", Interval{Qualifier: "day", Microseconds: microsPerDay}, Date(0), date, false},
		{"+", "bad", int64(1), date, true},
	} {
		if _, err := intervalArithmetic(tc.op, tc.a, tc.b, tc.typ); (err != nil) != tc.bad {
			t.Errorf("%v %s %v: %v", tc.a, tc.op, tc.b, err)
		}
	}
	for _, tc := range []struct {
		value any
		typ   Type
	}{
		{TimestampNS(0), Type{Kind: TimestampNSKind}},
		{TimestampTZNS(0), Type{Kind: TimestampTZNSKind}},
	} {
		got, err := addTemporalInterval(tc.value, Interval{Qualifier: "second", Microseconds: 1}, false, tc.typ)
		if err != nil || valueType(got).Kind != tc.typ.Kind {
			t.Errorf("%s: %T %v", tc.typ, got, err)
		}
	}
}
