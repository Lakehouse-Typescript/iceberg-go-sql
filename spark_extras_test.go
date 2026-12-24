package icebergsql

import (
	"context"
	"math"
	"reflect"
	"testing"
)

func TestSparkExtraFunctions(t *testing.T) {
	d := func(s string) Date {
		t.Helper()
		v, err := ParseDate(s)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	cases := []struct {
		sql  string
		want Row
	}{
		{"SELECT ascii('é'), ascii('你'), ascii('😀'), ascii(''), chr(-1), chr(65), chr(233), chr(256), chr(511)", Row{int64(233), int64(20320), int64(128512), int64(0), "", "A", "é", "\x00", "ÿ"}},
		{"SELECT locate('é', 'aéé', 2), locate('é', 'aéé', 3), locate('', 'abc', 0), locate('', 'abc', 4), position('a' in 'ba'), position('b','abc')", Row{int64(2), int64(3), int64(0), int64(1), int64(2), int64(2)}},
		{"SELECT isnan(NULL), isnan(cast('NaN' as double)), isnan(1), pmod(-5,3), pmod(-5,-3), pmod(5,-3), try_divide(2,0), try_divide(3,2)", Row{false, true, false, int64(1), int64(-2), int64(2), nil, 1.5}},
		{"SELECT array_remove(array(1,NULL,2,1),1), array_remove(array(1,NULL),cast(NULL as int))", Row{[]any{nil, int64(2)}, nil}},
		{"SELECT sequence(1,5,2), sequence(3,1), sequence(2,2,-1)", Row{[]any{int64(1), int64(3), int64(5)}, []any{int64(3), int64(2), int64(1)}, []any{int64(2)}}},
		{"SELECT sequence(date'2024-01-31',date'2024-04-30',interval 1 month), sequence(date'2024-04-30',date'2024-01-30',interval -1 month)", Row{[]any{d("2024-01-31"), d("2024-02-29"), d("2024-03-31"), d("2024-04-30")}, []any{d("2024-04-30"), d("2024-03-30"), d("2024-02-29"), d("2024-01-30")}}},
		{"SELECT sequence(date'2024-01-01',date'2024-01-05',interval 2 days)", Row{[]any{d("2024-01-01"), d("2024-01-03"), d("2024-01-05")}}},
		{"SELECT add_months(date'2024-01-31',1), last_day(date'2024-02-01'), make_date(2024,2,29), next_day(date'2024-02-01','thu'), dateadd(date'2024-02-01',2)", Row{d("2024-02-29"), d("2024-02-29"), d("2024-02-29"), d("2024-02-08"), d("2024-02-03")}},
		{"SELECT next_day(date'2024-02-01','invalid'), months_between(timestamp'2024-03-31 12:00:00', timestamp'2024-02-29 06:00:00',false), months_between(timestamp'2024-03-30 12:00:00', timestamp'2024-02-28 06:00:00',false)", Row{nil, float64(1), 1 + (2*86400.0+6*3600)/(31*86400)}},
		{"SELECT date_format(timestamp'2024-02-29 13:04:05.123456','yyyy-MM-dd EEEE HH:mm:ss.SSSSSS XXX'), to_date('29/02/2024','dd/MM/yyyy'), to_timestamp('2024-02-29 13:04:05.123','yyyy-MM-dd HH:mm:ss.SSS')", Row{"2024-02-29 Thursday 13:04:05.123456 Z", d("2024-02-29"), TimestampTZ(1709211845123000)}},
		{"SELECT date_format(date'2024-02-03', 'y M d H h m s a ''day'''), date_format(date'2024-02-03','MMM EEE')", Row{"2024 2 3 0 12 0 0 AM day", "Feb Sat"}},
	}
	s := NewSession()
	for _, tc := range cases {
		t.Run(tc.sql, func(t *testing.T) {
			r, err := s.Query(context.Background(), tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(r.Rows, []Row{tc.want}) {
				t.Fatalf("got %#v, want %#v", r.Rows, tc.want)
			}
		})
	}
}

func TestSparkExtraFunctionErrors(t *testing.T) {
	s := NewSession()
	for _, sql := range []string{
		"SELECT sequence(1, 5, 0)", "SELECT sequence(1, 5, -1)",
		"SELECT sequence(5, 1, 1)", "SELECT make_date(2023, 2, 29)",
		"SELECT date_format(date'2024-01-01', 'yyyy-QQ')",
	} {
		if _, err := s.Query(context.Background(), sql); err == nil {
			t.Errorf("%s: expected error", sql)
		}
	}
	if _, err := s.Query(context.Background(), "SELECT sequence(1, 1000001)"); !IsCode(err, LimitExceeded) {
		t.Fatalf("sequence limit: %v", err)
	}
	r, err := s.Query(context.Background(), "SELECT isnan(cast(? as double))", math.NaN())
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{true}}) {
		t.Fatalf("NaN: %#v, %v", r, err)
	}
}
