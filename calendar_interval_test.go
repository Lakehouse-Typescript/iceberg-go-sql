package icebergsql

import (
	"context"
	"reflect"
	"testing"
)

func TestCalendarIntervals(t *testing.T) {
	cases := []struct {
		sql  string
		want Row
	}{
		{"SELECT typeof(make_interval()), cast(make_interval() as string), cast(make_interval(1,2,3,4,5,6,7.123456) as string), cast(make_interval(-1,2,-3,4,-5,6,-7.123456) as string)", Row{"interval", "0 seconds", "1 years 2 months 25 days 5 hours 6 minutes 7.123456 seconds", "-10 months -17 days -4 hours -54 minutes -7.123456 seconds"}},
		{"SELECT cast(make_interval(0,0,0,0,0,90,61.123456) as string), cast(make_interval(0,0,0,0,-25) as string), cast(make_interval(0,0,0,0,0,0,0.0000005) as string)", Row{"1 hours 31 minutes 1.123456 seconds", "-25 hours", "0.000001 seconds"}},
		{"SELECT cast(make_interval(1,2,3,4,5,6,7.123456)/2 as string), cast(make_interval(1,2,3,4,5,6,7.123456)*0.5 as string), cast(make_interval(1)+make_interval(0,1) as string), cast(-make_interval(1,2) as string)", Row{"7 months 12 days 14 hours 33 minutes 3.561728 seconds", "7 months 12 days 14 hours 33 minutes 3.561728 seconds", "1 years 1 months", "-1 years -2 months"}},
		{"SELECT cast(date'2024-01-31'+make_interval(0,1,0,1) as string), cast(timestamp'2024-01-31 23:00:00'+make_interval(0,1,0,1,2) as string)", Row{"2024-03-01", "2024-03-02 01:00:00"}},
		{"SELECT extract(year from make_interval(1,2,3,4,5,6,7.123456)), extract(month from make_interval(1,2,3,4,5,6,7.123456)), extract(day from make_interval(1,2,3,4,5,6,7.123456)), extract(hour from make_interval(0,0,0,0,49,61)), extract(minute from make_interval(0,0,0,0,49,61)), cast(extract(second from make_interval(0,0,0,0,-25,-61,-61.1)) as string)", Row{int64(1), int64(2), int64(25), int64(2), int64(1), "-1.100000"}},
		{"SELECT cast(make_interval(NULL) as string), typeof(make_interval(1)), cast(make_interval(0,0,0,1,0,0,-1.25) as string)", Row{nil, "interval", "1 days -1.25 seconds"}},
	}
	for _, tc := range cases {
		t.Run(tc.sql, func(t *testing.T) {
			r, err := NewSession().Query(context.Background(), tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(r.Rows, []Row{tc.want}) {
				t.Fatalf("got %#v, want %#v", r.Rows, tc.want)
			}
		})
	}
	for _, sql := range []string{
		"SELECT date'2024-01-01' + make_interval(0,0,0,0,1)",
		"SELECT make_interval() + interval 1 day",
		"SELECT make_interval('bad')",
		"SELECT make_interval()/0",
	} {
		if _, err := NewSession().Query(context.Background(), sql); err == nil {
			t.Errorf("%s: expected error", sql)
		}
	}
}

func TestSparkRegexExtras(t *testing.T) {
	r, err := NewSession().Query(context.Background(), "SELECT regexp_extract_all('a1 b22 c', '([a-z])([0-9]+)', 2), regexp_substr('a12b', '[0-9]+'), regexp_substr('abc', '[0-9]+'), replace('banana','na'), regexp_replace('abab','a','X',3)")
	if err != nil {
		t.Fatal(err)
	}
	want := []Row{{[]any{"1", "22"}, "12", nil, "ba", "abXb"}}
	if !reflect.DeepEqual(r.Rows, want) {
		t.Fatalf("got %#v, want %#v", r.Rows, want)
	}
}
