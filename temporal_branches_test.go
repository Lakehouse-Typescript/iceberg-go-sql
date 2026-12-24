package icebergsql

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestTemporalFieldsAndTruncation(t *testing.T) {
	value, err := ParseTimestamp("2024-02-29 13:04:05.123456", true)
	if err != nil {
		t.Fatal(err)
	}
	for field, want := range map[string]any{
		"YEAR": int64(2024), "QUARTER": int64(1), "MONTH": int64(2),
		"WEEK": int64(9), "DAY": int64(29), "DOW": int64(5), "ISODOW": int64(4),
		"DOY": int64(60), "YEAROFWEEK": int64(2024), "HOUR": int64(13),
		"MINUTE": int64(4), "SECOND": mustDecimal(t, "5.123456"),
	} {
		t.Run(field, func(t *testing.T) {
			got, err := extractTemporal(field, value)
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("got %#v, %v; want %#v", got, err, want)
			}
		})
	}
	for input, want := range map[string]string{" y ": "YEAR", "qtr": "QUARTER", "mon": "MONTH", "weeks": "WEEK", "dayofmonth": "DAY", "dayofweek": "DOW", "dayofweek_iso": "ISODOW", "dayofyear": "DOY", "year_of_week": "YEAROFWEEK", "hours": "HOUR", "minutes": "MINUTE", "seconds": "SECOND"} {
		if got, ok := temporalField(input); !ok || got != want {
			t.Errorf("%q: %q %v", input, got, ok)
		}
	}
	if _, ok := temporalField("century"); ok {
		t.Fatal("accepted unsupported field")
	}
	for _, tc := range []struct {
		format   string
		dateOnly bool
		want     string
	}{
		{"YEAR", true, "2024-01-01"}, {"QUARTER", true, "2024-01-01"}, {"MONTH", true, "2024-02-01"},
		{"WEEK", true, "2024-02-26"}, {"DAY", false, "2024-02-29 00:00:00"},
		{"HOUR", false, "2024-02-29 13:00:00"}, {"MINUTE", false, "2024-02-29 13:04:00"},
		{"SECOND", false, "2024-02-29 13:04:05"}, {"MILLISECOND", false, "2024-02-29 13:04:05.123"},
		{"MICROSECOND", false, "2024-02-29 13:04:05.123456"},
	} {
		t.Run(tc.format, func(t *testing.T) {
			got, err := truncateTemporal(tc.format, value, tc.dateOnly)
			if err != nil {
				t.Fatal(err)
			}
			var want any
			if tc.dateOnly {
				want, err = ParseDate(tc.want)
			} else {
				want, err = ParseTimestamp(tc.want, true)
			}
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("got %#v, want %#v, %v", got, want, err)
			}
		})
	}
	for _, format := range []string{"DAY", "HOUR", "MINUTE", "SECOND", "MILLISECOND", "MICROSECOND", "invalid"} {
		got, err := truncateTemporal(format, value, true)
		if err != nil || got != nil {
			t.Errorf("date truncation %s: %v %v", format, got, err)
		}
	}
	if _, err := truncateTemporal(1, value, false); !IsCode(err, InvalidArgument) {
		t.Fatalf("format: %v", err)
	}
	if _, err := temporalTime(1); !IsCode(err, InvalidArgument) {
		t.Fatalf("temporal value: %v", err)
	}
	if _, err := extractTemporal("CENTURY", value); !IsCode(err, InvalidArgument) {
		t.Fatalf("field: %v", err)
	}
}

func TestSparkDatetimePatterns(t *testing.T) {
	utc := time.Date(2024, time.February, 29, 0, 4, 5, 123456789, time.UTC)
	offset := utc.In(time.FixedZone("offset", 2*3600+30*60))
	for _, tc := range []struct {
		time          time.Time
		pattern, want string
	}{
		{utc, "yy yyyy M MM MMM MMMM L LL LLL LLLL d dd DDD E EEEE", "24 2024 2 02 Feb February 2 02 Feb February 29 29 060 Thu Thursday"},
		{utc, "H HH h hh m mm s ss a S SS SSS SSSSSSSSS", "0 00 12 12 4 04 5 05 AM 1 12 123 123456789"},
		{utc, "X XX XXX x xx xxx Z ZZ ZZZ", "Z Z Z +00 +0000 +00:00 +0000 +0000 +0000"},
		{offset, "X XX XXX x xx xxx Z", " +02 +0230 +02:30 +02 +0230 +02:30 +0230"[1:]},
		{utc, "yyyy 'year' '' 'it''s'", "2024 year ' it's"},
	} {
		got, err := formatSparkTime(tc.time, tc.pattern)
		if err != nil || got != tc.want {
			t.Errorf("%q got %q, %v; want %q", tc.pattern, got, err, tc.want)
		}
	}
	for pattern, want := range map[string]string{"yyyy-MM-dd'T'HH:mm:ss.SSSXXX": "2006-01-02T15:04:05.999Z07:00", "yy MMMM EEEE": "06 January Monday", "yyyy-MM-dd xx": "2006-01-02 -0700"} {
		got, err := sparkTimeLayout(pattern)
		if err != nil || got != want {
			t.Errorf("%q got %q, %v; want %q", pattern, got, err, want)
		}
	}
	for _, pattern := range []string{"", "QQ", "yyyyy", "MMMMM", "SSSSSSSSSS", "'open", strings.Repeat("y", 257)} {
		if _, err := sparkTimeParts(pattern); !IsCode(err, InvalidArgument) {
			t.Errorf("%q: %v", pattern, err)
		}
	}
	if _, err := sparkTimeLayout("SSS"); !IsCode(err, InvalidArgument) {
		t.Fatalf("fraction without decimal: %v", err)
	}
}
