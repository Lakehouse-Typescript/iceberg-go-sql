package icebergsql

import (
	"context"
	"math"
	"reflect"
	"testing"
	"time"
)

func TestZoneConversions(t *testing.T) {
	s := NewSession()
	for _, tc := range []struct{ sql, want string }{
		{"SELECT from_utc_timestamp(timestamp '2024-03-31 01:30:00', 'Europe/Berlin')", "2024-03-31 03:30:00"},
		{"SELECT to_utc_timestamp(timestamp '2024-03-31 02:30:00', 'Europe/Berlin')", "2024-03-31 01:30:00"},
		{"SELECT to_utc_timestamp(timestamp '2024-10-27 02:30:00', 'Europe/Berlin')", "2024-10-27 00:30:00"},
		{"SELECT from_utc_timestamp(timestamp '1969-12-31 23:59:59.123456', '+05:30')", "1970-01-01 05:29:59.123456"},
		{"SELECT to_utc_timestamp(timestamp '2024-01-01 12:00:00', 'UTC+05:45')", "2024-01-01 06:15:00"},
		{"SELECT to_utc_timestamp(timestamp '2024-01-01 12:00:00', 'Z')", "2024-01-01 12:00:00"},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			want, err := ParseTimestamp(tc.want, true)
			if err != nil {
				t.Fatal(err)
			}
			r, err := s.Query(context.Background(), tc.sql)
			if err != nil || !reflect.DeepEqual(r.Rows, []Row{{want}}) {
				t.Fatalf("got %#v, %v, want %#v", r, err, want)
			}
		})
	}
	r, err := s.Query(context.Background(), "SELECT from_utc_timestamp(NULL, 'UTC'), to_utc_timestamp(timestamp '2024-01-01 00:00:00', NULL)")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{nil, nil}}) {
		t.Fatalf("nulls: %#v, %v", r, err)
	}
	for _, sql := range []string{
		"SELECT to_utc_timestamp()", "SELECT to_utc_timestamp(timestamp '2024-01-01 00:00:00', 1)",
		"SELECT from_utc_timestamp(timestamp '2024-01-01 00:00:00', 'Not/A_Zone')",
		"SELECT from_utc_timestamp(timestamp '2024-01-01 00:00:00', 'Local')",
	} {
		if _, err := s.Query(context.Background(), sql); !IsCode(err, InvalidArgument) {
			t.Errorf("%s: %v", sql, err)
		}
	}
}

func TestZoneConversionRepeatedAndOverflow(t *testing.T) {
	s := NewSession()
	r, err := s.Query(context.Background(), "SELECT to_utc_timestamp(timestamp '1970-01-01 00:00:00', z) FROM VALUES ('UTC'), ('UTC') t(z)")
	if err != nil || !reflect.DeepEqual(r.Rows, []Row{{TimestampTZ(0)}, {TimestampTZ(0)}}) {
		t.Fatalf("repeated zones: %#v, %v", r, err)
	}
	if _, err := s.Query(context.Background(), "SELECT to_utc_timestamp('bad', 'UTC')"); !IsCode(err, InvalidCast) {
		t.Fatalf("invalid timestamp: %v", err)
	}
	if _, err := s.Query(context.Background(), "SELECT from_utc_timestamp(?, '+18:00')", TimestampTZ(math.MaxInt64)); !IsCode(err, Overflow) {
		t.Fatalf("timestamp overflow: %v", err)
	}
}

func TestSQLLocationOffsets(t *testing.T) {
	for _, tc := range []struct {
		name    string
		seconds int
	}{
		{"+5", 18000}, {"+05", 18000}, {"+0530", 19800}, {"-071530", -26130}, {"-07:15:30", -26130},
		{"GMT-08:00", -28800}, {"UTC+5", 18000}, {"UTC+18:00", 64800}, {"Z", 0}, {"UT", 0},
	} {
		location, err := sqlLocation(tc.name)
		if err != nil {
			t.Fatal(err)
		}
		_, offset := time.Unix(0, 0).In(location).Zone()
		if offset != tc.seconds {
			t.Errorf("%s: %d, want %d", tc.name, offset, tc.seconds)
		}
	}
	for _, name := range []string{"", "Local", "+18:01", "-25", "+05:60", "+5:30", "UTC+", "+ab", "Europe/Unknown"} {
		if _, err := sqlLocation(name); !IsCode(err, InvalidArgument) {
			t.Errorf("%q: %v", name, err)
		}
	}
	wall := time.Time{}
	got, err := wallToInstant(wall, time.UTC)
	if err != nil || !got.Equal(wall) {
		t.Fatalf("zero timestamp: %v, %v", got, err)
	}
}
