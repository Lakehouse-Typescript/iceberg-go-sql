package icebergsql

import (
	"strconv"
	"strings"
	"sync"
	"time"
	_ "time/tzdata"
)

func bindZoneConversion(name string, args []boundExpr) (boundExpr, error) {
	if len(args) != 2 {
		return boundExpr{}, failure(InvalidArgument, "%s expects two arguments", name)
	}
	if args[1].typ.Kind != StringKind && args[1].typ.Kind != NullKind {
		return boundExpr{}, failure(InvalidArgument, "%s requires a time zone string", name)
	}
	var mu sync.Mutex
	locations := make(map[string]*time.Location)
	locationFor := func(name string) (*time.Location, error) {
		mu.Lock()
		location := locations[name]
		mu.Unlock()
		if location != nil {
			return location, nil
		}
		location, err := sqlLocation(name)
		if err == nil {
			mu.Lock()
			if len(locations) < 32 {
				locations[name] = location
			}
			mu.Unlock()
		}
		return location, err
	}
	return boundExpr{Type{Kind: TimestampTZKind}, func(e *execution, row Row) (any, error) {
		value, err := args[0].eval(e, row)
		if err != nil || value == nil {
			return nil, err
		}
		zone, err := args[1].eval(e, row)
		if err != nil || zone == nil {
			return nil, err
		}
		nameOfZone, ok := zone.(string)
		if !ok {
			return nil, failure(InvalidArgument, "%s requires a time zone string", name)
		}
		location, err := locationFor(nameOfZone)
		if err != nil {
			return nil, err
		}
		ts, err := castAs[TimestampTZ](value, Type{Kind: TimestampTZKind})
		if err != nil {
			return nil, err
		}
		t := time.UnixMicro(int64(ts)).UTC()
		if name == "FROM_UTC_TIMESTAMP" {
			t = wallTime(t.In(location))
		} else {
			t, err = wallToInstant(t, location)
			if err != nil {
				return nil, err
			}
		}
		micros := t.UnixMicro()
		if !time.UnixMicro(micros).Equal(t) {
			return nil, failure(Overflow, "timestamp out of range")
		}
		return TimestampTZ(micros), nil
	}}, nil
}

func sqlLocation(name string) (*time.Location, error) {
	if name == "" || name == "Local" || len(name) > 128 {
		return nil, failure(InvalidArgument, "invalid time zone %q", name)
	}
	if name == "Z" || name == "UT" {
		return time.UTC, nil
	}
	offset := name
	for _, prefix := range []string{"UTC", "GMT", "UT"} {
		if strings.HasPrefix(name, prefix) && len(name) > len(prefix) {
			offset = name[len(prefix):]
			break
		}
	}
	if offset[0] == '+' || offset[0] == '-' {
		sign := 1
		if offset[0] == '-' {
			sign = -1
		}
		raw := offset[1:]
		var parts []string
		if strings.Contains(raw, ":") {
			parts = strings.Split(raw, ":")
		} else {
			switch len(raw) {
			case 1:
				parts = []string{"0" + raw}
			case 2:
				parts = []string{raw}
			case 4:
				parts = []string{raw[:2], raw[2:]}
			case 6:
				parts = []string{raw[:2], raw[2:4], raw[4:]}
			}
		}
		if len(parts) >= 1 && len(parts) <= 3 {
			n := [3]int{}
			valid := true
			for i, part := range parts {
				if len(part) != 2 || part[0] < '0' || part[0] > '9' || part[1] < '0' || part[1] > '9' {
					valid = false
					break
				}
				n[i], _ = strconv.Atoi(part)
			}
			if valid && n[0] <= 18 && n[1] < 60 && n[2] < 60 && (n[0] < 18 || n[1]+n[2] == 0) {
				return time.FixedZone(name, sign*(n[0]*3600+n[1]*60+n[2])), nil
			}
		}
		return nil, failure(InvalidArgument, "invalid time zone %q", name)
	}
	location, err := time.LoadLocation(name)
	if err != nil {
		return nil, failure(InvalidArgument, "invalid time zone %q", name)
	}
	return location, nil
}

func wallTime(t time.Time) time.Time {
	y, m, d := t.Date()
	h, min, s := t.Clock()
	return time.Date(y, m, d, h, min, s, t.Nanosecond(), time.UTC)
}

// Resolve overlaps to the earlier instant and move gaps forward by the
// transition size, matching Java's local date-time resolution.
func wallToInstant(wall time.Time, location *time.Location) (time.Time, error) {
	end := wall.Add(48 * time.Hour)
	offsets := make(map[int]struct{})
	for cursor := wall.Add(-48 * time.Hour); !cursor.After(end); {
		local := cursor.In(location)
		_, offset := local.Zone()
		offsets[offset] = struct{}{}
		_, next := local.ZoneBounds()
		if next.IsZero() || !next.After(cursor) {
			break
		}
		cursor = next
	}
	var exact, forward time.Time
	var forwardWall time.Time
	var hasExact, hasForward bool
	for offset := range offsets {
		candidate := wall.Add(-time.Duration(offset) * time.Second)
		local := wallTime(candidate.In(location))
		if local.Equal(wall) && (!hasExact || candidate.Before(exact)) {
			exact = candidate
			hasExact = true
		}
		if local.After(wall) && (!hasForward || local.Before(forwardWall) || local.Equal(forwardWall) && candidate.Before(forward)) {
			forward, forwardWall = candidate, local
			hasForward = true
		}
	}
	if hasExact {
		return exact, nil
	}
	if hasForward {
		return forward, nil
	}
	return time.Time{}, failure(InvalidArgument, "cannot resolve local timestamp in %s", location)
}
