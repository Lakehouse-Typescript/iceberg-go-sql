package icebergsql

import (
	"math"
	"math/big"
	"strings"
	"time"
)

func temporalTime(v any) (time.Time, error) {
	switch x := v.(type) {
	case Date:
		return time.Unix(int64(x)*86400, 0).UTC(), nil
	case Timestamp:
		return time.UnixMicro(int64(x)).UTC(), nil
	case TimestampTZ:
		return time.UnixMicro(int64(x)).UTC(), nil
	case TimestampNS:
		return time.Unix(0, int64(x)).UTC(), nil
	case TimestampTZNS:
		return time.Unix(0, int64(x)).UTC(), nil
	case string:
		t, err := ParseTimestamp(x, true)
		if err != nil {
			return time.Time{}, err
		}
		timestamp, err := valueAs[TimestampTZ](t)
		if err != nil {
			return time.Time{}, err
		}
		return time.UnixMicro(int64(timestamp)).UTC(), nil
	default:
		return time.Time{}, failure(InvalidArgument, "expected a date or timestamp, got %T", v)
	}
}

func temporalField(field string) (string, bool) {
	switch strings.ToUpper(strings.TrimSpace(field)) {
	case "YEAR", "Y", "YEARS":
		return "YEAR", true
	case "QUARTER", "QTR":
		return "QUARTER", true
	case "MONTH", "MON", "MONTHS":
		return "MONTH", true
	case "WEEK", "WEEKS":
		return "WEEK", true
	case "DAY", "D", "DAYS", "DAYOFMONTH":
		return "DAY", true
	case "DOW", "DAYOFWEEK":
		return "DOW", true
	case "ISODOW", "DAYOFWEEK_ISO":
		return "ISODOW", true
	case "DOY", "DAYOFYEAR":
		return "DOY", true
	case "YEAROFWEEK", "YEAR_OF_WEEK":
		return "YEAROFWEEK", true
	case "HOUR", "HOURS":
		return "HOUR", true
	case "MINUTE", "MINUTES":
		return "MINUTE", true
	case "SECOND", "SECONDS":
		return "SECOND", true
	default:
		return "", false
	}
}

func extractTemporal(field string, v any) (any, error) {
	if iv, ok := v.(Interval); ok {
		return intervalFieldValue(field, iv)
	}
	t, err := temporalTime(v)
	if err != nil {
		return nil, err
	}
	switch field {
	case "YEAR":
		return int64(t.Year()), nil
	case "QUARTER":
		return int64((int(t.Month())-1)/3 + 1), nil
	case "MONTH":
		return int64(t.Month()), nil
	case "WEEK":
		_, week := t.ISOWeek()
		return int64(week), nil
	case "DAY":
		return int64(t.Day()), nil
	case "DOW":
		return int64(t.Weekday()) + 1, nil
	case "ISODOW":
		return int64((int(t.Weekday())+6)%7) + 1, nil
	case "DOY":
		return int64(t.YearDay()), nil
	case "YEAROFWEEK":
		year, _ := t.ISOWeek()
		return int64(year), nil
	case "HOUR":
		return int64(t.Hour()), nil
	case "MINUTE":
		return int64(t.Minute()), nil
	case "SECOND":
		return decimalFrom(big.NewInt(int64(t.Second())*1_000_000+int64(t.Nanosecond()/1000)), 6), nil
	default:
		return nil, failure(InvalidArgument, "unsupported date field %s", field)
	}
}

func truncateTemporal(format, value any, dateOnly bool) (any, error) {
	f, ok := format.(string)
	if !ok {
		return nil, failure(InvalidArgument, "date truncation format must be a string")
	}
	t, err := temporalTime(value)
	if err != nil {
		return nil, err
	}
	y, m, d := t.Date()
	switch strings.ToUpper(strings.TrimSpace(f)) {
	case "YEAR", "YYYY", "YY":
		t = time.Date(y, time.January, 1, 0, 0, 0, 0, time.UTC)
	case "QUARTER":
		t = time.Date(y, time.Month((int(m)-1)/3*3+1), 1, 0, 0, 0, 0, time.UTC)
	case "MONTH", "MON", "MM", "MONTHS":
		t = time.Date(y, m, 1, 0, 0, 0, 0, time.UTC)
	case "WEEK":
		t = time.Date(y, m, d-(int(t.Weekday())+6)%7, 0, 0, 0, 0, time.UTC)
	case "DAY", "DD", "D":
		if dateOnly {
			return nil, nil
		}
		t = time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
	case "HOUR":
		if dateOnly {
			return nil, nil
		}
		t = t.Truncate(time.Hour)
	case "MINUTE":
		if dateOnly {
			return nil, nil
		}
		t = t.Truncate(time.Minute)
	case "SECOND":
		if dateOnly {
			return nil, nil
		}
		t = t.Truncate(time.Second)
	case "MILLISECOND":
		if dateOnly {
			return nil, nil
		}
		t = t.Truncate(time.Millisecond)
	case "MICROSECOND":
		if dateOnly {
			return nil, nil
		}
		t = t.Truncate(time.Microsecond)
	default:
		return nil, nil
	}
	if dateOnly {
		days := floorDiv(t.Unix(), 86400)
		if days < math.MinInt32 || days > math.MaxInt32 {
			return nil, failure(Overflow, "date out of range")
		}
		return Date(days), nil
	}
	micros := t.UnixMicro()
	if !time.UnixMicro(micros).Equal(t) {
		return nil, failure(Overflow, "timestamp out of range")
	}
	return TimestampTZ(micros), nil
}
