package icebergsql

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

type sparkTimePart struct {
	letter byte
	count  int
	text   string
}

func sparkTimeParts(pattern string) ([]sparkTimePart, error) {
	if len(pattern) == 0 || len(pattern) > 256 {
		return nil, failure(InvalidArgument, "invalid datetime pattern")
	}
	var parts []sparkTimePart
	for i := 0; i < len(pattern); {
		c := pattern[i]
		if c == '\'' {
			i++
			if i < len(pattern) && pattern[i] == '\'' {
				parts = append(parts, sparkTimePart{text: "'"})
				i++
				continue
			}
			var literal strings.Builder
			closed := false
			for i < len(pattern) {
				if pattern[i] != '\'' {
					literal.WriteByte(pattern[i])
					i++
					continue
				}
				i++
				if i < len(pattern) && pattern[i] == '\'' {
					literal.WriteByte('\'')
					i++
					continue
				}
				closed = true
				break
			}
			if !closed {
				return nil, failure(InvalidArgument, "unterminated datetime pattern literal")
			}
			parts = append(parts, sparkTimePart{text: literal.String()})
			continue
		}
		if c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' {
			j := i + 1
			for j < len(pattern) && pattern[j] == c {
				j++
			}
			n := j - i
			valid := false
			switch c {
			case 'y':
				valid = n >= 1 && n <= 4
			case 'M', 'L':
				valid = n >= 1 && n <= 4
			case 'd', 'H', 'h', 'm', 's':
				valid = n >= 1 && n <= 2
			case 'D':
				valid = n == 3
			case 'E':
				valid = n >= 1 && n <= 4
			case 'a':
				valid = n == 1
			case 'S':
				valid = n >= 1 && n <= 9
			case 'X', 'x':
				valid = n >= 1 && n <= 3
			case 'Z':
				valid = n >= 1 && n <= 3
			}
			if !valid {
				return nil, failure(InvalidArgument, "unsupported datetime pattern field %q", pattern[i:j])
			}
			parts = append(parts, sparkTimePart{letter: c, count: n})
			i = j
			continue
		}
		parts = append(parts, sparkTimePart{text: pattern[i : i+1]})
		i++
	}
	return parts, nil
}

func formatSparkTime(t time.Time, pattern string) (string, error) {
	parts, err := sparkTimeParts(pattern)
	if err != nil {
		return "", err
	}
	var out strings.Builder
	number := func(n, width int) string {
		if width > 1 {
			return fmt.Sprintf("%0*d", width, n)
		}
		return strconv.Itoa(n)
	}
	for _, part := range parts {
		n := part.count
		switch part.letter {
		case 0:
			out.WriteString(part.text)
		case 'y':
			y := t.Year()
			if n == 2 {
				y %= 100
			}
			out.WriteString(number(y, n))
		case 'M', 'L':
			switch n {
			case 3:
				out.WriteString(t.Month().String()[:3])
			case 4:
				out.WriteString(t.Month().String())
			default:
				out.WriteString(number(int(t.Month()), n))
			}
		case 'd':
			out.WriteString(number(t.Day(), n))
		case 'D':
			out.WriteString(number(t.YearDay(), 3))
		case 'E':
			if n < 4 {
				out.WriteString(t.Weekday().String()[:3])
			} else {
				out.WriteString(t.Weekday().String())
			}
		case 'H':
			out.WriteString(number(t.Hour(), n))
		case 'h':
			h := t.Hour() % 12
			if h == 0 {
				h = 12
			}
			out.WriteString(number(h, n))
		case 'm':
			out.WriteString(number(t.Minute(), n))
		case 's':
			out.WriteString(number(t.Second(), n))
		case 'a':
			out.WriteString(t.Format("PM"))
		case 'S':
			fraction := fmt.Sprintf("%09d", t.Nanosecond())
			out.WriteString(fraction[:n])
		case 'X', 'x', 'Z':
			if t.IsZero() || t.Format("-07:00") == "+00:00" {
				if part.letter == 'X' {
					out.WriteByte('Z')
				} else if n == 3 && part.letter == 'x' {
					out.WriteString("+00:00")
				} else if n == 1 && part.letter == 'x' {
					out.WriteString("+00")
				} else {
					out.WriteString("+0000")
				}
			} else if n == 3 && part.letter != 'Z' {
				out.WriteString(t.Format("-07:00"))
			} else if n == 1 && part.letter != 'Z' {
				out.WriteString(t.Format("-07"))
			} else {
				out.WriteString(t.Format("-0700"))
			}
		}
	}
	return out.String(), nil
}

// sparkTimeLayout translates the common Spark datetime fields to a Go layout.
func sparkTimeLayout(pattern string) (string, error) {
	parts, err := sparkTimeParts(pattern)
	if err != nil {
		return "", err
	}
	var out strings.Builder
	for i, part := range parts {
		n := part.count
		switch part.letter {
		case 0:
			out.WriteString(part.text)
		case 'y':
			if n == 2 {
				out.WriteString("06")
			} else {
				out.WriteString("2006")
			}
		case 'M', 'L':
			out.WriteString(map[int]string{1: "1", 2: "01", 3: "Jan", 4: "January"}[n])
		case 'd':
			out.WriteString(map[int]string{1: "2", 2: "02"}[n])
		case 'D':
			out.WriteString("002")
		case 'E':
			if n == 4 {
				out.WriteString("Monday")
			} else {
				out.WriteString("Mon")
			}
		case 'H':
			out.WriteString("15")
		case 'h':
			out.WriteString(map[int]string{1: "3", 2: "03"}[n])
		case 'm':
			out.WriteString(map[int]string{1: "4", 2: "04"}[n])
		case 's':
			out.WriteString(map[int]string{1: "5", 2: "05"}[n])
		case 'a':
			out.WriteString("PM")
		case 'S':
			if i == 0 || parts[i-1].letter != 0 || parts[i-1].text != "." {
				return "", failure(InvalidArgument, "fractional seconds require a decimal point in the datetime pattern")
			}
			out.WriteString(strings.Repeat("9", n))
		case 'X', 'x', 'Z':
			prefix := "-"
			if part.letter == 'X' {
				prefix = "Z"
			}
			if part.letter == 'Z' || n == 2 {
				out.WriteString(prefix + "0700")
			} else if n == 3 {
				out.WriteString(prefix + "07:00")
			} else {
				out.WriteString(prefix + "07")
			}
		}
	}
	return out.String(), nil
}
