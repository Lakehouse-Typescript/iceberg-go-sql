package icebergsql

import (
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

func checkedJoin(e *execution, parts []string, separator string) (string, error) {
	var size int64
	for i, part := range parts {
		if i > 0 {
			if err := e.checkStringSize(size, 1, int64(len(separator))); err != nil {
				return "", err
			}
			size += int64(len(separator))
		}
		if err := e.checkStringSize(size, 1, int64(len(part))); err != nil {
			return "", err
		}
		size += int64(len(part))
	}
	return strings.Join(parts, separator), nil
}

func checkedRegexReplace(e *execution, re *regexp.Regexp, source, replacement string) (string, error) {
	var out strings.Builder
	appendText := func(s string) error {
		if err := e.checkStringSize(int64(out.Len()), 1, int64(len(s))); err != nil {
			return err
		}
		out.WriteString(s)
		return nil
	}
	last := 0
	for _, match := range re.FindAllStringSubmatchIndex(source, -1) {
		if err := appendText(source[last:match[0]]); err != nil {
			return "", err
		}
		for rest := replacement; rest != ""; {
			before, after, found := strings.Cut(rest, "$")
			if !found {
				if err := appendText(rest); err != nil {
					return "", err
				}
				break
			}
			if err := appendText(before); err != nil {
				return "", err
			}
			rest = after
			if strings.HasPrefix(rest, "$") {
				if err := appendText("$"); err != nil {
					return "", err
				}
				rest = rest[1:]
				continue
			}
			start := 0
			braced := strings.HasPrefix(rest, "{")
			if braced {
				start = 1
			}
			end := start
			for end < len(rest) {
				r, n := utf8.DecodeRuneInString(rest[end:])
				if !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '_' {
					break
				}
				end += n
			}
			if end == start || braced && (end == len(rest) || rest[end] != '}') {
				if err := appendText("$"); err != nil {
					return "", err
				}
				continue
			}
			if braced {
				end++
			}
			expanded := re.ExpandString(nil, "$"+rest[:end], source, match)
			if err := appendText(string(expanded)); err != nil {
				return "", err
			}
			rest = rest[end:]
		}
		last = match[1]
	}
	if err := appendText(source[last:]); err != nil {
		return "", err
	}
	return out.String(), nil
}

func extraStringScalar(e *execution, name string, v []any) (any, error) {
	source, err := castAs[string](v[0], Type{Kind: StringKind})
	if err != nil {
		return nil, err
	}
	integer := func(x any) (int64, error) {
		return castAs[int64](x, Type{Kind: IntKind})
	}
	text := func(x any) (string, error) {
		return castAs[string](x, Type{Kind: StringKind})
	}
	switch name {
	case "REPEAT":
		n, err := integer(v[1])
		if err != nil {
			return nil, err
		}
		if n <= 0 || source == "" {
			return "", nil
		}
		if err := e.checkStringSize(0, n, int64(len(source))); err != nil {
			return nil, err
		}
		return strings.Repeat(source, int(n)), nil
	case "LPAD", "RPAD", "LEFT", "RIGHT":
		n, err := integer(v[1])
		if err != nil {
			return nil, err
		}
		if n <= 0 {
			return "", nil
		}
		runes := []rune(source)
		if int64(len(runes)) >= n {
			if name == "RIGHT" {
				return string(runes[int64(len(runes))-n:]), nil
			}
			return string(runes[:n]), nil
		}
		if name == "LEFT" || name == "RIGHT" {
			return source, nil
		}
		pad := " "
		if len(v) == 3 {
			pad, err = text(v[2])
			if err != nil {
				return nil, err
			}
		}
		padding := []rune(pad)
		if len(padding) == 0 {
			return source, nil
		}
		needed := n - int64(len(runes))
		copies := needed / int64(len(padding))
		tail := string(padding[:needed%int64(len(padding))])
		if err := e.checkStringSize(int64(len(source)+len(tail)), copies, int64(len(pad))); err != nil {
			return nil, err
		}
		fill := strings.Repeat(pad, int(copies)) + tail
		if name == "LPAD" {
			return fill + source, nil
		}
		return source + fill, nil
	case "SPLIT_PART", "SUBSTRING_INDEX":
		delim, err := text(v[1])
		if err != nil {
			return nil, err
		}
		n, err := integer(v[2])
		if err != nil {
			return nil, err
		}
		if name == "SUBSTRING_INDEX" {
			if n == 0 || delim == "" {
				return "", nil
			}
			if int64(strings.Count(source, delim)) < abs64(n) {
				return source, nil
			}
			s := source
			if n > 0 {
				offset := 0
				for n > 0 {
					i := strings.Index(s, delim)
					if n == 1 {
						return source[:offset+i], nil
					}
					offset += i + len(delim)
					s = source[offset:]
					n--
				}
			} else {
				for n < 0 {
					i := strings.LastIndex(s, delim)
					if n == -1 {
						return source[i+len(delim):], nil
					}
					s = s[:i]
					n++
				}
			}
			return source, nil
		}
		if n == 0 {
			return nil, failure(InvalidArgument, "split_part index cannot be zero")
		}
		if delim == "" {
			if n == 1 || n == -1 {
				return source, nil
			}
			return "", nil
		}
		count := int64(strings.Count(source, delim)) + 1
		if n < 0 {
			n = count + n + 1
		}
		if n < 1 || n > count {
			return "", nil
		}
		for n > 1 {
			i := strings.Index(source, delim)
			source = source[i+len(delim):]
			n--
		}
		part, _, _ := strings.Cut(source, delim)
		return part, nil
	case "TRANSLATE":
		from, err := text(v[1])
		if err != nil {
			return nil, err
		}
		to, err := text(v[2])
		if err != nil {
			return nil, err
		}
		target := []rune(to)
		replacements := make(map[rune]int)
		for i, r := range []rune(from) {
			if _, exists := replacements[r]; !exists {
				replacements[r] = i
			}
		}
		var out strings.Builder
		for _, r := range source {
			if i, found := replacements[r]; found {
				if i >= len(target) {
					continue
				}
				r = target[i]
			}
			s := string(r)
			if err := e.checkStringSize(int64(out.Len()), 1, int64(len(s))); err != nil {
				return nil, err
			}
			out.WriteString(s)
		}
		return out.String(), nil
	case "INITCAP":
		var out strings.Builder
		start := true
		for _, r := range source {
			if unicode.IsSpace(r) {
				start = true
			} else if start {
				r, start = unicode.ToTitle(r), false
			} else {
				r = unicode.ToLower(r)
			}
			out.WriteRune(r)
		}
		return out.String(), nil
	case "REGEXP_EXTRACT", "REGEXP_EXTRACT_ALL", "REGEXP_SUBSTR", "REGEXP_INSTR", "REGEXP_COUNT", "REGEXP_LIKE", "REGEXP", "RLIKE":
		pattern, err := text(v[1])
		if err != nil {
			return nil, err
		}
		re, err := regexp.Compile(pattern)
		if err != nil {
			return nil, failure(InvalidArgument, "invalid regular expression: %v", err)
		}
		switch name {
		case "REGEXP_LIKE", "REGEXP", "RLIKE":
			return re.MatchString(source), nil
		case "REGEXP_SUBSTR":
			match := re.FindString(source)
			if match == "" {
				return nil, nil
			}
			return match, nil
		case "REGEXP_COUNT":
			return int64(len(re.FindAllStringIndex(source, -1))), nil
		case "REGEXP_INSTR":
			match := re.FindStringIndex(source)
			if match == nil {
				return int64(0), nil
			}
			return int64(utf8.RuneCountInString(source[:match[0]]) + 1), nil
		default:
			index := int64(1)
			if len(v) == 3 {
				index, err = integer(v[2])
				if err != nil {
					return nil, err
				}
			}
			if name == "REGEXP_EXTRACT_ALL" {
				if err := e.checkValue(source); err != nil {
					return nil, err
				}
				lease := e.lease()
				defer lease.close()
				matches := re.FindAllStringSubmatchIndex(source, -1)
				if err := lease.add(int64(len(matches)) * 24); err != nil {
					return nil, err
				}
				out := make([]any, 0, len(matches))
				for _, match := range matches {
					if index < 0 || index >= int64(len(match)/2) {
						return nil, failure(InvalidArgument, "regular expression group %d out of range", index)
					}
					value := ""
					if match[2*index] >= 0 {
						value = source[match[2*index]:match[2*index+1]]
					}
					out = append(out, value)
				}
				return out, nil
			}
			if index < 0 || index > int64(re.NumSubexp()) {
				return nil, failure(InvalidArgument, "regular expression group %d out of range", index)
			}
			match := re.FindStringSubmatchIndex(source)
			if match == nil || match[2*index] < 0 {
				return "", nil
			}
			return source[match[2*index]:match[2*index+1]], nil
		}
	}
	return nil, failure(Unsupported, "string function %s", name)
}
