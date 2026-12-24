package icebergsql

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"
)

type tokenKind uint8

const (
	tokenEOF tokenKind = iota
	tokenWord
	tokenIdentifier
	tokenString
	tokenNumber
	tokenParameter
	tokenSymbol
)

type token struct {
	kind tokenKind
	text string
	pos  int
	end  int
}

func (t token) keyword(s string) bool {
	return t.kind == tokenWord && strings.EqualFold(t.text, s)
}

func (t token) symbol(s string) bool {
	return t.kind == tokenSymbol && t.text == s
}

func syntaxAt(sql string, pos int, message string) error {
	if pos > len(sql) {
		pos = len(sql)
	}
	line, column := 1, 1
	for i := 0; i < pos; {
		r, n := utf8.DecodeRuneInString(sql[i:])
		i += n
		if r == '\n' {
			line++
			column = 1
		} else {
			column++
		}
	}
	return &SyntaxError{Offset: pos, Line: line, Column: column, Message: message}
}

func lex(sql string) ([]token, error) {
	if !utf8.ValidString(sql) {
		return nil, syntaxAt(sql, 0, "invalid UTF-8")
	}
	var out []token
	parameter := 0
	for i := 0; i < len(sql); {
		r, n := utf8.DecodeRuneInString(sql[i:])
		if unicode.IsSpace(r) {
			i += n
			continue
		}
		if strings.HasPrefix(sql[i:], "--") {
			if j := strings.IndexByte(sql[i:], '\n'); j >= 0 {
				i += j + 1
			} else {
				i = len(sql)
			}
			continue
		}
		if strings.HasPrefix(sql[i:], "/*") {
			start, depth := i, 1
			i += 2
			for i < len(sql) && depth > 0 {
				switch {
				case strings.HasPrefix(sql[i:], "/*"):
					depth++
					i += 2
				case strings.HasPrefix(sql[i:], "*/"):
					depth--
					i += 2
				default:
					i++
				}
			}
			if depth != 0 {
				return nil, syntaxAt(sql, start, "unterminated comment")
			}
			continue
		}
		start := i
		raw := (r == 'r' || r == 'R') && i+1 < len(sql) && (sql[i+1] == '\'' || sql[i+1] == '"')
		if raw {
			i++
			r = rune(sql[i])
		}
		if unicode.IsLetter(r) || r == '_' {
			i += n
			for i < len(sql) {
				r, n = utf8.DecodeRuneInString(sql[i:])
				if !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '_' && r != '$' {
					break
				}
				i += n
			}
			out = append(out, token{tokenWord, sql[start:i], start, i})
			continue
		}
		if r == '\'' || r == '"' || r == '\x60' {
			quote := byte(r)
			i++
			var b strings.Builder
			closed := false
			for i < len(sql) {
				c := sql[i]
				i++
				if c == quote {
					if i < len(sql) && sql[i] == quote {
						b.WriteByte(c)
						i++
						continue
					}
					closed = true
					break
				}
				if c == '\\' && !raw && quote != '\x60' && i < len(sql) {
					c = sql[i]
					i++
					switch c {
					case 'n':
						c = '\n'
					case 'r':
						c = '\r'
					case 't':
						c = '\t'
					case 'b':
						c = '\b'
					case '0':
						c = 0
					case 'Z':
						c = 26
					case 'u', 'U':
						width := 4
						if c == 'U' {
							width = 8
						}
						if decoded, next, ok := sqlUnicodeEscape(sql, i, width); ok {
							b.WriteRune(decoded)
							i = next
							continue
						}
					case '%', '_':
						b.WriteByte('\\')
					}
				}
				b.WriteByte(c)
			}
			if !closed {
				return nil, syntaxAt(sql, start, "unterminated quoted value")
			}
			kind := tokenString
			if quote == '\x60' {
				kind = tokenIdentifier
			}
			out = append(out, token{kind, b.String(), start, i})
			continue
		}
		if r >= '0' && r <= '9' || r == '.' && i+1 < len(sql) && sql[i+1] >= '0' && sql[i+1] <= '9' {
			for i < len(sql) && sql[i] >= '0' && sql[i] <= '9' {
				i++
			}
			if i < len(sql) && sql[i] == '.' {
				i++
				for i < len(sql) && sql[i] >= '0' && sql[i] <= '9' {
					i++
				}
			}
			if i < len(sql) && (sql[i] == 'e' || sql[i] == 'E') {
				i++
				if i < len(sql) && (sql[i] == '+' || sql[i] == '-') {
					i++
				}
				digits := i
				for i < len(sql) && sql[i] >= '0' && sql[i] <= '9' {
					i++
				}
				if digits == i {
					return nil, syntaxAt(sql, start, "invalid numeric literal")
				}
			}
			// Spark's numeric suffixes must end at an identifier boundary.
			for _, suffix := range []string{"BD", "L", "F", "D"} {
				end := i + len(suffix)
				if end > len(sql) || !strings.EqualFold(sql[i:end], suffix) {
					continue
				}
				if end < len(sql) {
					next, _ := utf8.DecodeRuneInString(sql[end:])
					if unicode.IsLetter(next) || unicode.IsDigit(next) || next == '_' || next == '$' {
						continue
					}
				}
				i = end
				break
			}
			out = append(out, token{tokenNumber, sql[start:i], start, i})
			continue
		}
		if r == '?' {
			parameter++
			i++
			out = append(out, token{tokenParameter, strconv.Itoa(parameter), start, i})
			continue
		}
		if r == '$' {
			i++
			for i < len(sql) && sql[i] >= '0' && sql[i] <= '9' {
				i++
			}
			if i == start+1 {
				return nil, syntaxAt(sql, start, "invalid parameter")
			}
			num, err := strconv.Atoi(sql[start+1 : i])
			if err != nil || num < 1 {
				return nil, syntaxAt(sql, start, "invalid parameter")
			}
			out = append(out, token{tokenParameter, sql[start+1 : i], start, i})
			continue
		}
		matched := false
		for _, op := range []string{"<=>", "<=", ">=", "<>", "!=", "||", "=>", "::", "->"} {
			if strings.HasPrefix(sql[i:], op) {
				i += len(op)
				out = append(out, token{tokenSymbol, op, start, i})
				matched = true
				break
			}
		}
		if matched {
			continue
		}
		if strings.ContainsRune("(),.*+-/%=<>![]{}:;", r) {
			i += n
			out = append(out, token{tokenSymbol, sql[start:i], start, i})
			continue
		}
		return nil, syntaxAt(sql, start, fmt.Sprintf("unexpected character %q", r))
	}
	out = append(out, token{kind: tokenEOF, pos: len(sql), end: len(sql)})
	return out, nil
}

func sqlUnicodeEscape(sql string, at, width int) (rune, int, bool) {
	if at+width > len(sql) {
		return 0, at, false
	}
	n, err := strconv.ParseUint(sql[at:at+width], 16, 32)
	if err != nil {
		return 0, at, false
	}
	r, next := rune(n), at+width
	if width == 4 && r >= 0xD800 && r <= 0xDBFF && strings.HasPrefix(sql[next:], "\\u") && next+6 <= len(sql) {
		low, err := strconv.ParseUint(sql[next+2:next+6], 16, 16)
		if err == nil {
			combined := utf16.DecodeRune(r, rune(low))
			if combined != utf8.RuneError {
				return combined, next + 6, true
			}
		}
	}
	return r, next, utf8.ValidRune(r)
}
