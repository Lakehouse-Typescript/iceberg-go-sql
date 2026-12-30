package icebergsql

import (
	"fmt"
	"strings"
)

type parser struct {
	sql    string
	tokens []token
	pos    int
	depth  int
}

type parseFailure struct{ err error }

func parse(sql string) (stmt statement, err error) {
	if len(sql) > 1<<20 {
		return nil, failure(InvalidArgument, "SQL exceeds one MiB")
	}
	tokens, err := lex(sql)
	if err != nil {
		return nil, err
	}
	if len(tokens) > 100000 {
		return nil, failure(InvalidArgument, "SQL exceeds the token limit")
	}
	p := &parser{sql: sql, tokens: tokens}
	defer func() {
		if r := recover(); r != nil {
			if f, ok := r.(parseFailure); ok {
				stmt, err = nil, f.err
			} else {
				panic(r)
			}
		}
	}()
	stmt = p.statement()
	p.matchSymbol(";")
	if p.peek().kind != tokenEOF {
		p.fail("unexpected token %q", p.peek().text)
	}
	return stmt, nil
}

func (p *parser) peek() token { return p.tokens[p.pos] }
func (p *parser) look(n int) token {
	if p.pos+n >= len(p.tokens) {
		return p.tokens[len(p.tokens)-1]
	}
	return p.tokens[p.pos+n]
}
func (p *parser) take() token {
	t := p.peek()
	if t.kind != tokenEOF {
		p.pos++
	}
	return t
}
func (p *parser) fail(format string, args ...any) {
	panic(parseFailure{syntaxAt(p.sql, p.peek().pos, fmt.Sprintf(format, args...))})
}
func (p *parser) matchKeyword(s string) bool {
	if p.peek().keyword(s) {
		p.take()
		return true
	}
	return false
}
func (p *parser) matchSymbol(s string) bool {
	if p.peek().symbol(s) {
		p.take()
		return true
	}
	return false
}
func (p *parser) expectKeyword(s string) {
	if !p.matchKeyword(s) {
		p.fail("expected %s", s)
	}
}
func (p *parser) expectSymbol(s string) {
	if !p.matchSymbol(s) {
		p.fail("expected %s", s)
	}
}
func (p *parser) enter() {
	p.depth++
	if p.depth > 256 {
		p.fail("SQL nesting exceeds 256 levels")
	}
}
func (p *parser) leave() { p.depth-- }
func (p *parser) identifier() string {
	t := p.peek()
	if t.kind != tokenWord && t.kind != tokenIdentifier {
		p.fail("expected identifier")
	}
	p.take()
	if t.text == "" {
		p.fail("empty identifier")
	}
	return t.text
}
func (p *parser) path() []string {
	names := []string{p.identifier()}
	for p.matchSymbol(".") {
		names = append(names, p.identifier())
	}
	return names
}
func (p *parser) identifierList() []string {
	p.expectSymbol("(")
	names := []string{p.identifier()}
	for p.matchSymbol(",") {
		names = append(names, p.identifier())
	}
	p.expectSymbol(")")
	return names
}

var reserved = map[string]bool{
	"SELECT": true, "FROM": true, "WHERE": true, "GROUP": true, "BY": true,
	"HAVING": true, "ORDER": true, "LIMIT": true, "OFFSET": true, "FETCH": true,
	"UNION": true, "INTERSECT": true, "EXCEPT": true, "ALL": true, "DISTINCT": true,
	"JOIN": true, "INNER": true, "LEFT": true, "RIGHT": true, "FULL": true,
	"CROSS": true, "OUTER": true, "SEMI": true, "ANTI": true, "ON": true, "USING": true,
	"AS": true, "WHEN": true, "THEN": true, "ELSE": true, "END": true,
	"AND": true, "OR": true, "NOT": true, "IS": true, "IN": true, "BETWEEN": true,
	"LIKE": true, "ILIKE": true, "RLIKE": true, "REGEXP": true, "ESCAPE": true,
	"ASC": true, "DESC": true, "NULLS": true, "FIRST": true, "LAST": true,
	"SET": true, "VALUES": true, "MATCHED": true,
	"VERSION": true, "TIMESTAMP": true, "OVER": true, "FILTER": true,
	"ROWS": true, "RANGE": true, "PRECEDING": true, "FOLLOWING": true,
	"PARTITION": true, "WINDOW": true, "FOR": true, "RETURNING": true,
	"NATURAL": true, "LATERAL": true, "WITH": true, "ORDINALITY": true,
}

func (p *parser) optionalAlias() string {
	if p.matchKeyword("AS") {
		return p.identifier()
	}
	t := p.peek()
	if t.kind == tokenIdentifier || t.kind == tokenWord && !reserved[strings.ToUpper(t.text)] {
		return p.identifier()
	}
	return ""
}

func (p *parser) statement() statement {
	switch {
	case p.matchKeyword("USE"):
		catalog := p.matchKeyword("CATALOG")
		if !catalog {
			_ = p.matchKeyword("NAMESPACE") || p.matchKeyword("SCHEMA") || p.matchKeyword("DATABASE")
		}
		return &useStatement{catalog: catalog, name: p.path()}
	case p.matchKeyword("SHOW"):
		return p.show()
	case p.matchKeyword("DESCRIBE"), p.matchKeyword("DESC"):
		return p.describe()
	case p.matchKeyword("EXPLAIN"):
		return &explainStatement{analyze: p.matchKeyword("ANALYZE"), query: p.query()}
	case p.matchKeyword("CALL"):
		s := &callStatement{name: p.path()}
		p.expectSymbol("(")
		if !p.matchSymbol(")") {
			for {
				var arg callArgument
				if (p.peek().kind == tokenWord || p.peek().kind == tokenIdentifier) && p.look(1).symbol("=>") {
					arg.name = p.identifier()
					p.take()
				}
				arg.value = p.expr(1)
				s.args = append(s.args, arg)
				if !p.matchSymbol(",") {
					break
				}
			}
			p.expectSymbol(")")
		}
		return s
	case p.peek().keyword("SELECT"), p.peek().keyword("WITH"), p.peek().keyword("VALUES"), p.peek().symbol("("):
		return p.query()
	case p.matchKeyword("INSERT"):
		return p.insert()
	case p.matchKeyword("UPDATE"):
		return p.update()
	case p.matchKeyword("DELETE"):
		return p.delete()
	case p.matchKeyword("MERGE"):
		return p.merge()
	case p.matchKeyword("CREATE"):
		return p.create()
	case p.matchKeyword("DROP"):
		return p.drop()
	case p.matchKeyword("ALTER"):
		return p.alter()
	default:
		p.fail("expected a SQL statement")
	}
	return nil
}
