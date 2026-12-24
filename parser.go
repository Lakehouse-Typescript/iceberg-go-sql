package icebergsql

import (
	"fmt"
	"strconv"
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

func (p *parser) query() *query {
	p.enter()
	defer p.leave()
	q := &query{}
	if p.matchKeyword("WITH") {
		q.recursive = p.matchKeyword("RECURSIVE")
		for {
			c := commonTable{name: p.identifier()}
			if p.peek().symbol("(") {
				c.columns = p.identifierList()
			}
			if q.recursive && p.matchKeyword("MAX") {
				p.expectKeyword("RECURSION")
				p.expectKeyword("LEVEL")
				t := p.take()
				n, err := strconv.ParseInt(t.text, 10, 64)
				if t.kind != tokenNumber || err != nil || n < 0 {
					p.fail("expected a nonnegative integer recursion level")
				}
				c.maxRecursionLevel = &n
			}
			p.expectKeyword("AS")
			p.expectSymbol("(")
			c.query = p.query()
			p.expectSymbol(")")
			q.ctes = append(q.ctes, c)
			if !p.matchSymbol(",") {
				break
			}
		}
	}
	q.body = p.setBody(1)
	if p.matchKeyword("ORDER") {
		p.expectKeyword("BY")
		q.order = p.sortItems()
	}
	if p.matchKeyword("LIMIT") {
		if !p.matchKeyword("ALL") {
			q.limit = p.expr(1)
		}
	}
	if p.matchKeyword("OFFSET") {
		q.offset = p.expr(1)
		p.matchKeyword("ROWS")
		p.matchKeyword("ROW")
	}
	if q.limit == nil && p.matchKeyword("FETCH") {
		if !p.matchKeyword("FIRST") {
			p.expectKeyword("NEXT")
		}
		if p.peek().keyword("ROW") || p.peek().keyword("ROWS") {
			q.limit = &expression{kind: "literal", value: int64(1), typ: Type{Kind: IntKind}}
		} else {
			q.limit = p.expr(1)
		}
		if !p.matchKeyword("ROW") {
			p.expectKeyword("ROWS")
		}
		p.expectKeyword("ONLY")
	}
	return q
}

func setPrecedence(t token) int {
	if t.keyword("INTERSECT") {
		return 2
	}
	if t.keyword("UNION") || t.keyword("EXCEPT") || t.keyword("MINUS") {
		return 1
	}
	return 0
}

func (p *parser) setBody(min int) queryBody {
	var left queryBody
	switch {
	case p.matchKeyword("SELECT"):
		left = p.selectCore()
	case p.matchKeyword("VALUES"):
		left = p.valuesCore()
	case p.matchSymbol("("):
		left = p.query()
		p.expectSymbol(")")
	default:
		p.fail("expected SELECT or VALUES")
	}
	for steps := 0; ; steps++ {
		if steps > 256 {
			p.fail("set operation chain exceeds 256 levels")
		}
		prec := setPrecedence(p.peek())
		if prec < min {
			break
		}
		op := strings.ToUpper(p.take().text)
		all := p.matchKeyword("ALL")
		if !all {
			p.matchKeyword("DISTINCT")
		}
		right := p.setBody(prec + 1)
		left = &setOperation{op: op, all: all, left: &query{body: left}, right: &query{body: right}}
	}
	return left
}

func (p *parser) selectCore() *selectCore {
	s := &selectCore{distinct: p.matchKeyword("DISTINCT")}
	if !s.distinct {
		p.matchKeyword("ALL")
	}
	for {
		x := p.expr(1)
		item := selectItem{expr: x}
		if p.peek().keyword("AS") && p.look(1).symbol("(") {
			p.take()
			item.aliases = p.identifierList()
		} else {
			item.alias = p.optionalAlias()
		}
		s.items = append(s.items, item)
		if !p.matchSymbol(",") {
			break
		}
	}
	if p.matchKeyword("FROM") {
		s.from = p.from()
	}
	if p.matchKeyword("WHERE") {
		s.where = p.expr(1)
	}
	if p.matchKeyword("GROUP") {
		p.expectKeyword("BY")
		if p.peek().keyword("GROUPING") && p.look(1).keyword("SETS") {
			p.take()
			p.take()
			p.expectSymbol("(")
			for {
				p.expectSymbol("(")
				var set []*expression
				if !p.matchSymbol(")") {
					set = p.exprList()
					p.expectSymbol(")")
				}
				s.groupSets = append(s.groupSets, set)
				if !p.matchSymbol(",") {
					break
				}
			}
			p.expectSymbol(")")
		} else {
			s.group = p.exprList()
		}
	}
	if p.matchKeyword("HAVING") {
		s.having = p.expr(1)
	}
	return s
}

func (p *parser) valuesCore() *valuesCore {
	v := &valuesCore{}
	for {
		if p.matchSymbol("(") {
			v.rows = append(v.rows, p.exprList())
			p.expectSymbol(")")
		} else {
			v.rows = append(v.rows, []*expression{p.expr(1)})
		}
		if !p.matchSymbol(",") {
			break
		}
	}
	return v
}

func (p *parser) exprList() []*expression {
	out := []*expression{p.expr(1)}
	for p.matchSymbol(",") {
		out = append(out, p.expr(1))
	}
	return out
}

func (p *parser) from() *relation {
	p.enter()
	defer p.leave()
	left := p.relationAtom()
	for steps := 0; ; steps++ {
		if steps > 256 {
			p.fail("join chain exceeds 256 levels")
		}
		if p.peek().keyword("LATERAL") && p.look(1).keyword("VIEW") {
			p.take()
			p.take()
			outer := p.matchKeyword("OUTER")
			name := strings.ToUpper(p.identifier())
			gen := p.generator(name)
			gen.outer = outer
			right := &relation{generator: gen}
			if !p.peek().keyword("AS") {
				right.alias = p.identifier()
			}
			p.expectKeyword("AS")
			right.columns = append(right.columns, p.identifier())
			for p.matchSymbol(",") {
				right.columns = append(right.columns, p.identifier())
			}
			left = &relation{left: left, right: right, join: "lateral"}
			continue
		}
		j, natural := "", false
		if p.matchKeyword("NATURAL") {
			natural = true
		}
		switch {
		case p.matchSymbol(","):
			j = "cross"
		case p.matchKeyword("JOIN"):
			j = "inner"
		case p.matchKeyword("INNER"):
			p.expectKeyword("JOIN")
			j = "inner"
		case p.matchKeyword("CROSS"):
			p.expectKeyword("JOIN")
			j = "cross"
		case p.matchKeyword("LEFT"):
			j = "left"
			if p.matchKeyword("SEMI") {
				j = "semi"
			} else if p.matchKeyword("ANTI") {
				j = "anti"
			} else {
				p.matchKeyword("OUTER")
			}
			p.expectKeyword("JOIN")
		case p.matchKeyword("RIGHT"):
			p.matchKeyword("OUTER")
			p.expectKeyword("JOIN")
			j = "right"
		case p.matchKeyword("FULL"):
			p.matchKeyword("OUTER")
			p.expectKeyword("JOIN")
			j = "full"
		default:
			if natural {
				p.fail("expected JOIN after NATURAL")
			}
			return left
		}
		right := p.relationAtom()
		node := &relation{left: left, right: right, join: j, natural: natural}
		if !natural && j != "cross" {
			if p.matchKeyword("ON") {
				node.on = p.expr(1)
			} else if p.matchKeyword("USING") {
				node.using = p.identifierList()
			} else {
				p.fail("expected ON or USING")
			}
		}
		if right.generator != nil {
			if j != "cross" && j != "inner" && j != "left" {
				p.fail("unsupported lateral join")
			}
			right.generator.outer = j == "left"
			node.join = "lateral"
		}
		left = node
	}
}

func (p *parser) generator(name string) *generatorSpec {
	switch name {
	case "UNNEST", "EXPLODE", "POSEXPLODE", "INLINE":
	default:
		p.fail("unsupported generator %s", name)
	}
	g := &generatorSpec{name: name}
	p.expectSymbol("(")
	g.args = p.exprList()
	p.expectSymbol(")")
	if p.matchKeyword("WITH") {
		p.expectKeyword("ORDINALITY")
		g.ordinality = true
	}
	return g
}

func (p *parser) rangeSource() *relation {
	wrapped := p.matchKeyword("TABLE")
	if wrapped {
		p.expectSymbol("(")
	}
	changes := p.matchKeyword("TABLE_CHANGES")
	if !changes {
		p.expectKeyword("TABLE_APPENDS")
	}
	p.expectSymbol("(")
	r := &relation{name: p.path(), rangeSpec: &snapshotRangeSpec{changes: changes}}
	p.expectSymbol(",")
	r.rangeSpec.start = p.expr(1)
	p.expectSymbol(",")
	r.rangeSpec.end = p.expr(1)
	if changes && p.matchSymbol(",") {
		r.rangeSpec.computeUpdates = p.expr(1)
	}
	p.expectSymbol(")")
	if wrapped {
		p.expectSymbol(")")
	}
	return r
}

func (p *parser) relationAtom() *relation {
	r := &relation{}
	lateral := p.matchKeyword("LATERAL")
	switch {
	case p.matchSymbol("("):
		if p.peek().keyword("SELECT") || p.peek().keyword("WITH") || p.peek().keyword("VALUES") {
			r.subquery = p.query()
		} else {
			r = p.from()
		}
		p.expectSymbol(")")
	case p.matchKeyword("VALUES"):
		r.subquery = &query{body: p.valuesCore()}
	case (p.peek().keyword("TABLE_CHANGES") || p.peek().keyword("TABLE_APPENDS")) && p.look(1).symbol("("):
		r = p.rangeSource()
	case p.peek().keyword("TABLE") && p.look(1).symbol("(") && (p.look(2).keyword("TABLE_CHANGES") || p.look(2).keyword("TABLE_APPENDS")):
		r = p.rangeSource()
	case (p.peek().keyword("UNNEST") || p.peek().keyword("EXPLODE") || p.peek().keyword("POSEXPLODE") || p.peek().keyword("INLINE")) && p.look(1).symbol("("):
		r.generator = p.generator(strings.ToUpper(p.take().text))
	default:
		if lateral {
			p.fail("expected a lateral generator")
		}
		r.name = p.path()
		if p.matchKeyword("FOR") {
			var kind string
			switch {
			case p.matchKeyword("SYSTEM_VERSION"), p.matchKeyword("VERSION"):
				kind = "version"
			case p.matchKeyword("SYSTEM_TIME"), p.matchKeyword("TIMESTAMP"):
				kind = "timestamp"
			default:
				p.fail("expected SYSTEM_TIME or SYSTEM_VERSION")
			}
			p.expectKeyword("AS")
			p.expectKeyword("OF")
			r.snapshot = &snapshotSelector{kind: kind, value: p.expr(7)}
		} else if (p.peek().keyword("VERSION") || p.peek().keyword("TIMESTAMP")) && p.look(1).keyword("AS") {
			kind := strings.ToLower(p.take().text)
			p.expectKeyword("AS")
			p.expectKeyword("OF")
			r.snapshot = &snapshotSelector{kind: kind, value: p.expr(7)}
		}
	}
	if lateral && r.generator == nil {
		p.fail("expected a lateral generator")
	}
	r.alias = p.optionalAlias()
	if r.alias != "" && p.peek().symbol("(") {
		r.columns = p.identifierList()
	}
	return r
}

func (p *parser) sortItems() []sortItem {
	var items []sortItem
	for {
		x := sortItem{expr: p.expr(1)}
		if p.matchKeyword("DESC") {
			x.desc = true
		} else {
			p.matchKeyword("ASC")
		}
		if p.matchKeyword("NULLS") {
			b := false
			if p.matchKeyword("FIRST") {
				b = true
			} else {
				p.expectKeyword("LAST")
			}
			x.nullsFirst = &b
		}
		items = append(items, x)
		if !p.matchSymbol(",") {
			break
		}
	}
	return items
}

func binaryPrecedence(t token) int {
	switch {
	case t.keyword("OR"):
		return 1
	case t.keyword("AND"):
		return 2
	case t.keyword("IS"), t.keyword("IN"), t.keyword("BETWEEN"), t.keyword("LIKE"), t.keyword("ILIKE"), t.keyword("RLIKE"), t.keyword("REGEXP"), t.keyword("NOT"),
		t.symbol("="), t.symbol("!="), t.symbol("<>"), t.symbol("<"), t.symbol("<="), t.symbol(">"), t.symbol(">="), t.symbol("<=>"):
		return 3
	case t.symbol("||"):
		return 4
	case t.symbol("+"), t.symbol("-"):
		return 5
	case t.symbol("*"), t.symbol("/"), t.symbol("%"), t.keyword("DIV"):
		return 6
	}
	return 0
}

func (p *parser) expr(min int) *expression {
	p.enter()
	defer p.leave()
	x := p.primary()
	for steps := 0; ; steps++ {
		if steps > 512 {
			p.fail("expression chain exceeds 512 levels")
		}
		if p.matchSymbol("[") {
			idx := p.expr(1)
			p.expectSymbol("]")
			x = &expression{kind: "index", args: []*expression{x, idx}}
			continue
		}
		if p.matchSymbol("::") {
			x = &expression{kind: "cast", args: []*expression{x}, typ: p.dataType()}
			continue
		}
		if p.matchKeyword("FILTER") {
			p.expectSymbol("(")
			p.expectKeyword("WHERE")
			x.filter = p.expr(1)
			p.expectSymbol(")")
			continue
		}
		if (p.peek().keyword("IGNORE") || p.peek().keyword("RESPECT")) && p.look(1).keyword("NULLS") {
			x.ignoreNulls = p.take().keyword("IGNORE")
			p.take()
			continue
		}
		if p.matchKeyword("OVER") {
			x.window = p.window()
			continue
		}
		prec := binaryPrecedence(p.peek())
		if prec < min || prec == 0 {
			break
		}
		t := p.take()
		op := strings.ToUpper(t.text)
		if op == "NOT" {
			if !p.peek().keyword("IN") && !p.peek().keyword("BETWEEN") && !p.peek().keyword("LIKE") && !p.peek().keyword("ILIKE") && !p.peek().keyword("RLIKE") && !p.peek().keyword("REGEXP") {
				p.fail("expected IN, BETWEEN or LIKE after NOT")
			}
			op = "NOT " + strings.ToUpper(p.take().text)
		}
		switch op {
		case "IS":
			neg := p.matchKeyword("NOT")
			if p.matchKeyword("DISTINCT") {
				p.expectKeyword("FROM")
				name := "IS DISTINCT FROM"
				if neg {
					name = "IS NOT DISTINCT FROM"
				}
				x = &expression{kind: "binary", name: name, args: []*expression{x, p.expr(4)}}
			} else {
				t := p.take()
				if !t.keyword("NULL") && !t.keyword("TRUE") && !t.keyword("FALSE") && !t.keyword("UNKNOWN") {
					p.fail("expected NULL, TRUE, FALSE or DISTINCT")
				}
				name := "IS " + strings.ToUpper(t.text)
				if neg {
					name = "IS NOT " + strings.ToUpper(t.text)
				}
				x = &expression{kind: "test", name: name, args: []*expression{x}}
			}
		case "IN", "NOT IN":
			p.expectSymbol("(")
			y := &expression{kind: "in", name: op, args: []*expression{x}}
			if p.peek().keyword("SELECT") || p.peek().keyword("WITH") || p.peek().keyword("VALUES") {
				y.query = p.query()
			} else if !p.peek().symbol(")") {
				y.args = append(y.args, p.exprList()...)
			}
			p.expectSymbol(")")
			x = y
		case "BETWEEN", "NOT BETWEEN":
			lo := p.expr(4)
			p.expectKeyword("AND")
			hi := p.expr(4)
			x = &expression{kind: "between", name: op, args: []*expression{x, lo, hi}}
		default:
			y := &expression{kind: "binary", name: op, args: []*expression{x, p.expr(prec + 1)}}
			if strings.HasSuffix(op, "LIKE") && p.matchKeyword("ESCAPE") {
				y.args = append(y.args, p.expr(4))
			}
			x = y
		}
	}
	return x
}

func (p *parser) primary() *expression {
	t := p.take()
	switch t.kind {
	case tokenString:
		var value strings.Builder
		value.WriteString(t.text)
		for p.peek().kind == tokenString {
			value.WriteString(p.take().text)
		}
		return &expression{kind: "literal", value: value.String(), typ: Type{Kind: StringKind}}
	case tokenNumber:
		return p.numericLiteral(t)
	case tokenParameter:
		i, _ := strconv.Atoi(t.text)
		return &expression{kind: "parameter", value: i}
	case tokenSymbol:
		switch t.text {
		case "*":
			return &expression{kind: "star"}
		case "+", "-":
			if t.text == "-" && p.peek().kind == tokenNumber {
				n := strings.ToUpper(p.peek().text)
				switch n {
				case "2147483648":
					p.take()
					return &expression{kind: "literal", value: int64(-2147483648), typ: Type{Kind: IntKind}}
				case "9223372036854775808", "9223372036854775808L":
					p.take()
					return &expression{kind: "literal", value: int64(-9223372036854775807 - 1), typ: Type{Kind: LongKind}}
				}
			}
			return &expression{kind: "unary", name: t.text, args: []*expression{p.expr(7)}}
		case "(":
			if p.peek().keyword("SELECT") || p.peek().keyword("WITH") || p.peek().keyword("VALUES") {
				q := p.query()
				p.expectSymbol(")")
				return &expression{kind: "subquery", query: q}
			}
			x := p.expr(1)
			p.expectSymbol(")")
			return x
		}
	case tokenWord, tokenIdentifier:
		if t.kind == tokenWord {
			switch strings.ToUpper(t.text) {
			case "NULL":
				return &expression{kind: "literal", typ: Type{Kind: NullKind}}
			case "TRUE", "FALSE":
				return &expression{kind: "literal", value: t.keyword("TRUE"), typ: Type{Kind: BooleanKind}}
			case "NOT":
				return &expression{kind: "unary", name: "NOT", args: []*expression{p.expr(3)}}
			case "EXISTS":
				p.expectSymbol("(")
				q := p.query()
				p.expectSymbol(")")
				return &expression{kind: "exists", query: q}
			case "CASE":
				return p.caseExpr()
			case "INTERVAL":
				if p.peek().kind == tokenString || p.peek().kind == tokenNumber ||
					(p.peek().symbol("+") || p.peek().symbol("-")) && (p.look(1).kind == tokenString || p.look(1).kind == tokenNumber) {
					return p.intervalLiteral()
				}
			case "EXTRACT":
				p.expectSymbol("(")
				field := p.identifier()
				p.expectKeyword("FROM")
				source := p.expr(1)
				p.expectSymbol(")")
				return &expression{kind: "call", name: "DATE_PART", args: []*expression{
					{kind: "literal", value: field, typ: Type{Kind: StringKind}}, source,
				}}
			case "CAST", "TRY_CAST":
				p.expectSymbol("(")
				x := p.expr(1)
				p.expectKeyword("AS")
				typ := p.dataType()
				p.expectSymbol(")")
				return &expression{kind: "cast", name: strings.ToUpper(t.text), args: []*expression{x}, typ: typ}
			case "DATE", "TIMESTAMP", "TIMESTAMP_NTZ", "TIMESTAMP_LTZ":
				if p.peek().kind == tokenString {
					s := p.take().text
					typ := Type{Kind: TimestampTZKind}
					if t.keyword("DATE") {
						typ.Kind = DateKind
					} else if t.keyword("TIMESTAMP_NTZ") {
						typ.Kind = TimestampKind
					}
					return &expression{kind: "cast", name: "CAST", args: []*expression{{kind: "literal", value: s, typ: Type{Kind: StringKind}}}, typ: typ}
				}
			}
		}
		path := []string{t.text}
		for p.matchSymbol(".") {
			if p.matchSymbol("*") {
				return &expression{kind: "star", path: path}
			}
			path = append(path, p.identifier())
		}
		if p.matchSymbol("(") {
			x := &expression{kind: "call", name: strings.ToUpper(strings.Join(path, "."))}
			x.distinct = p.matchKeyword("DISTINCT")
			if x.name == "POSITION" && !p.peek().symbol(")") {
				x.args = append(x.args, p.expr(4))
				if p.matchKeyword("IN") || p.matchSymbol(",") {
					x.args = append(x.args, p.expr(1))
				}
				p.expectSymbol(")")
				return x
			}
			if (x.name == "SUBSTRING" || x.name == "SUBSTR") && !p.peek().symbol(")") {
				x.args = append(x.args, p.expr(1))
				if p.matchKeyword("FROM") {
					x.args = append(x.args, p.expr(1))
					if p.matchKeyword("FOR") {
						x.args = append(x.args, p.expr(1))
					}
				} else if p.matchSymbol(",") {
					x.args = append(x.args, p.exprList()...)
				}
				p.expectSymbol(")")
				return x
			}
			if !p.matchSymbol(")") {
				x.args = p.exprList()
				p.expectSymbol(")")
			}
			return x
		}
		if t.kind == tokenWord && len(path) == 1 && (t.keyword("CURRENT_DATE") || t.keyword("CURRENT_TIMESTAMP")) {
			return &expression{kind: "current", name: strings.ToUpper(t.text)}
		}
		if t.kind == tokenWord && len(path) == 1 && (t.keyword("CURRENT_CATALOG") || t.keyword("CURRENT_DATABASE") || t.keyword("CURRENT_SCHEMA")) {
			return &expression{kind: "call", name: strings.ToUpper(t.text)}
		}
		return &expression{kind: "column", path: path}
	}
	panic(parseFailure{syntaxAt(p.sql, t.pos, fmt.Sprintf("expected expression, got %q", t.text))})
}

func (p *parser) numericLiteral(t token) *expression {
	s, suffix := t.text, ""
	upper := strings.ToUpper(s)
	for _, candidate := range []string{"BD", "L", "F", "D"} {
		if strings.HasSuffix(upper, candidate) {
			suffix, s = candidate, s[:len(s)-len(candidate)]
			break
		}
	}
	if suffix == "F" || suffix == "D" || suffix == "" && strings.ContainsAny(s, "eE") {
		bits, kind := 64, DoubleKind
		if suffix == "F" {
			bits, kind = 32, FloatKind
		}
		n, err := strconv.ParseFloat(s, bits)
		if err != nil {
			p.fail("floating point literal out of range")
		}
		return &expression{kind: "literal", value: n, typ: Type{Kind: kind}}
	}
	if suffix == "BD" || suffix == "" && strings.Contains(s, ".") {
		exponent := 0
		if at := strings.IndexAny(s, "eE"); at >= 0 {
			var err error
			exponent, err = strconv.Atoi(s[at+1:])
			if err != nil || exponent < -38 || exponent > 38 {
				p.fail("decimal exponent out of range")
			}
			s = s[:at]
		}
		d, err := ParseDecimal(s)
		if err != nil {
			panic(parseFailure{err})
		}
		scale := d.scale - exponent
		if scale < 0 {
			n := d.Unscaled()
			if n.Sign() != 0 && decimalDigits(n)-scale > 38 {
				p.fail("decimal precision exceeds 38")
			}
			n.Mul(n, pow10(-scale))
			d = decimalFrom(n, 0)
		} else {
			if scale > 38 {
				p.fail("decimal scale exceeds 38")
			}
			d.scale = scale
		}
		return &expression{kind: "literal", value: d, typ: valueType(d)}
	}
	if strings.ContainsAny(s, ".eE") {
		p.fail("invalid integer literal")
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		if suffix == "" {
			d, decimalErr := ParseDecimal(s)
			if decimalErr == nil {
				return &expression{kind: "literal", value: d, typ: valueType(d)}
			}
		}
		p.fail("integer literal out of range")
	}
	kind := IntKind
	if suffix == "L" || n > 2147483647 {
		kind = LongKind
	}
	return &expression{kind: "literal", value: n, typ: Type{Kind: kind}}
}

func (p *parser) intervalLiteral() *expression {
	sign := 1
	if p.matchSymbol("-") {
		sign = -1
	} else {
		p.matchSymbol("+")
	}
	t := p.take()
	if t.kind != tokenNumber && t.kind != tokenString {
		p.fail("expected interval value")
	}
	partsInString := strings.Fields(t.text)
	hasUnit := false
	if len(partsInString) > 1 {
		_, hasUnit = intervalUnitQualifier(partsInString[1])
	}
	if t.kind == tokenString && hasUnit {
		parts := partsInString
		if sign < 0 {
			parts[0] = negateIntervalText(parts[0])
		}
		v, err := intervalFromUnits(parts)
		if err != nil {
			panic(parseFailure{err})
		}
		return &expression{kind: "literal", value: v, typ: valueType(v)}
	}
	if t.kind == tokenString && p.peek().kind == tokenWord {
		if q, ok := intervalUnitQualifier(p.peek().text); ok {
			unit := strings.TrimSuffix(strings.ToLower(p.take().text), "s")
			if p.matchKeyword("TO") {
				q += " to " + strings.ToLower(p.identifier())
			}
			if unit == "year" || unit == "month" || unit == "day" || unit == "hour" || unit == "minute" || unit == "second" {
				if _, _, ok := intervalRange(q); !ok {
					p.fail("invalid interval qualifier %s", q)
				}
				v, err := parseQualifiedInterval(t.text, q, sign)
				if err != nil {
					panic(parseFailure{err})
				}
				// A quoted value followed by another unit value uses multi-unit syntax.
				if !p.intervalPairAhead() {
					return &expression{kind: "literal", value: v, typ: valueType(v)}
				}
				parts := []string{t.text, unit}
				if sign < 0 {
					parts[0] = negateIntervalText(parts[0])
				}
				parts = p.intervalPairs(parts)
				v, err = intervalFromUnits(parts)
				if err != nil {
					panic(parseFailure{err})
				}
				return &expression{kind: "literal", value: v, typ: valueType(v)}
			}
			parts := []string{t.text, unit}
			if sign < 0 {
				parts[0] = negateIntervalText(parts[0])
			}
			parts = p.intervalPairs(parts)
			v, err := intervalFromUnits(parts)
			if err != nil {
				panic(parseFailure{err})
			}
			return &expression{kind: "literal", value: v, typ: valueType(v)}
		}
	}
	if p.peek().kind != tokenWord {
		p.fail("expected interval unit")
	}
	value := t.text
	if sign < 0 {
		value = negateIntervalText(value)
	}
	parts := []string{value, p.take().text}
	parts = p.intervalPairs(parts)
	v, err := intervalFromUnits(parts)
	if err != nil {
		panic(parseFailure{err})
	}
	return &expression{kind: "literal", value: v, typ: valueType(v)}
}

func negateIntervalText(s string) string {
	if strings.HasPrefix(s, "-") {
		return s[1:]
	}
	return "-" + strings.TrimPrefix(s, "+")
}

func (p *parser) intervalPairAhead() bool {
	i := 0
	if p.look(i).symbol("+") || p.look(i).symbol("-") {
		i++
	}
	if p.look(i).kind != tokenNumber && p.look(i).kind != tokenString {
		return false
	}
	_, ok := intervalUnitQualifier(p.look(i + 1).text)
	return p.look(i+1).kind == tokenWord && ok
}

func (p *parser) intervalPairs(parts []string) []string {
	for p.intervalPairAhead() {
		sign := 1
		if p.matchSymbol("-") {
			sign = -1
		} else {
			p.matchSymbol("+")
		}
		value := p.take().text
		if sign < 0 {
			value = negateIntervalText(value)
		}
		parts = append(parts, value, p.take().text)
	}
	return parts
}

func (p *parser) caseExpr() *expression {
	x := &expression{kind: "case", name: "searched"}
	if !p.peek().keyword("WHEN") {
		x.name = "simple"
		x.args = append(x.args, p.expr(1))
	}
	count := 0
	for p.matchKeyword("WHEN") {
		cond := p.expr(1)
		p.expectKeyword("THEN")
		value := p.expr(1)
		x.args = append(x.args, cond, value)
		count++
	}
	if count == 0 {
		p.fail("CASE requires WHEN")
	}
	if p.matchKeyword("ELSE") {
		x.args = append(x.args, p.expr(1))
	} else {
		x.args = append(x.args, &expression{kind: "literal", typ: Type{Kind: NullKind}})
	}
	p.expectKeyword("END")
	return x
}

func (p *parser) window() *windowSpec {
	p.expectSymbol("(")
	w := &windowSpec{}
	if p.matchKeyword("PARTITION") {
		p.expectKeyword("BY")
		w.partition = p.exprList()
	}
	if p.matchKeyword("ORDER") {
		p.expectKeyword("BY")
		w.order = p.sortItems()
	}
	if p.peek().keyword("ROWS") || p.peek().keyword("RANGE") {
		f := &windowFrame{unit: strings.ToUpper(p.take().text)}
		if p.matchKeyword("BETWEEN") {
			f.start = p.frameBound()
			p.expectKeyword("AND")
			f.end = p.frameBound()
		} else {
			f.start = p.frameBound()
			f.end = frameBound{kind: "CURRENT ROW"}
		}
		w.frame = f
	}
	p.expectSymbol(")")
	return w
}

func (p *parser) frameBound() frameBound {
	if p.matchKeyword("CURRENT") {
		p.expectKeyword("ROW")
		return frameBound{kind: "CURRENT ROW"}
	}
	if p.matchKeyword("UNBOUNDED") {
		if p.matchKeyword("PRECEDING") {
			return frameBound{kind: "UNBOUNDED PRECEDING"}
		}
		p.expectKeyword("FOLLOWING")
		return frameBound{kind: "UNBOUNDED FOLLOWING"}
	}
	n := p.expr(7)
	if p.matchKeyword("PRECEDING") {
		return frameBound{kind: "PRECEDING", offset: n}
	}
	p.expectKeyword("FOLLOWING")
	return frameBound{kind: "FOLLOWING", offset: n}
}

func (p *parser) dataType() Type {
	p.enter()
	defer p.leave()
	t := strings.ToUpper(p.identifier())
	k := map[string]Kind{
		"BOOLEAN": BooleanKind, "BOOL": BooleanKind, "TINYINT": IntKind, "BYTE": IntKind,
		"SMALLINT": IntKind, "SHORT": IntKind, "INT": IntKind, "INTEGER": IntKind,
		"BIGINT": LongKind, "LONG": LongKind, "FLOAT": FloatKind, "REAL": FloatKind,
		"DOUBLE": DoubleKind, "STRING": StringKind, "BINARY": BinaryKind, "DATE": DateKind,
		"TIME": TimeKind, "TIMESTAMP": TimestampTZKind, "TIMESTAMP_LTZ": TimestampTZKind,
		"TIMESTAMP_NTZ": TimestampKind, "TIMESTAMP_NS": TimestampNSKind,
		"UUID": UUIDKind, "VARIANT": VariantKind, "VOID": NullKind,
	}[t]
	switch t {
	case "FIXED":
		p.expectSymbol("(")
		length := p.positiveInt()
		p.expectSymbol(")")
		if length < 1 {
			p.fail("fixed length must be positive")
		}
		return Type{Kind: BinaryKind, Length: length}
	case "GEOMETRY", "GEOGRAPHY":
		kind := GeometryKind
		if t == "GEOGRAPHY" {
			kind = GeographyKind
		}
		crs, algorithm := "", ""
		if p.matchSymbol("(") {
			readParameter := func() string {
				v := p.take()
				if v.kind != tokenString || strings.TrimSpace(v.text) == "" {
					p.fail("expected a nonempty spatial type parameter")
				}
				return v.text
			}
			crs = readParameter()
			if kind == GeographyKind && p.matchSymbol(",") {
				algorithm = readParameter()
			}
			p.expectSymbol(")")
		}
		typ := spatialType(kind, crs, algorithm)
		if _, err := icebergFieldType(typ, new(int)); err != nil {
			p.fail("invalid spatial type parameter")
		}
		return typ
	case "INTERVAL":
		q := strings.ToLower(p.identifier())
		if p.matchKeyword("TO") {
			q += " to " + strings.ToLower(p.identifier())
		}
		if _, _, ok := intervalRange(q); !ok {
			p.fail("invalid interval qualifier %s", q)
		}
		return Type{Kind: IntervalKind, Interval: q}
	case "DECIMAL", "DEC", "NUMERIC":
		precision, scale := 10, 0
		if p.matchSymbol("(") {
			precision = p.positiveInt()
			if p.matchSymbol(",") {
				scale = p.positiveInt()
			}
			p.expectSymbol(")")
		}
		if precision < 1 || precision > 38 || scale < 0 || scale > precision {
			p.fail("invalid decimal precision or scale")
		}
		return Type{Kind: DecimalKind, Precision: precision, Scale: scale}
	case "CHAR", "VARCHAR":
		p.expectSymbol("(")
		p.positiveInt()
		p.expectSymbol(")")
		return Type{Kind: StringKind}
	case "ARRAY":
		p.expectSymbol("<")
		elem := p.dataType()
		p.expectSymbol(">")
		return Type{Kind: ArrayKind, Element: &elem}
	case "MAP":
		p.expectSymbol("<")
		key := p.dataType()
		p.expectSymbol(",")
		value := p.dataType()
		p.expectSymbol(">")
		return Type{Kind: MapKind, Key: &key, Value: &value}
	case "STRUCT":
		p.expectSymbol("<")
		var fields []Column
		if !p.matchSymbol(">") {
			for {
				name := p.identifier()
				p.expectSymbol(":")
				typ := p.dataType()
				fields = append(fields, Column{Name: name, Type: typ, Nullable: true})
				if !p.matchSymbol(",") {
					break
				}
			}
			p.expectSymbol(">")
		}
		return Type{Kind: StructKind, Fields: fields}
	}
	if k == "" {
		p.fail("unknown data type %s", t)
	}
	return Type{Kind: k}
}

func (p *parser) positiveInt() int {
	t := p.take()
	if t.kind != tokenNumber {
		p.fail("expected integer")
	}
	n, err := strconv.Atoi(t.text)
	if err != nil || n < 0 {
		p.fail("invalid integer")
	}
	return n
}

func (p *parser) insert() *insertStatement {
	s := &insertStatement{}
	if p.matchKeyword("OVERWRITE") {
		s.overwrite = true
	} else {
		p.expectKeyword("INTO")
	}
	p.matchKeyword("TABLE")
	s.target = p.path()
	if p.peek().symbol("(") {
		s.columns = p.identifierList()
	}
	if p.matchKeyword("DEFAULT") {
		p.expectKeyword("VALUES")
		return s
	}
	s.source = p.query()
	return s
}

func (p *parser) target() *relation {
	r := &relation{name: p.path()}
	r.alias = p.optionalAlias()
	return r
}
func (p *parser) assignments() []assignment {
	var out []assignment
	for {
		c := p.path()
		p.expectSymbol("=")
		out = append(out, assignment{column: c, value: p.expr(1)})
		if !p.matchSymbol(",") {
			break
		}
	}
	return out
}
func (p *parser) update() *updateStatement {
	s := &updateStatement{target: p.target()}
	p.expectKeyword("SET")
	s.assignments = p.assignments()
	if p.matchKeyword("WHERE") {
		s.where = p.expr(1)
	}
	return s
}
func (p *parser) delete() *deleteStatement {
	p.expectKeyword("FROM")
	s := &deleteStatement{target: p.target()}
	if p.matchKeyword("WHERE") {
		s.where = p.expr(1)
	}
	return s
}

func (p *parser) merge() *mergeStatement {
	p.expectKeyword("INTO")
	s := &mergeStatement{target: p.target()}
	p.expectKeyword("USING")
	s.source = p.relationAtom()
	p.expectKeyword("ON")
	s.on = p.expr(1)
	for p.matchKeyword("WHEN") {
		a := mergeAction{}
		if p.matchKeyword("MATCHED") {
			a.match = "matched"
		} else {
			p.expectKeyword("NOT")
			p.expectKeyword("MATCHED")
			a.match = "target"
			if p.matchKeyword("BY") {
				if p.matchKeyword("SOURCE") {
					a.match = "source"
				} else {
					p.expectKeyword("TARGET")
				}
			}
		}
		if p.matchKeyword("AND") {
			a.condition = p.expr(1)
		}
		p.expectKeyword("THEN")
		switch {
		case p.matchKeyword("DELETE"):
			a.action = "delete"
		case p.matchKeyword("UPDATE"):
			a.action = "update"
			p.expectKeyword("SET")
			if p.matchSymbol("*") {
				a.star = true
			} else {
				a.assignments = p.assignments()
			}
		case p.matchKeyword("INSERT"):
			a.action = "insert"
			if p.matchSymbol("*") {
				a.star = true
			} else {
				if p.peek().symbol("(") {
					a.columns = p.identifierList()
				}
				p.expectKeyword("VALUES")
				p.expectSymbol("(")
				a.values = p.exprList()
				p.expectSymbol(")")
			}
		default:
			p.fail("expected MERGE action")
		}
		s.actions = append(s.actions, a)
	}
	if len(s.actions) == 0 {
		p.fail("MERGE requires a WHEN clause")
	}
	return s
}
