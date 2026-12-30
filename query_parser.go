package icebergsql

import (
	"strconv"
	"strings"
)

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
