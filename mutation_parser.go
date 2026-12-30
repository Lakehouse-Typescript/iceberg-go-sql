package icebergsql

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
