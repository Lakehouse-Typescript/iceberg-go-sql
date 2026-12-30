package icebergsql

import (
	"strings"
)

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
