package icebergsql

import (
	"fmt"
	"strconv"
	"strings"
)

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
