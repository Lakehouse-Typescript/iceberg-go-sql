package icebergsql

import (
	"fmt"
	"strconv"
	"strings"
)

// expressionKey identifies equivalent syntax for grouping and ordering.
func expressionKey(x *expression) string {
	if x == nil {
		return ""
	}
	var b strings.Builder
	b.WriteString(x.kind)
	b.WriteByte(':')
	b.WriteString(strings.ToUpper(x.name))
	b.WriteByte(':')
	for _, s := range x.path {
		b.WriteString(strconv.Quote(strings.ToLower(s)))
		b.WriteByte('.')
	}
	if x.value != nil {
		fmt.Fprintf(&b, "%T:%v", x.value, x.value)
	}
	if x.kind == "cast" {
		b.WriteString(x.typ.String())
	}
	if x.distinct {
		b.WriteString(":distinct")
	}
	for _, a := range x.args {
		b.WriteByte('(')
		b.WriteString(expressionKey(a))
		b.WriteByte(')')
	}
	if x.filter != nil {
		b.WriteString("filter(")
		b.WriteString(expressionKey(x.filter))
		b.WriteByte(')')
	}
	return b.String()
}
