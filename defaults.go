package icebergsql

import (
	"time"

	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/iceberg-go"
	"github.com/google/uuid"
)

func (p *planner) constantDefault(x *expression, e *execution) (any, error) {
	var constant func(*expression) bool
	constant = func(x *expression) bool {
		if x == nil {
			return false
		}
		switch x.kind {
		case "literal", "parameter":
			return true
		case "unary", "binary", "cast":
			for _, arg := range x.args {
				if !constant(arg) {
					return false
				}
			}
			return true
		}
		return false
	}
	if !constant(x) {
		return nil, failure(InvalidArgument, "column default must be a constant expression")
	}
	b, err := p.bind(x, bindContext{})
	if err != nil {
		return nil, err
	}
	return b.eval(e, nil)
}

func isDefaultExpression(x *expression) bool {
	return x != nil && x.kind == "column" && len(x.path) == 1 && equalName(x.path[0], "DEFAULT")
}

func defaultExpression(col Column) *expression {
	var v any
	if col.HasDefault {
		v = copyValue(col.Default)
	}
	return &expression{kind: "literal", typ: col.Type, value: v}
}

func insertDefaults(q *query, cols []Column, names []string) (*query, error) {
	if q == nil {
		width := len(cols)
		if names != nil {
			width = len(names)
		}
		indices, err := targetColumns(cols, names, width)
		if err != nil {
			return nil, err
		}
		row := make([]*expression, width)
		for i, index := range indices {
			row[i] = defaultExpression(cols[index])
		}
		return &query{body: &valuesCore{rows: [][]*expression{row}}}, nil
	}
	values, ok := q.body.(*valuesCore)
	if !ok || len(values.rows) == 0 {
		return q, nil
	}
	indices, err := targetColumns(cols, names, len(values.rows[0]))
	if err != nil {
		return nil, err
	}
	rows := make([][]*expression, len(values.rows))
	for i, row := range values.rows {
		if len(row) != len(indices) {
			return nil, failure(InvalidArgument, "VALUES rows have different widths")
		}
		rows[i] = append([]*expression(nil), row...)
		for j, x := range row {
			if isDefaultExpression(x) {
				rows[i][j] = defaultExpression(cols[indices[j]])
			}
		}
	}
	copy := *q
	copy.body = &valuesCore{rows: rows}
	return &copy, nil
}

// The declared field type carries precision and time-zone information that
// some Iceberg literals do not retain.
type fieldDefaultLiteral struct {
	iceberg.Literal
	typ   iceberg.Type
	value any
}

func (l fieldDefaultLiteral) Type() iceberg.Type { return l.typ }
func (l fieldDefaultLiteral) Any() any           { return l.value }

func icebergDefault(v any, typ Type, target iceberg.Type) (iceberg.Literal, error) {
	if v == nil {
		return nil, nil
	}
	v, err := castValue(v, typ)
	if err != nil {
		return nil, err
	}
	var lit iceberg.Literal
	var stored any
	switch x := v.(type) {
	case bool:
		lit = iceberg.NewLiteral(x)
	case int64:
		if typ.Kind == IntKind {
			lit = iceberg.NewLiteral(int32(x))
		} else {
			lit = iceberg.NewLiteral(x)
		}
	case float64:
		if typ.Kind == FloatKind {
			lit = iceberg.NewLiteral(float32(x))
		} else {
			lit = iceberg.NewLiteral(x)
		}
	case string:
		if typ.Kind == UUIDKind {
			id, err := uuid.Parse(x)
			if err != nil {
				return nil, failure(InvalidCast, "invalid UUID default")
			}
			lit = iceberg.NewLiteral(id)
		} else {
			lit = iceberg.NewLiteral(x)
		}
	case []byte:
		lit = iceberg.NewLiteral(x)
		if typ.Length > 0 {
			lit, err = lit.To(target)
			if err != nil {
				return nil, err
			}
		}
	case Date:
		lit = iceberg.NewLiteral(iceberg.Date(x))
		stored = x.String()
	case Time:
		lit = iceberg.NewLiteral(iceberg.Time(x))
		stored = time.UnixMicro(int64(x)).UTC().Format("15:04:05.000000")
	case Timestamp:
		lit = iceberg.NewLiteral(iceberg.Timestamp(x))
	case TimestampTZ:
		lit = iceberg.NewLiteral(iceberg.Timestamp(x))
	case TimestampNS:
		lit = iceberg.NewLiteral(iceberg.TimestampNano(x))
	case TimestampTZNS:
		lit = iceberg.NewLiteral(iceberg.TimestampNano(x))
	case Decimal:
		lit = iceberg.NewLiteral(iceberg.Decimal{Val: decimal128.FromBigInt(x.Unscaled()), Scale: x.Scale()})
		stored = x.String()
	default:
		return nil, failure(Unsupported, "Iceberg defaults for %s are unsupported", typ)
	}
	if isTimestamp(typ.Kind) {
		t, err := temporalTime(v)
		if err != nil {
			return nil, err
		}
		layout := "2006-01-02T15:04:05.000000"
		if typ.Kind == TimestampNSKind || typ.Kind == TimestampTZNSKind {
			layout = "2006-01-02T15:04:05.000000000"
		}
		if typ.Kind == TimestampTZKind || typ.Kind == TimestampTZNSKind {
			layout += "-07:00"
		}
		stored = t.UTC().Format(layout)
	}
	if stored == nil {
		stored = lit.Any()
	}
	return fieldDefaultLiteral{Literal: lit, typ: target, value: stored}, nil
}
