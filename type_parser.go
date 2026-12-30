package icebergsql

import (
	"strconv"
	"strings"
)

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
