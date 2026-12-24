package icebergsql

import (
	"math"
	"strings"
)

func (p *parser) create() *ddlStatement {
	s := &ddlStatement{}
	if p.peek().keyword("OR") || p.peek().keyword("TEMPORARY") || p.peek().keyword("TEMP") || p.peek().keyword("VIEW") {
		if p.matchKeyword("OR") {
			p.expectKeyword("REPLACE")
			s.viewReplace = true
		}
		s.viewTemporary = p.matchKeyword("TEMPORARY") || p.matchKeyword("TEMP")
		p.expectKeyword("VIEW")
		s.action = "create-view"
		s.ifNotExists = p.ifNotExists()
		if s.ifNotExists && (s.viewReplace || s.viewTemporary) {
			p.fail("IF NOT EXISTS cannot be combined with REPLACE or TEMPORARY")
		}
		s.name = p.path()
		if p.peek().symbol("(") {
			s.viewColumns = p.identifierList()
		}
		for {
			switch {
			case p.matchKeyword("COMMENT"):
				if p.peek().kind != tokenString {
					p.fail("expected view comment")
				}
				if s.properties == nil {
					s.properties = make(map[string]string)
				}
				s.properties["comment"] = p.take().text
			case p.matchKeyword("TBLPROPERTIES"):
				props := p.properties()
				if s.properties == nil {
					s.properties = make(map[string]string)
				}
				for k, v := range props {
					s.properties[k] = v
				}
			default:
				p.expectKeyword("AS")
				s.viewSQL, s.query = p.viewQuery()
				return s
			}
		}
	}
	if p.matchKeyword("NAMESPACE") || p.matchKeyword("SCHEMA") || p.matchKeyword("DATABASE") {
		s.action = "create-namespace"
		s.ifNotExists = p.ifNotExists()
		s.name = p.path()
		for {
			switch {
			case p.matchKeyword("COMMENT"), p.matchKeyword("LOCATION"):
				key := strings.ToLower(p.tokens[p.pos-1].text)
				if p.peek().kind != tokenString {
					p.fail("expected namespace %s string", key)
				}
				if s.properties == nil {
					s.properties = make(map[string]string)
				}
				s.properties[key] = p.take().text
			case p.matchKeyword("WITH"):
				if !p.matchKeyword("DBPROPERTIES") {
					p.expectKeyword("PROPERTIES")
				}
				props := p.properties()
				if s.properties == nil {
					s.properties = make(map[string]string)
				}
				for k, v := range props {
					s.properties[k] = v
				}
			default:
				return s
			}
		}
	}
	p.expectKeyword("TABLE")
	s.action = "create-table"
	s.ifNotExists = p.ifNotExists()
	s.name = p.path()
	if p.matchSymbol("(") {
		for {
			c := Column{Name: p.identifier()}
			c.Type = p.dataType()
			c.Nullable = true
			for {
				if p.matchKeyword("NOT") {
					p.expectKeyword("NULL")
					c.Nullable = false
				} else if p.matchKeyword("DEFAULT") {
					if s.defaults == nil {
						s.defaults = make(map[int]*expression)
					}
					if s.defaults[len(s.columns)] != nil {
						p.fail("duplicate column default")
					}
					s.defaults[len(s.columns)] = p.expr(4)
				} else {
					break
				}
			}
			s.columns = append(s.columns, c)
			if !p.matchSymbol(",") {
				break
			}
		}
		p.expectSymbol(")")
	}
	for {
		switch {
		case p.matchKeyword("USING"):
			p.expectKeyword("ICEBERG")
		case p.matchKeyword("LOCATION"):
			if p.peek().kind != tokenString {
				p.fail("expected location string")
			}
			s.location = p.take().text
		case p.matchKeyword("TBLPROPERTIES"):
			s.properties = p.properties()
		case p.matchKeyword("PARTITIONED"):
			p.expectKeyword("BY")
			p.expectSymbol("(")
			for {
				s.partitions = append(s.partitions, p.partitionField(false))
				if !p.matchSymbol(",") {
					break
				}
			}
			p.expectSymbol(")")
		default:
			if p.matchKeyword("AS") {
				s.query = p.query()
			}
			return s
		}
	}
}

func (p *parser) viewQuery() (string, *query) {
	start := p.pos
	q := p.query()
	for _, t := range p.tokens[start:p.pos] {
		if t.kind == tokenParameter {
			p.fail("view definitions cannot contain parameters")
		}
	}
	return p.sql[p.tokens[start].pos:p.tokens[p.pos-1].end], q
}

func (p *parser) partitionField(allowName bool) partitionField {
	name := strings.Join(p.path(), ".")
	f := partitionField{transform: "identity", source: name}
	if p.matchSymbol("(") {
		f.transform = strings.ToLower(name)
		if f.transform == "bucket" || f.transform == "truncate" {
			f.width = p.positiveInt()
			p.expectSymbol(",")
		}
		f.source = strings.Join(p.path(), ".")
		p.expectSymbol(")")
	}
	if allowName && p.matchKeyword("AS") {
		f.name = p.identifier()
	}
	return f
}

func (p *parser) fieldPaths() []string {
	paths := []string{strings.Join(p.path(), ".")}
	for p.matchSymbol(",") {
		paths = append(paths, strings.Join(p.path(), "."))
	}
	return paths
}

func (p *parser) ifNotExists() bool {
	if !p.matchKeyword("IF") {
		return false
	}
	p.expectKeyword("NOT")
	p.expectKeyword("EXISTS")
	return true
}
func (p *parser) ifExists() bool {
	if !p.matchKeyword("IF") {
		return false
	}
	p.expectKeyword("EXISTS")
	return true
}

func (p *parser) properties() map[string]string {
	p.expectSymbol("(")
	out := make(map[string]string)
	if p.matchSymbol(")") {
		return out
	}
	for {
		k := p.propertyKey()
		p.expectSymbol("=")
		v := p.take()
		if v.kind != tokenString && v.kind != tokenWord && v.kind != tokenNumber {
			p.fail("expected property value")
		}
		if _, exists := out[k]; exists {
			p.fail("duplicate property %s", k)
		}
		out[k] = v.text
		if !p.matchSymbol(",") {
			break
		}
	}
	p.expectSymbol(")")
	return out
}

func (p *parser) propertyKey() string {
	if p.peek().kind == tokenString {
		return p.take().text
	}
	return strings.Join(p.path(), ".")
}

func (p *parser) propertyKeys() []string {
	p.expectSymbol("(")
	keys := []string{p.propertyKey()}
	for p.matchSymbol(",") {
		keys = append(keys, p.propertyKey())
	}
	p.expectSymbol(")")
	return keys
}

func (p *parser) namespacePropertiesKeyword() {
	if !p.matchKeyword("DBPROPERTIES") {
		p.expectKeyword("PROPERTIES")
	}
}

func (p *parser) drop() *ddlStatement {
	s := &ddlStatement{}
	if p.matchKeyword("NAMESPACE") || p.matchKeyword("SCHEMA") || p.matchKeyword("DATABASE") {
		s.action = "drop-namespace"
	} else if p.matchKeyword("VIEW") {
		s.action = "drop-view"
	} else {
		p.expectKeyword("TABLE")
		s.action = "drop-table"
	}
	s.ifExists = p.ifExists()
	s.name = p.path()
	s.purge = p.matchKeyword("PURGE")
	return s
}

func (p *parser) alter() *ddlStatement {
	if p.matchKeyword("VIEW") {
		s := &ddlStatement{action: "alter-view", name: p.path()}
		if p.matchKeyword("SET") {
			p.expectKeyword("TBLPROPERTIES")
			s.properties = p.properties()
			return s
		}
		if p.matchKeyword("UNSET") {
			p.expectKeyword("TBLPROPERTIES")
			s.ifExists = p.ifExists()
			s.unsetProperties = p.propertyKeys()
			return s
		}
		p.expectKeyword("AS")
		s.viewSQL, s.query = p.viewQuery()
		return s
	}
	if p.matchKeyword("NAMESPACE") || p.matchKeyword("SCHEMA") || p.matchKeyword("DATABASE") {
		s := &ddlStatement{action: "alter-namespace", name: p.path()}
		if p.matchKeyword("SET") {
			p.namespacePropertiesKeyword()
			s.properties = p.properties()
		} else {
			p.expectKeyword("UNSET")
			p.namespacePropertiesKeyword()
			s.unsetProperties = p.propertyKeys()
		}
		return s
	}
	p.expectKeyword("TABLE")
	s := &ddlStatement{action: "alter-table", name: p.path()}
	switch {
	case p.matchKeyword("CREATE"):
		replace := false
		if p.matchKeyword("OR") {
			p.expectKeyword("REPLACE")
			replace = true
		}
		s.reference = p.referenceChange("create", replace)
	case p.matchKeyword("RENAME"):
		if p.matchKeyword("TO") {
			s.changes = append(s.changes, schemaChange{action: "rename-table", newName: strings.Join(p.path(), ".")})
		} else {
			p.expectKeyword("COLUMN")
			old := strings.Join(p.path(), ".")
			p.expectKeyword("TO")
			s.changes = append(s.changes, schemaChange{action: "rename", name: old, newName: p.identifier()})
		}
	case p.matchKeyword("ADD"):
		if p.matchKeyword("PARTITION") {
			p.expectKeyword("FIELD")
			f := p.partitionField(true)
			s.changes = append(s.changes, schemaChange{action: "add-partition", partition: &f})
		} else if p.matchKeyword("COLUMNS") {
			p.expectSymbol("(")
			for {
				name := strings.Join(p.path(), ".")
				typ := p.dataType()
				change := schemaChange{action: "add", name: name, typ: typ}
				if p.matchKeyword("DEFAULT") {
					change.defaultExpr = p.expr(4)
				}
				s.changes = append(s.changes, change)
				if !p.matchSymbol(",") {
					break
				}
			}
			p.expectSymbol(")")
		} else {
			p.matchKeyword("COLUMN")
			name := strings.Join(p.path(), ".")
			change := schemaChange{action: "add", name: name, typ: p.dataType()}
			if p.matchKeyword("DEFAULT") {
				change.defaultExpr = p.expr(4)
			}
			s.changes = append(s.changes, change)
		}
	case p.matchKeyword("DROP"):
		if p.peek().keyword("BRANCH") || p.peek().keyword("TAG") {
			s.reference = p.referenceChange("drop", false)
		} else if p.matchKeyword("PARTITION") {
			p.expectKeyword("FIELD")
			f := p.partitionField(false)
			s.changes = append(s.changes, schemaChange{action: "drop-partition", partition: &f})
		} else if p.matchKeyword("IDENTIFIER") {
			p.expectKeyword("FIELDS")
			s.changes = append(s.changes, schemaChange{action: "drop-identifiers", names: p.fieldPaths()})
		} else {
			p.expectKeyword("COLUMN")
			name := strings.Join(p.path(), ".")
			s.changes = append(s.changes, schemaChange{action: "drop", name: name})
		}
	case p.matchKeyword("REPLACE"):
		if p.peek().keyword("BRANCH") || p.peek().keyword("TAG") {
			s.reference = p.referenceChange("replace", false)
		} else {
			p.expectKeyword("PARTITION")
			p.expectKeyword("FIELD")
			name := p.identifier()
			p.expectKeyword("WITH")
			f := p.partitionField(true)
			s.changes = append(s.changes, schemaChange{action: "replace-partition", name: name, partition: &f})
		}
	case p.matchKeyword("ALTER"):
		p.expectKeyword("COLUMN")
		name := strings.Join(p.path(), ".")
		if p.matchKeyword("SET") {
			p.expectKeyword("DEFAULT")
			s.changes = append(s.changes, schemaChange{action: "set-default", name: name, defaultExpr: p.expr(4)})
		} else if p.matchKeyword("DROP") {
			p.expectKeyword("DEFAULT")
			s.changes = append(s.changes, schemaChange{action: "drop-default", name: name})
		} else {
			p.expectKeyword("TYPE")
			s.changes = append(s.changes, schemaChange{action: "type", name: name, typ: p.dataType()})
		}
	case p.matchKeyword("SET"):
		if p.matchKeyword("IDENTIFIER") {
			p.expectKeyword("FIELDS")
			s.changes = append(s.changes, schemaChange{action: "set-identifiers", names: p.fieldPaths()})
		} else if p.matchKeyword("LOCATION") {
			if p.peek().kind != tokenString {
				p.fail("expected location string")
			}
			s.changes = append(s.changes, schemaChange{action: "set-location", newName: p.take().text})
		} else {
			p.expectKeyword("TBLPROPERTIES")
			s.properties = p.properties()
		}
	case p.matchKeyword("WRITE"):
		s.changes = append(s.changes, p.writeOrder())
	case p.matchKeyword("UNSET"):
		p.expectKeyword("TBLPROPERTIES")
		p.ifExists()
		s.unsetProperties = p.propertyKeys()
	default:
		p.fail("expected table alteration")
	}
	return s
}

func (p *parser) writeOrder() schemaChange {
	change := schemaChange{action: "write-order"}
	distributed, ordered := false, false
	for {
		switch {
		case p.matchKeyword("DISTRIBUTED"):
			if distributed {
				p.fail("duplicate distribution clause")
			}
			distributed = true
			p.expectKeyword("BY")
			p.expectKeyword("PARTITION")
			change.newName = "hash"
		case p.peek().keyword("LOCALLY"), p.peek().keyword("ORDERED"), p.peek().keyword("UNORDERED"):
			if ordered {
				p.fail("duplicate ordering clause")
			}
			ordered = true
			if p.matchKeyword("UNORDERED") {
				if !distributed {
					change.newName = "none"
				}
				continue
			}
			local := p.matchKeyword("LOCALLY")
			p.expectKeyword("ORDERED")
			p.expectKeyword("BY")
			if !local && !distributed {
				change.newName = "range"
			}
			for {
				field := p.partitionField(false)
				sort := SortFieldDefinition{PartitionField: *partitionDefinition(field), NullsFirst: true}
				if p.matchKeyword("DESC") {
					sort.Descending, sort.NullsFirst = true, false
				} else {
					p.matchKeyword("ASC")
				}
				if p.matchKeyword("NULLS") {
					sort.NullsFirst = p.matchKeyword("FIRST")
					if !sort.NullsFirst {
						p.expectKeyword("LAST")
					}
				}
				change.order = append(change.order, sort)
				if !p.matchSymbol(",") {
					break
				}
			}
		default:
			if !distributed && !ordered {
				p.fail("expected distribution or ordering clause")
			}
			return change
		}
	}
}

func (p *parser) referenceChange(action string, replace bool) *ReferenceChange {
	kind := p.take()
	if !kind.keyword("BRANCH") && !kind.keyword("TAG") {
		p.fail("expected BRANCH or TAG")
	}
	r := &ReferenceChange{Action: action, Kind: strings.ToLower(kind.text), OrReplace: replace}
	if action == "create" && p.peek().keyword("IF") {
		r.IfExists = p.ifNotExists()
	} else if action == "drop" && p.peek().keyword("IF") {
		r.IfExists = p.ifExists()
	}
	r.Name = p.identifier()
	if action == "drop" {
		return r
	}
	if p.matchKeyword("AS") {
		p.expectKeyword("OF")
		p.expectKeyword("VERSION")
		id := int64(p.positiveInt())
		r.SnapshotID = &id
	}
	if p.matchKeyword("RETAIN") {
		n := p.retentionMillis()
		r.MaxRefAgeMillis = &n
	}
	if p.matchKeyword("WITH") {
		if r.Kind != "branch" {
			p.fail("snapshot retention requires a branch")
		}
		p.expectKeyword("SNAPSHOT")
		p.expectKeyword("RETENTION")
		if p.peek().kind == tokenNumber && p.look(1).keyword("SNAPSHOTS") {
			n := p.positiveInt()
			p.expectKeyword("SNAPSHOTS")
			if n < 1 {
				p.fail("snapshot count must be positive")
			}
			r.MinSnapshotsToKeep = &n
		}
		if p.peek().kind == tokenNumber {
			n := p.retentionMillis()
			r.MaxSnapshotAgeMillis = &n
		}
		if r.MinSnapshotsToKeep == nil && r.MaxSnapshotAgeMillis == nil {
			p.fail("expected snapshot count or age")
		}
	}
	return r
}

func (p *parser) retentionMillis() int64 {
	n := int64(p.positiveInt())
	unit := strings.TrimSuffix(strings.ToUpper(p.take().text), "S")
	factors := map[string]int64{"DAY": 86400000, "HOUR": 3600000, "MINUTE": 60000, "SECOND": 1000, "MILLISECOND": 1}
	factor, ok := factors[unit]
	if !ok || n < 1 || n > math.MaxInt64/factor {
		p.fail("invalid retention period")
	}
	return n * factor
}
