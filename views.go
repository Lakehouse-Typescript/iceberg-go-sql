package icebergsql

import (
	"context"
	"maps"
	"reflect"
	"strings"
)

// ViewDefinition describes a SQL view and the context used to resolve its names.
type ViewDefinition struct {
	SQL              string
	Columns          []Column
	DefaultCatalog   string
	DefaultNamespace []string
	Properties       map[string]string
}

// View is a query-backed table. Construct one with NewView.
type View struct {
	query      *query
	columns    []Column
	catalog    string
	namespace  []string
	temporary  bool
	properties map[string]string
}

// NewView parses a view definition. Its columns are used to bind references.
func NewView(def ViewDefinition) (*View, error) {
	if len(def.Columns) == 0 {
		return nil, failure(InvalidArgument, "a view requires columns")
	}
	if err := validateColumns(def.Columns); err != nil {
		return nil, err
	}
	tokens, err := lex(def.SQL)
	if err != nil {
		return nil, err
	}
	for _, t := range tokens {
		if t.kind == tokenParameter {
			return nil, failure(InvalidArgument, "view definitions cannot contain parameters")
		}
	}
	stmt, err := parse(def.SQL)
	if err != nil {
		return nil, err
	}
	q, ok := stmt.(*query)
	if !ok {
		return nil, failure(InvalidArgument, "a view requires a query")
	}
	return &View{query: q, columns: copyColumns(def.Columns), catalog: def.DefaultCatalog, namespace: append([]string(nil), def.DefaultNamespace...), properties: maps.Clone(def.Properties)}, nil
}

func (v *View) Columns() []Column { return copyColumns(v.columns) }

func (v *View) Scan(context.Context, ScanRequest) (RowIterator, error) {
	return nil, failure(InvalidOperation, "views must be planned through a session")
}

// ManagedViewCatalog supports persistent view DDL.
type ManagedViewCatalog interface {
	Catalog
	CreateView(context.Context, []string, ViewDefinition) error
	ReplaceView(context.Context, []string, ViewDefinition) error
	DropView(context.Context, []string) error
}

// ViewPropertyCatalog supports updates to persistent view properties.
type ViewPropertyCatalog interface {
	AlterViewProperties(context.Context, []string, map[string]string, []string, bool) error
}

// sessionViewName recognizes Spark's session-qualified temporary view names.
func sessionViewName(name []string) (string, bool) {
	switch {
	case len(name) == 1:
		return name[0], true
	case len(name) == 2 && strings.EqualFold(name[0], "session"):
		return name[1], true
	case len(name) == 3 && strings.EqualFold(name[0], "system") && strings.EqualFold(name[1], "session"):
		return name[2], true
	default:
		return "", false
	}
}

func (s *Session) registered(name []string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if _, ok := s.tables[strings.ToLower(strings.Join(name, "."))]; ok {
		return true
	}
	if short, ok := sessionViewName(name); ok {
		v, ok := s.tables[strings.ToLower(short)].(*View)
		return ok && v.temporary
	}
	return false
}

func (s *Session) catalogContext() (string, []string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b := s.catalogs[s.defaultCatalog]
	return s.defaultCatalog, append([]string(nil), b.namespace...)
}

// objectKey uses the same catalog and namespace resolution as lookup.
func (s *Session) objectKey(name []string, includeRegistered bool) string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if includeRegistered {
		key := strings.ToLower(strings.Join(name, "."))
		if t, ok := s.tables[key]; ok {
			if v, ok := t.(*View); ok && v.temporary {
				return "session\x00" + key
			}
			return "registered\x00" + key
		}
		if short, ok := sessionViewName(name); ok {
			if v, ok := s.tables[strings.ToLower(short)].(*View); ok && v.temporary {
				return "session\x00" + strings.ToLower(short)
			}
		}
	}
	catalog := s.defaultCatalog
	ident := name
	if len(name) > 1 {
		if _, ok := s.catalogs[strings.ToLower(name[0])]; ok {
			catalog, ident = strings.ToLower(name[0]), name[1:]
		}
	}
	b, ok := s.catalogs[catalog]
	if !ok {
		return ""
	}
	if len(ident) == 1 {
		ident = append(append([]string(nil), b.namespace...), ident...)
	}
	return "catalog\x00" + catalog + "\x00" + strings.ToLower(strings.Join(ident, "\x00"))
}

func (s *Session) catalogName(name []string) string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(name) > 1 {
		if _, ok := s.catalogs[strings.ToLower(name[0])]; ok {
			return strings.ToLower(name[0])
		}
	}
	return s.defaultCatalog
}

func (p *planner) viewRelationName(name []string) ([]string, error) {
	if p.viewCatalog == "" {
		return name, nil
	}
	p.names.mu.RLock()
	_, attached := p.names.catalogs[strings.ToLower(p.viewCatalog)]
	_, explicit := p.names.catalogs[strings.ToLower(name[0])]
	p.names.mu.RUnlock()
	if !attached {
		return nil, failure(InvalidOperation, "view catalog %s is not attached", p.viewCatalog)
	}
	if len(name) > 1 && explicit {
		return name, nil
	}
	prefix := []string{p.viewCatalog}
	if len(name) == 1 {
		prefix = append(prefix, p.viewNamespace...)
	}
	return append(prefix, name...), nil
}

func (p *planner) planView(v *View, name, qualifier []string) (*plan, error) {
	key := p.names.objectKey(name, true)
	if p.viewStack[key] || len(p.viewStack) >= 64 {
		return nil, failure(InvalidOperation, "recursive view %s", strings.Join(name, "."))
	}
	child := *p
	child.viewStack = maps.Clone(p.viewStack)
	if child.viewStack == nil {
		child.viewStack = make(map[string]bool)
	}
	child.viewStack[key] = true
	child.viewCatalog, child.viewNamespace = "", nil
	if !v.temporary {
		child.viewCatalog = v.catalog
		if child.viewCatalog == "" {
			child.viewCatalog = p.names.catalogName(name)
		}
		child.viewNamespace = v.namespace
	}
	q, err := child.planQuery(v.query, nil, nil)
	if err != nil {
		return nil, err
	}
	if len(q.fields) != len(v.columns) {
		return nil, failure(InvalidOperation, "view %s has changed width", strings.Join(name, "."))
	}
	exprs := make([]boundExpr, len(v.columns))
	for i, col := range v.columns {
		x := slot(i, q.fields[i].Type)
		if !reflect.DeepEqual(q.fields[i].Type, col.Type) {
			original := x
			typ := col.Type
			x = boundExpr{typ: typ, eval: func(e *execution, r Row) (any, error) {
				value, err := original.eval(e, r)
				if err != nil {
					return nil, err
				}
				return castValue(value, typ)
			}}
		}
		exprs[i] = x
	}
	out := projectPlan(q, fieldsOf(v.columns, qualifier), exprs)
	out.label, out.detail = "View", strings.Join(qualifier, ".")
	return out, nil
}

func (p *planner) executeViewDDL(s *ddlStatement, e *execution) (*ExecResult, error) {
	result := &ExecResult{Operation: s.action}
	short, sessionQualified := sessionViewName(s.name)
	if s.action == "alter-view" && (s.properties != nil || s.unsetProperties != nil) {
		if sessionQualified && p.names.registered(s.name) {
			return nil, failure(Unsupported, "temporary view properties are unsupported")
		}
		c, name, err := p.names.catalogFor(s.name, true)
		if err != nil {
			return nil, err
		}
		views, ok := c.(ViewPropertyCatalog)
		if !ok {
			return nil, failure(Unsupported, "catalog does not support view properties")
		}
		return result, views.AlterViewProperties(e.ctx, name, s.properties, s.unsetProperties, s.ifExists)
	}
	var existingTemp bool
	if sessionQualified {
		p.session.mu.RLock()
		v, ok := p.session.tables[strings.ToLower(short)].(*View)
		existingTemp = ok && v.temporary
		p.session.mu.RUnlock()
	}
	if s.action == "drop-view" && existingTemp {
		p.session.mu.Lock()
		key := strings.ToLower(short)
		if v, ok := p.session.tables[key].(*View); ok && v.temporary {
			delete(p.session.tables, key)
			p.session.mu.Unlock()
			return result, nil
		}
		p.session.mu.Unlock()
		if s.ifExists {
			return result, nil
		}
		return nil, failure(NotFound, "view %s not found", short)
	}
	if s.action == "drop-view" && sessionQualified && len(s.name) > 1 {
		if s.ifExists {
			return result, nil
		}
		return nil, failure(NotFound, "view %s not found", short)
	}
	temporary := s.viewTemporary || s.action == "alter-view" && existingTemp
	if temporary && !sessionQualified {
		return nil, failure(InvalidArgument, "temporary view must use a session name")
	}
	if temporary && len(s.properties) > 0 {
		return nil, failure(Unsupported, "temporary view properties are unsupported")
	}
	var managed ManagedViewCatalog
	var name []string
	if !temporary {
		c, ident, err := p.names.catalogFor(s.name, true)
		if err != nil {
			return nil, err
		}
		var ok bool
		managed, ok = c.(ManagedViewCatalog)
		if !ok {
			return nil, failure(Unsupported, "catalog does not support views")
		}
		name = ident
		if s.action == "drop-view" {
			err = managed.DropView(e.ctx, name)
			if s.ifExists && IsCode(err, NotFound) {
				err = nil
			}
			return result, err
		}
	}
	target := p.names.objectKey(s.name, false)
	if temporary {
		target = "session\x00" + strings.ToLower(short)
	}
	child := *p
	child.forbiddenView = target
	child.persistingView = !temporary
	q, err := child.planQuery(s.query, nil, nil)
	if err != nil {
		return nil, err
	}
	cols := columnsOf(q.fields)
	if len(s.viewColumns) > 0 {
		if len(s.viewColumns) != len(cols) {
			return nil, failure(InvalidArgument, "view column count differs from query")
		}
		for i, n := range s.viewColumns {
			cols[i].Name = n
		}
	}
	if err := validateColumns(cols); err != nil {
		return nil, err
	}
	if temporary {
		v, err := NewView(ViewDefinition{SQL: s.viewSQL, Columns: cols})
		if err != nil {
			return nil, err
		}
		v.temporary = true
		p.session.mu.Lock()
		defer p.session.mu.Unlock()
		key := strings.ToLower(short)
		if old, ok := p.session.tables[key]; ok {
			view, isView := old.(*View)
			if !isView || !view.temporary || !s.viewReplace && s.action != "alter-view" {
				return nil, failure(AlreadyExists, "session object %s already exists", short)
			}
		} else if s.action == "alter-view" {
			return nil, failure(NotFound, "view %s not found", short)
		}
		p.session.tables[key] = v
		return result, nil
	}
	catalog, namespace := p.names.catalogContext()
	def := ViewDefinition{SQL: s.viewSQL, Columns: cols, DefaultCatalog: catalog, DefaultNamespace: namespace, Properties: s.properties}
	if s.action == "alter-view" {
		return result, managed.ReplaceView(e.ctx, name, def)
	}
	if s.viewReplace {
		err = managed.ReplaceView(e.ctx, name, def)
		if IsCode(err, NotFound) {
			err = managed.CreateView(e.ctx, name, def)
		}
	} else {
		err = managed.CreateView(e.ctx, name, def)
	}
	if s.ifNotExists && IsCode(err, AlreadyExists) {
		err = nil
	}
	return result, err
}
