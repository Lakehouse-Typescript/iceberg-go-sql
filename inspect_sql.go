package icebergsql

import (
	"context"
	"errors"
	"maps"
	"regexp"
	"slices"
	"sort"
	"strings"

	"github.com/apache/iceberg-go"
	icebergcatalog "github.com/apache/iceberg-go/catalog"
	icebergtable "github.com/apache/iceberg-go/table"
)

func (p *parser) show() *inspectStatement {
	s := &inspectStatement{}
	switch {
	case p.matchKeyword("CATALOGS"):
		s.action = "catalogs"
	case p.matchKeyword("SCHEMAS"), p.matchKeyword("DATABASES"), p.matchKeyword("NAMESPACES"):
		s.action = "namespaces"
	case p.matchKeyword("TABLES"):
		s.action = "tables"
	case p.matchKeyword("VIEWS"):
		s.action = "views"
	case p.matchKeyword("TBLPROPERTIES"):
		s.action = "properties"
		s.name = p.path()
		if p.matchSymbol("(") {
			if p.peek().kind != tokenString {
				p.fail("expected property name")
			}
			key := p.take().text
			s.property = &key
			p.expectSymbol(")")
		}
		return s
	default:
		p.fail("expected CATALOGS, NAMESPACES, TABLES, VIEWS or TBLPROPERTIES")
	}
	if s.action != "catalogs" && (p.matchKeyword("IN") || p.matchKeyword("FROM")) {
		s.name = p.path()
	}
	if p.matchKeyword("LIKE") {
		if p.peek().kind != tokenString {
			p.fail("expected a pattern string")
		}
		pattern := p.take().text
		s.pattern = &pattern
	}
	return s
}

func (p *parser) describe() *inspectStatement {
	s := &inspectStatement{action: "describe"}
	p.matchKeyword("TABLE")
	s.extended = p.matchKeyword("EXTENDED") || p.matchKeyword("FORMATTED")
	p.matchKeyword("TABLE")
	s.name = p.path()
	return s
}

// CatalogListing exposes table names for SHOW TABLES.
type CatalogListing interface {
	ListTables(context.Context, []string) ([][]string, error)
}

// ViewListing exposes view names for SHOW VIEWS and SHOW TABLES.
type ViewListing interface {
	ListViews(context.Context, []string) ([][]string, error)
}

func (c *IcebergCatalog) ListViews(ctx context.Context, ns []string) ([][]string, error) {
	if c == nil || c.catalog == nil {
		return nil, failure(InvalidArgument, "Iceberg catalog is required")
	}
	views, ok := icebergCapability[icebergcatalog.ViewCatalog](c.catalog)
	if !ok || len(ns) == 0 {
		return nil, nil
	}
	var out [][]string
	for name, err := range views.ListViews(ctx, icebergtable.Identifier(ns)) {
		if errors.Is(err, iceberg.ErrNotImplemented) {
			return nil, nil
		}
		if err != nil {
			return nil, catalogError(err)
		}
		out = append(out, slices.Clone([]string(name)))
	}
	return out, nil
}

// NamespaceListing exposes namespace names for SHOW NAMESPACES.
type NamespaceListing interface {
	ListNamespaces(context.Context, []string) ([][]string, error)
}

func (c *IcebergCatalog) ListTables(ctx context.Context, ns []string) ([][]string, error) {
	if c == nil || c.catalog == nil {
		return nil, failure(InvalidArgument, "Iceberg catalog is required")
	}
	if len(ns) == 0 {
		return nil, failure(InvalidArgument, "a namespace is required to list tables")
	}
	var out [][]string
	for name, err := range c.catalog.ListTables(ctx, icebergtable.Identifier(ns)) {
		if err != nil {
			return nil, catalogError(err)
		}
		out = append(out, slices.Clone([]string(name)))
	}
	return out, nil
}

func (c *IcebergCatalog) ListNamespaces(ctx context.Context, parent []string) ([][]string, error) {
	if c == nil || c.catalog == nil {
		return nil, failure(InvalidArgument, "Iceberg catalog is required")
	}
	ns, ok := c.catalog.(icebergcatalog.NamespaceCatalog)
	if !ok {
		return nil, failure(Unsupported, "catalog does not list namespaces")
	}
	names, err := ns.ListNamespaces(ctx, icebergtable.Identifier(parent))
	if err != nil {
		return nil, catalogError(err)
	}
	out := make([][]string, len(names))
	for i, name := range names {
		out[i] = slices.Clone([]string(name))
	}
	return out, nil
}

func (s *Session) listingCatalog(name []string, namespaces bool) (Catalog, []string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(name) > 0 {
		if b, ok := s.catalogs[strings.ToLower(name[0])]; ok {
			return b.catalog, slices.Clone(name[1:])
		}
	}
	b, ok := s.catalogs[s.defaultCatalog]
	if !ok {
		return nil, slices.Clone(name)
	}
	if len(name) == 0 && !namespaces {
		return b.catalog, slices.Clone(b.namespace)
	}
	return b.catalog, slices.Clone(name)
}

func showPattern(pattern *string) (func(string) bool, error) {
	if pattern == nil {
		return func(string) bool { return true }, nil
	}
	r, err := regexp.Compile("(?i)^(?:" + strings.ReplaceAll(*pattern, "*", ".*") + ")$")
	if err != nil {
		return nil, failure(InvalidArgument, "invalid SHOW pattern %q", *pattern)
	}
	return r.MatchString, nil
}

func inspectResult(names []string, kinds []Kind, rows []Row) *Result {
	cols := make([]Column, len(names))
	for i := range names {
		cols[i] = Column{Name: names[i], Type: Type{Kind: kinds[i]}, Nullable: true}
	}
	return &Result{Columns: cols, Rows: rows}
}

type icebergTableDetails struct {
	location string
	props    map[string]string
	docs     map[string]string
}

func (t *IcebergTable) details() icebergTableDetails {
	t.mu.RLock()
	defer t.mu.RUnlock()
	d := icebergTableDetails{
		location: t.table.Metadata().Location(),
		props:    maps.Clone(t.table.Metadata().Properties()),
		docs:     make(map[string]string),
	}
	for _, f := range t.table.Schema().Fields() {
		d.docs[strings.ToLower(f.Name)] = f.Doc
	}
	return d
}

func sortInspectionRows(rows []Row, columns ...int) error {
	type keyedRow struct {
		row  Row
		keys []string
	}
	keyed := make([]keyedRow, len(rows))
	for i, row := range rows {
		keys := make([]string, len(columns))
		for j, column := range columns {
			if column < 0 || column >= len(row) {
				return failure(InvalidOperation, "invalid inspection column")
			}
			key, err := valueAs[string](row[column])
			if err != nil {
				return err
			}
			keys[j] = key
		}
		keyed[i] = keyedRow{row: row, keys: keys}
	}
	slices.SortFunc(keyed, func(a, b keyedRow) int { return slices.Compare(a.keys, b.keys) })
	for i, entry := range keyed {
		rows[i] = entry.row
	}
	return nil
}

func (p *planner) inspect(s *inspectStatement, e *execution) (*Result, error) {
	match, err := showPattern(s.pattern)
	if err != nil {
		return nil, err
	}
	var rows []Row
	switch s.action {
	case "catalogs":
		p.names.mu.RLock()
		for name := range p.names.catalogs {
			if match(name) {
				rows = append(rows, Row{name})
			}
		}
		p.names.mu.RUnlock()
		if err := sortInspectionRows(rows, 0); err != nil {
			return nil, err
		}
		return inspectResult([]string{"catalog"}, []Kind{StringKind}, rows), nil
	case "namespaces", "tables", "views":
		c, ns := p.names.listingCatalog(s.name, s.action == "namespaces")
		if s.action == "namespaces" {
			list, ok := c.(NamespaceListing)
			if !ok {
				return nil, failure(Unsupported, "catalog does not list namespaces")
			}
			names, err := list.ListNamespaces(e.ctx, ns)
			if err != nil {
				return nil, err
			}
			for _, name := range names {
				if len(name) > 0 && match(name[len(name)-1]) {
					rows = append(rows, Row{strings.Join(name, ".")})
				}
			}
			if err := sortInspectionRows(rows, 0); err != nil {
				return nil, err
			}
			return inspectResult([]string{"namespace"}, []Kind{StringKind}, rows), nil
		}
		seen := make(map[string]bool)
		if c != nil && s.action == "tables" {
			list, ok := c.(CatalogListing)
			if !ok {
				return nil, failure(Unsupported, "catalog does not list tables")
			}
			names, err := list.ListTables(e.ctx, ns)
			if err != nil {
				return nil, err
			}
			for _, name := range names {
				if len(name) > 0 && match(name[len(name)-1]) {
					seen[strings.ToLower(strings.Join(name, "."))] = true
					rows = append(rows, Row{strings.Join(name[:len(name)-1], "."), name[len(name)-1], false})
				}
			}
		}
		if c != nil {
			if list, ok := c.(ViewListing); ok {
				names, err := list.ListViews(e.ctx, ns)
				if err != nil {
					return nil, err
				}
				for _, name := range names {
					key := strings.ToLower(strings.Join(name, "."))
					if len(name) > 0 && !seen[key] && match(name[len(name)-1]) {
						rows = append(rows, Row{strings.Join(name[:len(name)-1], "."), name[len(name)-1], false})
					}
				}
			}
		} else if len(s.name) > 0 {
			return nil, failure(NotFound, "catalog not found")
		}
		p.names.mu.RLock()
		for name, table := range p.names.tables {
			_, isView := table.(*View)
			if !strings.Contains(name, ".") && match(name) && (s.action == "tables" || isView) {
				rows = append(rows, Row{"", name, true})
			}
		}
		p.names.mu.RUnlock()
		if err := sortInspectionRows(rows, 0, 1); err != nil {
			return nil, err
		}
		nameColumn := "tableName"
		if s.action == "views" {
			nameColumn = "viewName"
		}
		return inspectResult([]string{"namespace", nameColumn, "isTemporary"}, []Kind{StringKind, StringKind, BooleanKind}, rows), nil
	case "describe", "properties":
		t, err := p.names.lookup(e.ctx, s.name)
		if err != nil {
			return nil, err
		}
		var details icebergTableDetails
		if it, ok := t.(*IcebergTable); ok {
			details = it.details()
		}
		if view, ok := t.(*View); ok {
			details.props = view.properties
		}
		if s.action == "properties" {
			if details.props == nil {
				_, table := t.(*IcebergTable)
				_, view := t.(*View)
				if !table && !view {
					return nil, failure(Unsupported, "table properties require an Iceberg table")
				}
			}
			if s.property != nil {
				var value any
				if v, ok := details.props[*s.property]; ok {
					value = v
				}
				return inspectResult([]string{"value"}, []Kind{StringKind}, []Row{{value}}), nil
			}
			keys := make([]string, 0, len(details.props))
			for key := range details.props {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			for _, key := range keys {
				rows = append(rows, Row{key, details.props[key]})
			}
			return inspectResult([]string{"key", "value"}, []Kind{StringKind, StringKind}, rows), nil
		}
		for _, col := range t.Columns() {
			var doc any
			if value := details.docs[strings.ToLower(col.Name)]; value != "" {
				doc = value
			}
			rows = append(rows, Row{col.Name, col.Type.String(), doc})
		}
		if s.extended && details.location != "" {
			rows = append(rows, Row{"", "", ""}, Row{"# Detailed Table Information", "", ""},
				Row{"Provider", "iceberg", ""}, Row{"Location", details.location, ""})
		}
		return inspectResult([]string{"col_name", "data_type", "comment"}, []Kind{StringKind, StringKind, StringKind}, rows), nil
	}
	return nil, failure(Unsupported, "unknown inspection command")
}
