package icebergsql

import (
	"context"
	"fmt"
	"strings"
)

// TableDefinition describes a table created through a managed catalog.
type TableDefinition struct {
	Columns    []Column
	Location   string
	Properties map[string]string
	Partitions []PartitionField
}

// PartitionField describes a partition transform over a source column.
type PartitionField struct {
	Transform string
	Source    string
	Width     int
	Name      string
}

// SortFieldDefinition describes a transformed source field and its sort order.
type SortFieldDefinition struct {
	PartitionField
	Descending bool
	NullsFirst bool
}

// Alteration describes a schema change. Paths are relative to the table.
type Alteration struct {
	Action     string
	Path       []string
	NewName    string
	Type       Type
	Partition  *PartitionField
	Names      []string
	Order      []SortFieldDefinition
	Default    any
	HasDefault bool
}

func partitionDefinition(f partitionField) *PartitionField {
	return &PartitionField{Transform: f.transform, Source: f.source, Width: f.width, Name: f.name}
}

// ManagedCatalog supports table DDL.
type ManagedCatalog interface {
	Catalog
	CreateTable(context.Context, []string, TableDefinition) (Table, error)
	DropTable(context.Context, []string, bool) error
	RenameTable(context.Context, []string, []string) error
	AlterTable(context.Context, []string, []Alteration, map[string]string) error
}

// NamespaceCatalog supports namespace DDL.
type NamespaceCatalog interface {
	CreateNamespace(context.Context, []string, map[string]string) error
	DropNamespace(context.Context, []string) error
}

// NamespacePropertyCatalog supports updates to namespace properties.
type NamespacePropertyCatalog interface {
	AlterNamespaceProperties(context.Context, []string, map[string]string, []string) error
}

// ReferenceChange describes a branch or tag update.
type ReferenceChange struct {
	Action               string
	Kind                 string
	Name                 string
	OrReplace            bool
	IfExists             bool
	SnapshotID           *int64
	MaxRefAgeMillis      *int64
	MaxSnapshotAgeMillis *int64
	MinSnapshotsToKeep   *int
}

// ReferenceCatalog supports Iceberg branch and tag management.
type ReferenceCatalog interface {
	AlterReference(context.Context, []string, ReferenceChange) error
}

func (s *Session) catalogFor(name []string, useDefaultNamespace bool) (Catalog, []string, error) {
	if len(name) == 0 {
		return nil, nil, failure(InvalidArgument, "catalog identifier is required")
	}
	s.mu.RLock()
	var b catalogBinding
	var ok bool
	ident := name
	if len(name) > 1 {
		b, ok = s.catalogs[strings.ToLower(name[0])]
		if ok {
			ident = name[1:]
		}
	}
	if !ok {
		b, ok = s.catalogs[s.defaultCatalog]
	}
	s.mu.RUnlock()
	if !ok {
		return nil, nil, failure(InvalidOperation, "attach a catalog to run DDL")
	}
	if useDefaultNamespace && len(ident) == 1 {
		ident = append(append([]string(nil), b.namespace...), ident...)
	}
	return b.catalog, append([]string(nil), ident...), nil
}

func (p *planner) executeDDL(s *ddlStatement, e *execution) (*ExecResult, error) {
	switch s.action {
	case "create-view", "drop-view", "alter-view":
		return p.executeViewDDL(s, e)
	}
	isNamespace := s.action == "create-namespace" || s.action == "drop-namespace" || s.action == "alter-namespace"
	c, name, err := p.names.catalogFor(s.name, !isNamespace)
	if err != nil {
		return nil, err
	}
	result := &ExecResult{Operation: s.action}
	if isNamespace {
		if s.action == "alter-namespace" {
			ns, ok := c.(NamespacePropertyCatalog)
			if !ok {
				return nil, failure(Unsupported, "catalog does not support namespace properties")
			}
			return result, ns.AlterNamespaceProperties(e.ctx, name, s.properties, s.unsetProperties)
		}
		ns, ok := c.(NamespaceCatalog)
		if !ok {
			return nil, failure(Unsupported, "catalog does not support namespaces")
		}
		if s.action == "create-namespace" {
			err = ns.CreateNamespace(e.ctx, name, s.properties)
		} else {
			err = ns.DropNamespace(e.ctx, name)
		}
		if s.ifNotExists && IsCode(err, AlreadyExists) || s.ifExists && IsCode(err, NotFound) {
			err = nil
		}
		return result, err
	}
	m, ok := c.(ManagedCatalog)
	if !ok {
		return nil, failure(Unsupported, "catalog does not support table DDL")
	}
	switch s.action {
	case "create-table":
		def := TableDefinition{Columns: copyColumns(s.columns), Location: s.location, Properties: s.properties}
		for i, expr := range s.defaults {
			v, err := p.constantDefault(expr, e)
			if err != nil {
				return nil, err
			}
			v, err = castValue(v, def.Columns[i].Type)
			if err != nil {
				return nil, err
			}
			if v == nil && !def.Columns[i].Nullable {
				return nil, failure(InvalidArgument, "required column %s cannot have a null default", def.Columns[i].Name)
			}
			def.Columns[i].HasDefault, def.Columns[i].Default = v != nil, v
		}
		for _, f := range s.partitions {
			def.Partitions = append(def.Partitions, *partitionDefinition(f))
		}
		var data []Row
		var queryPlan *plan
		var icebergCatalog *IcebergCatalog
		var count int64
		if s.query != nil {
			q, err := p.planQuery(s.query, nil, nil)
			if err != nil {
				return nil, err
			}
			if len(def.Columns) == 0 {
				def.Columns = columnsOf(q.fields)
			}
			if len(def.Columns) != len(q.fields) {
				return nil, failure(InvalidArgument, "query width differs from table schema")
			}
			icebergCatalog, _ = c.(*IcebergCatalog)
			if icebergCatalog != nil {
				queryPlan = q
			} else {
				var it RowIterator
				it, err = q.run(e)
				if err == nil {
					var lease *memoryLease
					data, lease, err = collectBudgeted(it, e)
					if err == nil {
						defer lease.close()
						data, err = validateRows(def.Columns, data)
						count = int64(len(data))
					}
				}
			}
			if err != nil {
				return nil, err
			}
		}
		if len(def.Columns) == 0 {
			return nil, failure(InvalidArgument, "a table requires columns or a query")
		}
		if err := validateColumns(def.Columns); err != nil {
			return nil, err
		}
		if queryPlan != nil {
			produce := func(emit func(Row) error, _ bool) (int64, error) {
				var count int64
				err := visitPlanRows(e, queryPlan, func(row Row) (bool, error) {
					if err := emit(row); err != nil {
						return false, err
					}
					count++
					return false, nil
				})
				return count, err
			}
			result.RowsAffected, err = icebergCatalog.createTableAs(e, name, def, produce)
			if s.ifNotExists && IsCode(err, AlreadyExists) {
				result.RowsAffected = 0
				err = nil
			}
			return result, err
		}
		t, err := m.CreateTable(e.ctx, name, def)
		if s.ifNotExists && IsCode(err, AlreadyExists) {
			return result, nil
		}
		if err != nil {
			return nil, err
		}
		if count > 0 {
			w, ok := t.(WritableTable)
			if !ok {
				return nil, failure(InvalidOperation, "table was created but cannot be populated")
			}
			snap := Table(t)
			if st, ok := t.(SnapshotTable); ok {
				snap, err = st.Snapshot(e.ctx, nil)
				if err != nil {
					return nil, fmt.Errorf("table was created but opening its snapshot failed: %w", err)
				}
			}
			err = w.Apply(e.ctx, snap, TableChange{Mode: AppendRows, Rows: data})
			result.RowsAffected = count
			if err != nil {
				return nil, fmt.Errorf("table was created but populating it failed: %w", err)
			}
		}
	case "drop-table":
		err = m.DropTable(e.ctx, name, s.purge)
		if s.ifExists && IsCode(err, NotFound) {
			err = nil
		}
	case "alter-table":
		if s.reference != nil {
			refs, ok := c.(ReferenceCatalog)
			if !ok {
				return nil, failure(Unsupported, "catalog does not support branches and tags")
			}
			err = refs.AlterReference(e.ctx, name, *s.reference)
			break
		}
		if len(s.changes) == 1 && s.changes[0].action == "rename-table" {
			dest := strings.Split(s.changes[0].newName, ".")
			if len(dest) == 1 && len(name) > 1 {
				dest = append(append([]string(nil), name[:len(name)-1]...), dest...)
			}
			err = m.RenameTable(e.ctx, name, dest)
			break
		}
		var changes []Alteration
		if len(s.unsetProperties) > 0 {
			changes = append(changes, Alteration{Action: "remove-properties", Names: s.unsetProperties})
		}
		for _, change := range s.changes {
			a := Alteration{Action: change.action, NewName: change.newName, Type: change.typ, Names: change.names, Order: change.order}
			if change.defaultExpr != nil {
				a.Default, err = p.constantDefault(change.defaultExpr, e)
				if err != nil {
					return nil, err
				}
				a.HasDefault = a.Default != nil
				if change.action == "add" {
					a.Default, err = castValue(a.Default, change.typ)
					if err != nil {
						return nil, err
					}
				}
			}
			if change.name != "" {
				a.Path = strings.Split(change.name, ".")
			}
			if change.partition != nil {
				a.Partition = partitionDefinition(*change.partition)
			}
			changes = append(changes, a)
		}
		err = m.AlterTable(e.ctx, name, changes, s.properties)
	default:
		return nil, failure(Unsupported, "unknown DDL operation %s", s.action)
	}
	if err != nil {
		return nil, err
	}
	return result, nil
}
