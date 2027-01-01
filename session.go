package icebergsql

import (
	"context"
	"io"
	"maps"
	"strings"
	"sync"
	"time"
)

// Catalog resolves SQL table identifiers to sources.
type Catalog interface {
	Load(context.Context, []string) (Table, error)
}

type catalogBinding struct {
	catalog          Catalog
	namespace        []string
	defaultNamespace []string
}

// PartitionOverwriteMode controls INSERT OVERWRITE on partitioned tables.
type PartitionOverwriteMode string

const (
	StaticPartitionOverwrite  PartitionOverwriteMode = "static"
	DynamicPartitionOverwrite PartitionOverwriteMode = "dynamic"
)

// Session owns named table and catalog registrations. It is safe to use from
// multiple goroutines.
type Session struct {
	mu             sync.RWMutex
	tables         map[string]Table
	catalogs       map[string]catalogBinding
	defaultCatalog string
	limits         Limits
	overwriteMode  PartitionOverwriteMode
	readOnly       bool
}

func NewSession() *Session {
	return &Session{tables: make(map[string]Table), catalogs: make(map[string]catalogBinding), limits: DefaultLimits()}
}

// NewReadOnlySession creates a session that accepts queries and inspection.
// Writes, catalog changes, and procedure calls are disabled. It also limits
// each statement to 10,000 result rows and 1,000,000 scanned rows.
func NewReadOnlySession() *Session {
	s := NewSession()
	s.limits = DefaultReadOnlyLimits()
	s.readOnly = true
	return s
}

// NewReadOnlySessionWithLimits creates a read-only session with the supplied
// per-statement limits. Zero-valued limits are disabled.
func NewReadOnlySessionWithLimits(limits Limits) (*Session, error) {
	s, err := NewSessionWithLimits(limits)
	if err != nil {
		return nil, err
	}
	s.readOnly = true
	return s, nil
}

// NewSessionWithLimits configures independent resource limits for each statement.
func NewSessionWithLimits(limits Limits) (*Session, error) {
	if err := limits.Validate(); err != nil {
		return nil, err
	}
	s := NewSession()
	s.limits = limits
	return s, nil
}

// Limits returns a copy of the session's per-statement resource limits.
// Change the copy to configure a new session with NewSessionWithLimits or
// NewReadOnlySessionWithLimits.
func (s *Session) Limits() Limits {
	return s.limits
}

// SetPartitionOverwriteMode changes the mode for subsequent statements.
// The default is StaticPartitionOverwrite.
func (s *Session) SetPartitionOverwriteMode(mode PartitionOverwriteMode) error {
	if mode != StaticPartitionOverwrite && mode != DynamicPartitionOverwrite {
		return failure(InvalidArgument, "unknown partition overwrite mode %q", mode)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.overwriteMode = mode
	return nil
}

func (s *Session) Register(name string, t Table) error {
	if t == nil || name == "" {
		return failure(InvalidArgument, "table and name are required")
	}
	if err := validateColumns(t.Columns()); err != nil {
		return err
	}
	key := strings.ToLower(name)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tables == nil {
		s.tables = make(map[string]Table)
	}
	if _, ok := s.tables[key]; ok {
		return failure(InvalidArgument, "table %s is already registered", name)
	}
	s.tables[key] = t
	return nil
}

func (s *Session) Unregister(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.tables, strings.ToLower(name))
}

// AttachCatalog registers a catalog and its default namespace. The first
// attached catalog also resolves unqualified table names.
func (s *Session) AttachCatalog(name string, c Catalog, namespace ...string) error {
	if name == "" || c == nil {
		return failure(InvalidArgument, "catalog and name are required")
	}
	key := strings.ToLower(name)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.catalogs == nil {
		s.catalogs = make(map[string]catalogBinding)
	}
	if _, ok := s.catalogs[key]; ok {
		return failure(InvalidArgument, "catalog %s is already attached", name)
	}
	s.catalogs[key] = catalogBinding{catalog: c, namespace: append([]string(nil), namespace...), defaultNamespace: append([]string(nil), namespace...)}
	if s.defaultCatalog == "" {
		s.defaultCatalog = key
	}
	return nil
}

func (s *Session) lookup(ctx context.Context, name []string) (Table, error) {
	if len(name) == 0 {
		return nil, failure(UnknownTable, "empty table name")
	}
	key := strings.ToLower(strings.Join(name, "."))
	s.mu.RLock()
	if t, ok := s.tables[key]; ok {
		s.mu.RUnlock()
		return t, nil
	}
	if short, ok := sessionViewName(name); ok {
		if v, ok := s.tables[strings.ToLower(short)].(*View); ok && v.temporary {
			s.mu.RUnlock()
			return v, nil
		}
	}
	var metadataParent Table
	metadataName := strings.ToLower(name[len(name)-1])
	if len(name) > 1 && metadataReaders[metadataName] != nil {
		metadataParent = s.tables[strings.ToLower(strings.Join(name[:len(name)-1], "."))]
	}
	var binding catalogBinding
	var ok bool
	ident := name
	if len(name) > 1 {
		binding, ok = s.catalogs[strings.ToLower(name[0])]
		if ok {
			ident = name[1:]
		}
	}
	if !ok {
		binding, ok = s.catalogs[s.defaultCatalog]
	}
	s.mu.RUnlock()
	if parent, ok := metadataParent.(interface {
		MetadataTable(context.Context, string) (Table, error)
	}); ok {
		return parent.MetadataTable(ctx, metadataName)
	}
	if !ok {
		return nil, failure(UnknownTable, "table %s not found", strings.Join(name, "."))
	}
	if len(ident) == 1 {
		ident = append(append([]string(nil), binding.namespace...), ident...)
	}
	t, err := binding.catalog.Load(ctx, ident)
	if err != nil {
		if IsCode(err, NotFound) && len(ident) > 1 && metadataReaders[metadataName] != nil {
			parentName := ident[:len(ident)-1]
			if len(parentName) == 1 && len(binding.namespace) > 0 {
				parentName = append(append([]string(nil), binding.namespace...), parentName...)
			}
			parent, parentErr := binding.catalog.Load(ctx, parentName)
			if parentErr == nil {
				if mt, ok := parent.(interface {
					MetadataTable(context.Context, string) (Table, error)
				}); ok {
					return mt.MetadataTable(ctx, metadataName)
				}
			} else if !IsCode(parentErr, NotFound) {
				return nil, parentErr
			}
		}
		if IsCode(err, NotFound) {
			return nil, &Error{Code: UnknownTable, Message: "loading table " + strings.Join(ident, "."), Cause: err}
		}
		return nil, err
	}
	return t, nil
}

func (s *Session) newPlanner(ctx context.Context, parameters []any) (*planner, *execution, error) {
	if ctx == nil {
		return nil, nil, failure(InvalidArgument, "context is required")
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	s.mu.RLock()
	mode := s.overwriteMode
	names := &Session{tables: maps.Clone(s.tables), catalogs: maps.Clone(s.catalogs), defaultCatalog: s.defaultCatalog}
	s.mu.RUnlock()
	p := &planner{ctx: ctx, session: s, names: names, overwriteMode: mode, params: make([]any, len(parameters)), paramTypes: make([]Type, len(parameters)), now: time.Now().UTC(), resolved: make(map[string]resolvedTable)}
	for i, v := range parameters {
		p.paramTypes[i] = valueType(v)
		n, err := normalizeValue(v)
		if err != nil {
			return nil, nil, err
		}
		if p.paramTypes[i].Kind == "" {
			p.paramTypes[i] = valueType(n)
		}
		if p.paramTypes[i].Kind == "" {
			return nil, nil, failure(InvalidArgument, "cannot infer parameter %d type", i+1)
		}
		p.params[i] = n
	}
	e := &execution{ctx: ctx, params: p.params, now: p.now, budget: &queryBudget{limits: s.limits}}
	return p, e, nil
}

// Cursor streams query rows. Close it when the caller stops reading early.
type Cursor struct {
	Columns []Column
	rows    RowIterator
	closed  bool
	budget  *queryBudget
	count   int64
}

func (c *Cursor) Next() (Row, error) {
	if c.closed {
		return nil, io.EOF
	}
	r, err := c.rows.Next()
	if err == nil && c.budget != nil {
		c.count++
		err = checkLimit("result rows", c.budget.limits.MaxResultRows, c.count)
	}
	if err != nil {
		closeErr := c.Close()
		if isEOF(err) && closeErr != nil {
			return nil, closeErr
		}
		return nil, err
	}
	return r, nil
}
func (c *Cursor) Close() error {
	if c.closed {
		return nil
	}
	c.closed = true
	return c.rows.Close()
}

// Result contains the columns and rows returned by a query.
type Result struct {
	Columns []Column
	Rows    []Row
}

// Stream plans and opens a query. Parameters are referenced as $1, $2 or ?.
func (s *Session) Stream(ctx context.Context, sql string, parameters ...any) (*Cursor, error) {
	stmt, err := parse(sql)
	if err != nil {
		return nil, err
	}
	if explain, ok := stmt.(*explainStatement); ok {
		return s.explainCursor(ctx, explain.query, explain.analyze, parameters)
	}
	if inspect, ok := stmt.(*inspectStatement); ok {
		p, e, err := s.newPlanner(ctx, parameters)
		if err != nil {
			return nil, err
		}
		r, err := p.inspect(inspect, e)
		if err != nil {
			return nil, err
		}
		return &Cursor{Columns: r.Columns, rows: &sliceRows{ctx: ctx, rows: r.Rows}, budget: e.budget}, nil
	}
	if call, ok := stmt.(*callStatement); ok {
		if s.readOnly {
			return nil, failure(InvalidOperation, "procedure calls are disabled in read-only sessions")
		}
		p, e, err := s.newPlanner(ctx, parameters)
		if err != nil {
			return nil, err
		}
		r, err := p.callProcedure(call, e)
		if err != nil {
			return nil, err
		}
		return &Cursor{Columns: r.Columns, rows: &sliceRows{ctx: ctx, rows: r.Rows}, budget: e.budget}, nil
	}
	q, ok := stmt.(*query)
	if !ok {
		return nil, failure(InvalidOperation, "expected a query")
	}
	p, e, err := s.newPlanner(ctx, parameters)
	if err != nil {
		return nil, err
	}
	plan, err := p.planQuery(q, nil, nil)
	if err != nil {
		return nil, err
	}
	rows, err := plan.run(e)
	if err != nil {
		return nil, err
	}
	return &Cursor{Columns: columnsOf(plan.fields), rows: rows, budget: e.budget}, nil
}

func (s *Session) Query(ctx context.Context, sql string, parameters ...any) (*Result, error) {
	c, err := s.Stream(ctx, sql, parameters...)
	if err != nil {
		return nil, err
	}
	rows, lease, err := collectBudgeted(c, &execution{budget: c.budget})
	if err != nil {
		return nil, err
	}
	defer lease.close()
	return &Result{Columns: c.Columns, Rows: rows}, nil
}

// Exec runs a SQL write or catalog statement.
func (s *Session) Exec(ctx context.Context, sql string, parameters ...any) (*ExecResult, error) {
	if s.readOnly {
		return nil, failure(InvalidOperation, "writes and catalog changes are disabled in read-only sessions")
	}
	stmt, err := parse(sql)
	if err != nil {
		return nil, err
	}
	p, e, err := s.newPlanner(ctx, parameters)
	if err != nil {
		return nil, err
	}
	return p.execute(stmt, e)
}

type ExecResult struct {
	Operation    string
	RowsAffected int64
}
