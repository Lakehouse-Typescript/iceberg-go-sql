package icebergsql

import (
	"context"
	"strings"
)

// ProcedureArgument is a positional or named SQL procedure argument.
type ProcedureArgument struct {
	Name  string
	Value any
}

// ProcedureCall contains the evaluated arguments and catalog context.
type ProcedureCall struct {
	Name             string
	Catalog          string
	DefaultNamespace []string
	Arguments        []ProcedureArgument
}

// ProcedureCatalog implements catalog-specific SQL procedures.
type ProcedureCatalog interface {
	CallProcedure(context.Context, ProcedureCall) (*Result, error)
}

func (p *planner) callProcedure(s *callStatement, e *execution) (*Result, error) {
	name := s.name
	var catalogName string
	switch len(name) {
	case 1:
	case 2:
		if !equalName(name[0], "system") {
			return nil, failure(InvalidArgument, "procedure namespace must be system")
		}
	case 3:
		catalogName = strings.ToLower(name[0])
		if !equalName(name[1], "system") {
			return nil, failure(InvalidArgument, "procedure namespace must be system")
		}
	default:
		return nil, failure(InvalidArgument, "invalid procedure name")
	}
	p.names.mu.RLock()
	if catalogName == "" {
		catalogName = p.names.defaultCatalog
	}
	binding, ok := p.names.catalogs[catalogName]
	p.names.mu.RUnlock()
	if !ok {
		return nil, failure(NotFound, "catalog %s not found", catalogName)
	}
	provider, ok := binding.catalog.(ProcedureCatalog)
	if !ok {
		return nil, failure(Unsupported, "catalog does not support procedures")
	}
	call := ProcedureCall{Name: strings.ToLower(name[len(name)-1]), Catalog: catalogName, DefaultNamespace: append([]string(nil), binding.namespace...)}
	for _, arg := range s.args {
		expr, err := p.bind(arg.value, bindContext{})
		if err != nil {
			return nil, err
		}
		value, err := expr.eval(e, nil)
		if err != nil {
			return nil, err
		}
		call.Arguments = append(call.Arguments, ProcedureArgument{Name: strings.ToLower(arg.name), Value: value})
	}
	return provider.CallProcedure(e.ctx, call)
}

func procedureArguments(call ProcedureCall, names []string, required int) (map[string]any, error) {
	args := make(map[string]any, len(call.Arguments))
	position := 0
	named := false
	for _, arg := range call.Arguments {
		name := strings.ToLower(arg.Name)
		if name == "" {
			if named || position >= len(names) {
				return nil, failure(InvalidArgument, "invalid positional argument for %s", call.Name)
			}
			name = names[position]
			position++
		} else {
			named = true
		}
		found := false
		for _, allowed := range names {
			if name == allowed {
				found = true
				break
			}
		}
		if !found {
			return nil, failure(InvalidArgument, "unknown argument %s for %s", name, call.Name)
		}
		if _, exists := args[name]; exists {
			return nil, failure(InvalidArgument, "duplicate argument %s", name)
		}
		args[name] = arg.Value
	}
	for _, name := range names[:required] {
		if args[name] == nil {
			return nil, failure(InvalidArgument, "argument %s is required", name)
		}
	}
	return args, nil
}

func parseTableIdentifier(name string) (parts []string, err error) {
	tokens, err := lex(name)
	if err != nil {
		return nil, err
	}
	p := &parser{sql: name, tokens: tokens}
	defer func() {
		if r := recover(); r != nil {
			if f, ok := r.(parseFailure); ok {
				parts, err = nil, f.err
			} else {
				panic(r)
			}
		}
	}()
	parts = p.path()
	if p.peek().kind != tokenEOF {
		p.fail("unexpected token in table identifier")
	}
	return parts, nil
}
