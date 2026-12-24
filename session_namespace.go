package icebergsql

import (
	"context"
	"strings"

	icebergcatalog "github.com/apache/iceberg-go/catalog"
	icebergtable "github.com/apache/iceberg-go/table"
)

// NamespaceLookup checks whether a catalog namespace exists.
type NamespaceLookup interface {
	NamespaceExists(context.Context, []string) (bool, error)
}

func (c *IcebergCatalog) NamespaceExists(ctx context.Context, name []string) (bool, error) {
	if c == nil || c.catalog == nil {
		return false, failure(InvalidArgument, "Iceberg catalog is required")
	}
	ns, ok := icebergCapability[icebergcatalog.NamespaceCatalog](c.catalog)
	if !ok {
		return false, failure(Unsupported, "catalog does not check namespaces")
	}
	exists, err := ns.CheckNamespaceExists(ctx, icebergtable.Identifier(name))
	return exists, catalogError(err)
}

func (p *planner) useNamespace(s *useStatement, e *execution) (*ExecResult, error) {
	name := s.name
	catalog := p.names.defaultCatalog
	if s.catalog {
		if len(name) != 1 {
			return nil, failure(InvalidArgument, "USE CATALOG requires one catalog name")
		}
		catalog = strings.ToLower(name[0])
	} else if len(name) > 1 {
		if _, ok := p.names.catalogs[strings.ToLower(name[0])]; ok {
			catalog, name = strings.ToLower(name[0]), name[1:]
		}
	}
	binding, ok := p.names.catalogs[catalog]
	if !ok {
		return nil, failure(NotFound, "catalog %s not found", catalog)
	}
	namespace := binding.defaultNamespace
	if !s.catalog {
		lookup, ok := binding.catalog.(NamespaceLookup)
		if !ok {
			return nil, failure(Unsupported, "catalog does not check namespaces")
		}
		exists, err := lookup.NamespaceExists(e.ctx, name)
		if err != nil {
			return nil, err
		}
		if !exists {
			return nil, failure(NotFound, "namespace %s not found", strings.Join(name, "."))
		}
		namespace = name
	}
	p.session.mu.Lock()
	binding.namespace = append([]string(nil), namespace...)
	p.session.catalogs[catalog] = binding
	p.session.defaultCatalog = catalog
	p.session.mu.Unlock()
	return &ExecResult{Operation: "use"}, nil
}
