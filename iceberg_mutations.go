package icebergsql

import (
	"context"
	"strings"

	"github.com/apache/iceberg-go"
)

func mutationColumnSupports(kind Kind, op string, value any) bool {
	if kind != IntKind && kind != LongKind && kind != StringKind {
		return false
	}
	if op == "IS NULL" || op == "IS NOT NULL" {
		return true
	}
	if kind == StringKind {
		_, ok := value.(string)
		return ok && (op == "=" || op == "<=>" || op == "<>" || op == "!=")
	}
	_, ok := value.(int64)
	switch op {
	case "=", "<=>", "<>", "!=", "<", "<=", ">", ">=":
		return ok
	default:
		return false
	}
}

func icebergMutationFilter(p *Predicate, columns []Column) iceberg.BooleanExpression {
	if p == nil {
		return nil
	}
	if p.Op == "AND" || p.Op == "OR" {
		if len(p.Children) < 2 {
			return nil
		}
		parts := make([]iceberg.BooleanExpression, len(p.Children))
		for i, child := range p.Children {
			parts[i] = icebergMutationFilter(child, columns)
			if parts[i] == nil {
				return nil
			}
		}
		if p.Op == "AND" {
			return iceberg.NewAnd(parts[0], parts[1], parts[2:]...)
		}
		return iceberg.NewOr(parts[0], parts[1], parts[2:]...)
	}
	if p.Column < 0 || p.Column >= len(columns) {
		return nil
	}
	column := columns[p.Column]
	if !mutationColumnSupports(column.Type.Kind, p.Op, p.Value) || strings.Contains(column.Name, ".") {
		return nil
	}
	filter := icebergFilter(p, columns)
	if filter == nil || p.Op == "IS NULL" || p.Op == "IS NOT NULL" {
		return filter
	}
	// Iceberg comparisons can match nulls differently from SQL. Exclude
	// them explicitly before using the predicate to remove data.
	return iceberg.NewAnd(iceberg.NotNull(iceberg.Reference(columns[p.Column].Name)), filter)
}

func (p *planner) filteredMutation(w WritableTable, input *plan, where *expression) *Predicate {
	if _, ok := w.(*IcebergTable); !ok || input.scan == nil {
		return nil
	}
	filter := exactMutationPredicate(where, input.fields, p.params)
	if icebergMutationFilter(filter, columnsOf(input.fields)) == nil {
		return nil
	}
	input.scan.filter = filter
	return filter
}

func applyMutation(ctx context.Context, w WritableTable, snapshot Table, filter *Predicate, rows []Row) error {
	if filter == nil {
		return w.Apply(ctx, snapshot, TableChange{Mode: ReplaceRows, Rows: rows})
	}
	if table, ok := w.(*IcebergTable); ok {
		return table.apply(ctx, snapshot, TableChange{Mode: ReplaceRows, Rows: rows}, filter)
	}
	return failure(InvalidOperation, "filtered mutations require an Iceberg table")
}
