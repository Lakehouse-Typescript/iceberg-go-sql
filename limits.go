package icebergsql

import (
	"math"
)

// Limits controls resources consumed by each statement. Zero disables a limit.
// Start with DefaultLimits to retain the defaults for the other settings.
type Limits struct {
	MaxResultRows         int64
	MaxScannedRows        int64
	MaxWorkingMemoryBytes int64
	MaxStringBytes        int64
	MaxRecursionLevels    int64
	MaxRecursionRows      int64
	MaxSpillBytes         int64
	SpillDirectory        string
	DisableSpill          bool
}

func DefaultLimits() Limits {
	return Limits{MaxWorkingMemoryBytes: 256 << 20, MaxStringBytes: 1 << 20, MaxRecursionLevels: 100, MaxRecursionRows: 1_000_000, MaxSpillBytes: 1 << 30}
}

// DefaultReadOnlyLimits returns independent budgets for a read-only session.
// Adjust individual fields before calling NewReadOnlySessionWithLimits.
func DefaultReadOnlyLimits() Limits {
	limits := DefaultLimits()
	limits.MaxResultRows = 10_000
	limits.MaxScannedRows = 1_000_000
	return limits
}

func (l Limits) validate() error {
	for _, n := range []int64{l.MaxResultRows, l.MaxScannedRows, l.MaxWorkingMemoryBytes, l.MaxStringBytes, l.MaxRecursionLevels, l.MaxRecursionRows, l.MaxSpillBytes} {
		if n < 0 {
			return failure(InvalidArgument, "resource limits must be nonnegative")
		}
	}
	return nil
}

type queryBudget struct {
	limits                Limits
	scanned, memory, peak int64
	spill                 int64
}

func checkLimit(name string, limit, actual int64) error {
	if limit > 0 && actual > limit {
		return &LimitError{Name: name, Limit: limit, Actual: actual}
	}
	return nil
}

func (e *execution) checkValue(v any) error {
	if e == nil || e.budget == nil {
		return nil
	}
	var n int
	switch x := v.(type) {
	case string:
		n = len(x)
	case []byte:
		n = len(x)
	case Geometry:
		n = len(x)
	case Geography:
		n = len(x)
	case Variant:
		n = len(x.Bytes()) + len(x.Metadata().Bytes())
	default:
		return nil
	}
	return checkLimit("string bytes", e.budget.limits.MaxStringBytes, int64(n))
}

func (e *execution) checkStringSize(base, count, growth int64) error {
	if growth < 0 {
		growth = 0
	}
	if base < 0 || count < 0 || growth > 0 && count > (math.MaxInt64-base)/growth {
		return &LimitError{Name: "string bytes", Limit: math.MaxInt64, Actual: math.MaxInt64}
	}
	limit := int64(0)
	if e != nil && e.budget != nil {
		limit = e.budget.limits.MaxStringBytes
	}
	return checkLimit("string bytes", limit, base+count*growth)
}

type memoryLease struct {
	budget *queryBudget
	bytes  int64
	closed bool
}

func (e *execution) lease() *memoryLease {
	if e == nil {
		return &memoryLease{}
	}
	return &memoryLease{budget: e.budget}
}
func (l *memoryLease) add(n int64) error {
	if l == nil || l.budget == nil || n <= 0 {
		return nil
	}
	if n > math.MaxInt64-l.budget.memory {
		return &LimitError{Name: "working memory bytes", Limit: l.budget.limits.MaxWorkingMemoryBytes, Actual: math.MaxInt64}
	}
	total := l.budget.memory + n
	if err := checkLimit("working memory bytes", l.budget.limits.MaxWorkingMemoryBytes, total); err != nil {
		return err
	}
	l.budget.memory = total
	l.budget.peak = max(l.budget.peak, total)
	l.bytes += n
	return nil
}
func (l *memoryLease) close() {
	if l == nil || l.closed {
		return
	}
	l.closed = true
	if l.budget != nil {
		l.budget.memory -= l.bytes
	}
}

type spillLease struct {
	budget *queryBudget
	bytes  int64
}

func (e *execution) spillLease() *spillLease {
	if e == nil {
		return &spillLease{}
	}
	return &spillLease{budget: e.budget}
}

func (l *spillLease) set(n int64) error {
	if l.budget == nil {
		return nil
	}
	other := l.budget.spill - l.bytes
	if n < 0 || n > math.MaxInt64-other {
		return &LimitError{Name: "spill bytes", Limit: l.budget.limits.MaxSpillBytes, Actual: math.MaxInt64}
	}
	if err := checkLimit("spill bytes", l.budget.limits.MaxSpillBytes, other+n); err != nil {
		return err
	}
	l.budget.spill, l.bytes = other+n, n
	return nil
}

func (l *spillLease) close() {
	if l != nil && l.budget != nil {
		l.budget.spill -= l.bytes
		l.bytes = 0
	}
}

func estimateValue(v any, depth int) int64 {
	if depth > 64 {
		return 64
	}
	switch x := v.(type) {
	case nil:
		return 0
	case string:
		return 16 + int64(len(x))
	case []byte:
		return 24 + int64(len(x))
	case Geometry:
		return 24 + int64(len(x))
	case Geography:
		return 24 + int64(len(x))
	case Variant:
		return 48 + int64(len(x.Bytes())+len(x.Metadata().Bytes()))
	case Decimal:
		return 40
	case []any:
		n := int64(24 + 16*len(x))
		for _, a := range x {
			n += estimateValue(a, depth+1)
		}
		return n
	case StructValue:
		return estimateValue([]any(x), depth+1)
	case MapValue:
		n := int64(24 + 32*len(x))
		for _, a := range x {
			n += estimateValue(a.Key, depth+1) + estimateValue(a.Value, depth+1)
		}
		return n
	default:
		return 16
	}
}
func estimateRow(r Row) int64 { return 24 + estimateValue([]any(r), 0) }

type leasedRows struct {
	RowIterator
	lease *memoryLease
}

func (r *leasedRows) Close() error {
	err := r.RowIterator.Close()
	r.lease.close()
	return err
}

func collectBudgeted(it RowIterator, e *execution) ([]Row, *memoryLease, error) {
	lease := e.lease()
	var rows []Row
	for {
		row, err := it.Next()
		if isEOF(err) {
			if err := it.Close(); err != nil {
				lease.close()
				return nil, nil, err
			}
			return rows, lease, nil
		}
		if err != nil {
			_ = it.Close()
			lease.close()
			return nil, nil, err
		}
		if err = lease.add(estimateRow(row)); err != nil {
			_ = it.Close()
			lease.close()
			return nil, nil, err
		}
		rows = append(rows, copyRow(row))
	}
}

type scannedRows struct {
	RowIterator
	budget *queryBudget
}

func (r *scannedRows) Next() (Row, error) {
	row, err := r.RowIterator.Next()
	if err != nil || r.budget == nil {
		return row, err
	}
	r.budget.scanned++
	if err := checkLimit("scanned rows", r.budget.limits.MaxScannedRows, r.budget.scanned); err != nil {
		return nil, err
	}
	return row, nil
}
