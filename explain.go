package icebergsql

import (
	"context"
	"fmt"
	"strings"
	"time"
)

type operatorStats struct {
	opens, rows int64
	elapsed     time.Duration
}

type executionProfile struct{ operators map[*plan]*operatorStats }

func (p *plan) run(e *execution) (RowIterator, error) {
	if e.profile == nil {
		return p.open(e)
	}
	stats := e.profile.operators[p]
	if stats == nil {
		stats = &operatorStats{}
		e.profile.operators[p] = stats
	}
	stats.opens++
	start := time.Now()
	it, err := p.open(e)
	stats.elapsed += time.Since(start)
	if err != nil {
		return nil, err
	}
	return &profileRows{RowIterator: it, stats: stats}, nil
}

type profileRows struct {
	RowIterator
	stats *operatorStats
}

func (r *profileRows) Next() (Row, error) {
	start := time.Now()
	row, err := r.RowIterator.Next()
	r.stats.elapsed += time.Since(start)
	if err == nil {
		r.stats.rows++
	}
	return row, err
}
func (r *profileRows) Close() error {
	start := time.Now()
	err := r.RowIterator.Close()
	r.stats.elapsed += time.Since(start)
	return err
}

func describePlan(root *plan, profile *executionProfile) string {
	var out strings.Builder
	var visit func(*plan, int)
	visit = func(p *plan, depth int) {
		if p == nil {
			return
		}
		out.WriteString(strings.Repeat("  ", depth))
		label := p.label
		if label == "" {
			label = "Plan"
		}
		out.WriteString(label)
		if p.detail != "" {
			fmt.Fprintf(&out, " [%s]", p.detail)
		}
		if p.scan != nil {
			cols := p.scan.table.Columns()
			if p.scan.columns != nil {
				names := make([]string, len(p.scan.columns))
				for i, n := range p.scan.columns {
					if n >= 0 && n < len(cols) {
						names[i] = cols[n].Name
					}
				}
				fmt.Fprintf(&out, " columns=[%s]", strings.Join(names, ", "))
			}
			if p.scan.filter != nil {
				fmt.Fprintf(&out, " filter=%s", p.scan.filter.Op)
			}
		}
		if profile != nil {
			if s := profile.operators[p]; s != nil {
				fmt.Fprintf(&out, " opens=%d rows=%d elapsed=%s", s.opens, s.rows, s.elapsed)
			}
		}
		out.WriteByte('\n')
		for _, child := range p.children {
			visit(child, depth+1)
		}
	}
	visit(root, 0)
	return strings.TrimSuffix(out.String(), "\n")
}

func (s *Session) explainCursor(ctx context.Context, q *query, analyze bool, parameters []any) (*Cursor, error) {
	p, e, err := s.newPlanner(ctx, parameters)
	if err != nil {
		return nil, err
	}
	start := time.Now()
	root, err := p.planQuery(q, nil, nil)
	if err != nil {
		return nil, err
	}
	planning := time.Since(start)
	var profile *executionProfile
	if analyze {
		profile = &executionProfile{operators: make(map[*plan]*operatorStats)}
		e.profile = profile
		start = time.Now()
		it, err := root.run(e)
		if err != nil {
			return nil, err
		}
		for {
			_, err := it.Next()
			if isEOF(err) {
				break
			}
			if err != nil {
				return nil, closeOnError(it, err)
			}
		}
		if err := it.Close(); err != nil {
			return nil, err
		}
		elapsed := time.Since(start)
		text := describePlan(root, profile) + fmt.Sprintf("\nPlanning=%s Execution=%s ScannedRows=%d PeakWorkingBytes=%d", planning, elapsed, e.budget.scanned, e.budget.peak)
		return explainResult(e, text), nil
	}
	return explainResult(e, describePlan(root, nil)), nil
}

func explainResult(e *execution, text string) *Cursor {
	return &Cursor{Columns: []Column{{Name: "plan", Type: Type{Kind: StringKind}}}, rows: &sliceRows{ctx: e.ctx, rows: []Row{{text}}}, budget: e.budget}
}

// Explain returns the physical plan. When analyze is true, the query is run
// and the report includes inclusive operator timings and row counts.
func (s *Session) Explain(ctx context.Context, sql string, analyze bool, parameters ...any) (string, error) {
	stmt, err := parse(sql)
	if err != nil {
		return "", err
	}
	q, ok := stmt.(*query)
	if !ok {
		return "", failure(InvalidOperation, "expected a query")
	}
	c, err := s.explainCursor(ctx, q, analyze, parameters)
	if err != nil {
		return "", err
	}
	r, err := c.Next()
	closeErr := c.Close()
	if err != nil {
		return "", err
	}
	if closeErr != nil {
		return "", closeErr
	}
	if len(r) == 0 {
		return "", failure(InvalidOperation, "explain returned an empty row")
	}
	return valueAs[string](r[0])
}
