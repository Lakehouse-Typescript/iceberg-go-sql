package icebergsql

import (
	"context"
	"errors"
	"testing"
)

func TestRecursiveIteratorFailures(t *testing.T) {
	boom := errors.New("iteration failed")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, tc := range []struct {
		name  string
		env   *execution
		input *failingRows
		step  *plan
		want  error
	}{
		{"cancel", &execution{ctx: ctx}, &failingRows{}, nil, context.Canceled},
		{"read", &execution{ctx: context.Background()}, &failingRows{nextErr: boom}, nil, boom},
		{"close", &execution{ctx: context.Background()}, &failingRows{closeErr: boom}, nil, boom},
		{"step", &execution{ctx: context.Background()}, &failingRows{rows: []Row{{int64(1)}}},
			&plan{open: func(*execution) (RowIterator, error) { return nil, boom }}, boom},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &recursiveRows{env: tc.env, input: tc.input, step: tc.step, currentLease: tc.env.lease(), seenLease: tc.env.lease()}
			if tc.name == "step" {
				if _, err := r.Next(); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := r.Next(); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
			if _, err := r.Next(); !isEOF(err) {
				t.Fatalf("closed iterator: %v", err)
			}
		})
	}
}

func TestRecursiveIteratorLimits(t *testing.T) {
	for _, limits := range []Limits{
		{MaxRecursionRows: 1}, {MaxRecursionLevels: 1}, {MaxWorkingMemoryBytes: 1},
	} {
		s, err := NewSessionWithLimits(limits)
		if err != nil {
			t.Fatal(err)
		}
		_, err = s.Query(context.Background(), "WITH RECURSIVE n(x) AS (SELECT 1 UNION SELECT x+1 FROM n WHERE x < 3) SELECT * FROM n")
		if !IsCode(err, LimitExceeded) {
			t.Errorf("%v: %v", limits, err)
		}
	}
}
