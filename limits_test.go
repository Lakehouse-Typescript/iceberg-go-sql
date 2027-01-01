package icebergsql

import (
	"errors"
	"math"
	"strings"
	"testing"
)

func TestLimitsValidate(t *testing.T) {
	for _, tc := range []struct {
		field  string
		limits Limits
	}{
		{"MaxResultRows", Limits{MaxResultRows: -7, MaxScannedRows: -1}},
		{"MaxScannedRows", Limits{MaxScannedRows: -7}},
		{"MaxWorkingMemoryBytes", Limits{MaxWorkingMemoryBytes: -7}},
		{"MaxStringBytes", Limits{MaxStringBytes: -7}},
		{"MaxRecursionLevels", Limits{MaxRecursionLevels: -7}},
		{"MaxRecursionRows", Limits{MaxRecursionRows: -7}},
		{"MaxSpillBytes", Limits{MaxSpillBytes: -7, DisableSpill: true}},
	} {
		t.Run(tc.field, func(t *testing.T) {
			check := func(err error) {
				t.Helper()
				var invalid *InvalidLimitError
				if !IsCode(err, InvalidArgument) || !errors.As(err, &invalid) {
					t.Fatalf("expected invalid limit details, got %v", err)
				}
				if invalid.Field != tc.field || invalid.Value != -7 {
					t.Fatalf("unexpected limit details: %+v", invalid)
				}
				if !strings.Contains(err.Error(), tc.field) || !strings.Contains(err.Error(), "-7") {
					t.Fatalf("unexpected limit diagnostic: %v", err)
				}
			}
			check(tc.limits.Validate())
			for _, newSession := range []func(Limits) (*Session, error){NewSessionWithLimits, NewReadOnlySessionWithLimits} {
				s, err := newSession(tc.limits)
				check(err)
				if s != nil {
					t.Fatal("invalid configuration created a session")
				}
			}
		})
	}
}

func TestLimitsValidatePreservesBudgets(t *testing.T) {
	for _, limits := range []Limits{{}, DefaultLimits(), DefaultReadOnlyLimits(), {MaxSpillBytes: math.MaxInt64, DisableSpill: true}} {
		if err := limits.Validate(); err != nil {
			t.Fatal(err)
		}
		for _, newSession := range []func(Limits) (*Session, error){NewSessionWithLimits, NewReadOnlySessionWithLimits} {
			s, err := newSession(limits)
			if err != nil {
				t.Fatal(err)
			}
			if got := s.Limits(); got != limits {
				t.Fatalf("got %+v, want %+v", got, limits)
			}
		}
	}
}

func TestLimitErrorField(t *testing.T) {
	lease := (&execution{budget: &queryBudget{limits: Limits{MaxSpillBytes: 4}}}).spillLease()
	var limit *LimitError
	if err := lease.set(5); !errors.As(err, &limit) || limit.Field() != MaxSpillBytesField || limit.Name != "spill bytes" {
		t.Fatalf("unexpected spill error: %v", err)
	}
	if got := (&LimitError{Name: "other resource"}).Field(); got != "" {
		t.Fatalf("unknown resource mapped to %q", got)
	}
}
