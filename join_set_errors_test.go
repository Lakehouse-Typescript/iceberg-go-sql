package icebergsql

import (
	"context"
	"errors"
	"testing"
)

func TestJoinAndSetInputFailures(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("input failed")
	for _, tc := range []struct {
		name, sql   string
		left, right failingTable
	}{
		{"join right open", "SELECT * FROM a JOIN b ON a.x = b.x", failingTable{}, failingTable{openErr: boom}},
		{"join right read", "SELECT * FROM a JOIN b ON a.x = b.x", failingTable{}, failingTable{nextErr: boom}},
		{"join right close", "SELECT * FROM a JOIN b ON a.x = b.x", failingTable{}, failingTable{closeErr: boom}},
		{"join left open", "SELECT * FROM a JOIN b ON a.x = b.x", failingTable{openErr: boom}, failingTable{rows: []Row{{int64(1)}}}},
		{"join left read", "SELECT * FROM a JOIN b ON a.x = b.x", failingTable{nextErr: boom}, failingTable{rows: []Row{{int64(1)}}}},
		{"union left open", "SELECT x FROM a UNION ALL SELECT x FROM b", failingTable{openErr: boom}, failingTable{}},
		{"union right open", "SELECT x FROM a UNION ALL SELECT x FROM b", failingTable{}, failingTable{openErr: boom}},
		{"intersect left open", "SELECT x FROM a INTERSECT SELECT x FROM b", failingTable{openErr: boom}, failingTable{rows: []Row{{int64(1)}}}},
		{"except right close", "SELECT x FROM a EXCEPT SELECT x FROM b", failingTable{}, failingTable{closeErr: boom}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := NewSession()
			if err := s.Register("a", &tc.left); err != nil {
				t.Fatal(err)
			}
			if err := s.Register("b", &tc.right); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Query(ctx, tc.sql); !errors.Is(err, boom) {
				t.Fatalf("got %v", err)
			}
		})
	}
}

func TestJoinCoercionAndEvaluationFailures(t *testing.T) {
	for _, tc := range []struct {
		name, sql   string
		left, right []Row
		code        ErrorCode
	}{
		{"right key", "SELECT * FROM a JOIN b ON a.x = b.x", []Row{{int64(1)}}, []Row{{"bad"}}, InvalidCast},
		{"left key", "SELECT * FROM a JOIN b USING (x)", []Row{{"bad"}}, []Row{{int64(1)}}, InvalidCast},
		{"condition", "SELECT * FROM a JOIN b ON 1 / (a.x - b.x) > 0", []Row{{int64(1)}}, []Row{{int64(1)}}, DivisionByZero},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := NewSession()
			for name, rows := range map[string][]Row{"a": tc.left, "b": tc.right} {
				if err := s.Register(name, &failingTable{rows: rows}); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := s.Query(context.Background(), tc.sql); !IsCode(err, tc.code) {
				t.Fatalf("got %v, want %s", err, tc.code)
			}
		})
	}
	if _, _, err := makeJoinKey(Row{"bad"}, []joinKey{{left: 0, typ: Type{Kind: IntKind}}}, true); !IsCode(err, InvalidCast) {
		t.Fatalf("invalid key: %v", err)
	}
	key, ok, err := makeJoinKey(Row{nil}, []joinKey{{left: 0, typ: Type{Kind: IntKind}, nullSafe: true}}, true)
	if err != nil || !ok || key == "" {
		t.Fatalf("null-safe key: %q, %t, %v", key, ok, err)
	}
}

func TestJoinAndSetMemoryLimits(t *testing.T) {
	for _, sql := range []string{
		"SELECT * FROM VALUES (1) a(x) JOIN VALUES (1) b(x) ON a.x = b.x",
		"SELECT x FROM VALUES (1),(2) a(x) INTERSECT SELECT x FROM VALUES (1),(2) b(x)",
		"SELECT x FROM VALUES (1),(2) a(x) EXCEPT SELECT x FROM VALUES (3) b(x)",
	} {
		s, err := NewSessionWithLimits(Limits{MaxWorkingMemoryBytes: 60})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Query(context.Background(), sql); !IsCode(err, LimitExceeded) {
			t.Errorf("%s: %v", sql, err)
		}
	}
	s, err := NewSessionWithLimits(Limits{MaxWorkingMemoryBytes: 100})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Query(context.Background(), "SELECT * FROM VALUES (1) a(x) JOIN VALUES (1) b(x) ON a.x = b.x"); !IsCode(err, LimitExceeded) {
		t.Fatalf("join index memory: %v", err)
	}
}
