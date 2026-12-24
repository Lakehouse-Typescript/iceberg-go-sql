package icebergsql

import (
	"context"
	"testing"
)

func TestExpressionTruthTables(t *testing.T) {
	checkQueryRows(t, "SELECT TRUE AND TRUE, TRUE AND FALSE, TRUE AND NULL, NULL AND FALSE, NULL AND TRUE, NULL AND NULL, TRUE OR NULL, FALSE OR TRUE, FALSE OR FALSE, FALSE OR NULL, NULL OR TRUE, NULL OR FALSE, NULL OR NULL, NOT TRUE, NOT FALSE, NOT NULL",
		[]Row{{true, false, nil, false, nil, nil, true, true, false, nil, true, nil, nil, false, true, nil}})
	checkQueryRows(t, "SELECT NULL IS NULL, 1 IS NOT NULL, TRUE IS TRUE, FALSE IS NOT TRUE, NULL IS UNKNOWN, NULL IS NOT FALSE, FALSE IS FALSE, TRUE IS NOT FALSE, TRUE IS NOT UNKNOWN",
		[]Row{{true, true, true, true, true, true, true, true, true}})
	checkQueryRows(t, "SELECT 1 = 1, 1 <> 2, 1 < 2, 1 <= 1, 2 > 1, 2 >= 2, NULL <=> 1, NULL <=> NULL, 1 IS DISTINCT FROM NULL, 1 IS NOT DISTINCT FROM 1, NULL IS NOT DISTINCT FROM 1",
		[]Row{{true, true, true, true, true, true, false, true, true, true, false}})
	checkQueryRows(t, "SELECT 2 BETWEEN 1 AND 3, 4 NOT BETWEEN 1 AND 3, 0 BETWEEN NULL AND -1, 0 NOT BETWEEN NULL AND -1, 0 BETWEEN NULL AND 1, 2 BETWEEN 3 AND NULL, 2 BETWEEN NULL AND NULL",
		[]Row{{true, true, false, true, nil, false, nil}})
	checkQueryRows(t, "SELECT 2 IN (1,2,NULL), 3 IN (1,2,NULL), 3 NOT IN (1,2), NULL IN (1), 2 IN (SELECT x FROM VALUES (1),(2),(NULL) t(x)), 3 NOT IN (SELECT x FROM VALUES (1),(NULL) t(x)), 1 IN (SELECT 1 WHERE FALSE)",
		[]Row{{true, nil, true, nil, true, nil, false}})
	checkQueryRows(t, "SELECT CASE 2 WHEN 1 THEN 'a' WHEN 2 THEN 'b' ELSE 'c' END, CASE WHEN NULL THEN 1 WHEN TRUE THEN 2 ELSE 3 END, CASE NULL WHEN NULL THEN 1 ELSE 2 END",
		[]Row{{"b", int64(2), int64(2)}})
	checkQueryRows(t, "SELECT 'Abc' ILIKE 'a_c', 'abc' NOT LIKE 'a_d', 'a%b' LIKE 'a!%b' ESCAPE '!', 'abc' RLIKE '^a', 'abc' NOT RLIKE '^z', 'a' || 'b', NULL || 'x'",
		[]Row{{true, true, true, true, true, "ab", nil}})
	checkQueryRows(t, "SELECT array(10,20)[0], map('a',1,'b',2)['b'], map('a',1)['z'], array(1)[NULL]",
		[]Row{{int64(10), int64(2), nil, nil}})
	checkQueryRows(t, "SELECT s.a FROM (SELECT named_struct('a', 4) AS s)", []Row{{int64(4)}})
	checkQueryRows(t, "SELECT 7 DIV 3, -7 DIV 3, -7 % 3, 5D % 2D, 1.25 + 2.50, 2.5 * 2, 5.0 / 2.0",
		[]Row{{int64(2), int64(-2), int64(-1), float64(1), mustDecimal(t, "3.75"), mustDecimal(t, "5.0"), mustDecimal(t, "2.500000")}})
	checkQueryRows(t, "SELECT FALSE AND cast('bad' as boolean), TRUE OR cast('bad' as boolean), if(TRUE, 1, cast('bad' as int)), coalesce(1, cast('bad' as int)), try_cast('bad' as int)",
		[]Row{{false, true, int64(1), int64(1), nil}})
}

func TestExpressionEvaluationErrors(t *testing.T) {
	s := NewSession()
	for _, expr := range []string{
		"-cast('bad' as int)", "NOT cast('bad' as boolean)", "cast('bad' as int) IS NULL",
		"cast('bad' as int) = 1", "1 = cast('bad' as int)",
		"TRUE AND cast('bad' as boolean)", "FALSE OR cast('bad' as boolean)",
		"cast('bad' as int) BETWEEN 1 AND 2", "1 BETWEEN cast('bad' as int) AND 2",
		"1 BETWEEN 0 AND cast('bad' as int)", "1 IN (cast('bad' as int))",
		"CASE WHEN cast('bad' as boolean) THEN 1 ELSE 2 END",
		"CASE 1 WHEN cast('bad' as int) THEN 2 ELSE 3 END",
		"CASE WHEN TRUE THEN cast('bad' as int) ELSE 1 END",
		"cast(cast('bad' as int) as string)",
		"coalesce(NULL, cast('bad' as int))", "if(TRUE, cast('bad' as int), 1)",
		"nvl2(cast('bad' as int), 1, 2)", "nullif(1, cast('bad' as int))",
		"greatest(1, cast('bad' as int))", "array(1, cast('bad' as int))",
		"struct(cast('bad' as int))", "map('x', cast('bad' as int))",
		"array(1)[cast('bad' as int)]", "cast('bad' as string) || cast(cast('bad' as int) as string)",
		"'a' LIKE cast(cast('bad' as int) as string)",
	} {
		t.Run(expr, func(t *testing.T) {
			_, err := s.Query(context.Background(), "SELECT "+expr)
			if !IsCode(err, InvalidCast) {
				t.Fatalf("got %v, want invalid cast", err)
			}
		})
	}
	for _, tc := range []struct {
		sql  string
		code ErrorCode
	}{
		{"SELECT (SELECT 1, 2)", InvalidArgument},
		{"SELECT (SELECT x FROM VALUES (1),(2) t(x))", InvalidOperation},
		{"SELECT 1 IN (SELECT 1, 2)", InvalidArgument},
		{"SELECT array(1)[2]", InvalidArgument},
		{"SELECT array(1)[-1]", InvalidArgument},
		{"SELECT 'abc' LIKE 'abc!' ESCAPE '!'", InvalidArgument},
		{"SELECT 'abc' LIKE 'abc' ESCAPE '!!'", InvalidArgument},
		{"SELECT 'abc' RLIKE '['", InvalidArgument},
		{"SELECT 9223372036854775807L + 1L", Overflow},
		{"SELECT 1 DIV 0", DivisionByZero},
		{"SELECT 1.2 / 0.0", DivisionByZero},
		{"SELECT 1.2 % 0.0", DivisionByZero},
		{"SELECT 1D % 0D", DivisionByZero},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			_, err := s.Query(context.Background(), tc.sql)
			if !IsCode(err, tc.code) {
				t.Fatalf("got %v, want %s", err, tc.code)
			}
		})
	}
}

func TestColumnResolutionAndRows(t *testing.T) {
	integer := Type{Kind: IntKind}
	record := Type{Kind: StructKind, Fields: []Column{{Name: "a", Type: integer}, {Name: "b", Type: integer}}}
	local := &scope{fields: []field{{Column: Column{Name: "r", Type: record}, qualifier: []string{"db", "t"}}}}
	for _, path := range [][]string{{"r", "b"}, {"t", "r", "b"}, {"db", "t", "r", "b"}} {
		expr, err := resolveColumn(local, path)
		if err != nil {
			t.Fatal(err)
		}
		for _, row := range []Row{{StructValue{int64(1), int64(2)}}, {[]any{int64(1), int64(2)}}} {
			got, err := expr.eval(&execution{}, row)
			if err != nil || got != int64(2) {
				t.Fatalf("%v: %v, %v", path, got, err)
			}
		}
		for _, row := range []Row{{StructValue{}}, {[]any{}}, {"bad"}, {}} {
			if _, err := expr.eval(&execution{}, row); err == nil {
				t.Fatalf("accepted invalid row %#v", row)
			}
		}
		if got, err := expr.eval(&execution{}, Row{nil}); err != nil || got != nil {
			t.Fatalf("null record: %v %v", got, err)
		}
	}
	for _, path := range [][]string{nil, {"missing"}, {"r", "c"}, {"r", "a", "c"}} {
		if _, err := resolveColumn(local, path); !IsCode(err, UnknownColumn) {
			t.Fatalf("%v: %v", path, err)
		}
	}
	outer, err := resolveColumn(&scope{parent: local}, []string{"r", "a"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := outer.eval(&execution{}, nil); !IsCode(err, InvalidOperation) {
		t.Fatalf("missing outer: %v", err)
	}
	if got, err := outer.eval(&execution{outer: []Row{{StructValue{int64(7), int64(8)}}}}, nil); err != nil || got != int64(7) {
		t.Fatalf("outer: %v %v", got, err)
	}
	if _, err := slot(1, integer).eval(&execution{}, nil); !IsCode(err, InvalidOperation) {
		t.Fatalf("slot: %v", err)
	}
}
