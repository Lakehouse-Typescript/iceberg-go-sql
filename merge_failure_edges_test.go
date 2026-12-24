package icebergsql

import (
	"context"
	"testing"
)

func TestMergeExpressionFailuresAreAtomic(t *testing.T) {
	for _, sql := range []string{
		"MERGE INTO target t USING source s ON t.x = s.x WHEN MATCHED AND cast('bad' as boolean) THEN DELETE",
		"MERGE INTO target t USING source s ON t.x = s.x WHEN NOT MATCHED BY SOURCE AND cast('bad' as boolean) THEN DELETE",
		"MERGE INTO target t USING source s ON t.x = s.x WHEN NOT MATCHED AND cast('bad' as boolean) THEN INSERT (x) VALUES (s.x)",
		"MERGE INTO target t USING source s ON t.x = s.x WHEN NOT MATCHED THEN INSERT (x) VALUES (1 / 0)",
		"MERGE INTO target t USING source s ON t.x = s.x WHEN MATCHED THEN UPDATE SET x = 1 / 0",
	} {
		t.Run(sql, func(t *testing.T) {
			s := NewSession()
			cols := []Column{{Name: "x", Type: Type{Kind: IntKind}}}
			target, err := NewMemoryTable(cols, []Row{{int64(1)}, {int64(2)}})
			if err != nil {
				t.Fatal(err)
			}
			source, err := NewMemoryTable(cols, []Row{{int64(1)}, {int64(3)}})
			if err != nil {
				t.Fatal(err)
			}
			if err := s.Register("target", target); err != nil {
				t.Fatal(err)
			}
			if err := s.Register("source", source); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Exec(context.Background(), sql); err == nil {
				t.Fatal("expected an error")
			}
			res, err := s.Query(context.Background(), "SELECT sum(x) FROM target")
			if err != nil || len(res.Rows) != 1 || res.Rows[0][0] != int64(3) {
				t.Fatalf("target changed: %#v, %v", res, err)
			}
		})
	}
}
