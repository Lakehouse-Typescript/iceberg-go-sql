package icebergsql

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

func TestWriteValidationAndAtomicity(t *testing.T) {
	s, _ := testSession(t)
	ctx := context.Background()
	before, err := s.Query(ctx, "SELECT * FROM sales ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		sql  string
		code ErrorCode
	}{
		{"INSERT INTO missing VALUES (1)", UnknownTable},
		{"INSERT INTO sales VALUES (1, 'A')", InvalidArgument},
		{"INSERT INTO sales (id, ID) VALUES (1, 2)", InvalidArgument},
		{"INSERT INTO sales (missing) VALUES (1)", UnknownColumn},
		{"INSERT INTO sales (id) VALUES (NULL)", InvalidArgument},
		{"INSERT INTO sales VALUES (6, 'A', 2), (7, 'B')", InvalidArgument},
		{"INSERT INTO sales VALUES (6, 'A', 2), (7, 'B', 1 / 0)", DivisionByZero},
		{"UPDATE missing SET id = 1", UnknownTable},
		{"UPDATE sales SET absent = 1", UnknownColumn},
		{"UPDATE sales SET id = 1, ID = 2", InvalidArgument},
		{"UPDATE sales SET id.x = 1", InvalidArgument},
		{"UPDATE sales SET id = NULL", InvalidArgument},
		{"UPDATE sales SET amount = 1 WHERE 3", InvalidArgument},
		{"UPDATE sales SET amount = 1 WHERE absent > 0", UnknownColumn},
		{"UPDATE sales SET amount = 1 WHERE 1 / (id - 2) > 0", DivisionByZero},
		{"DELETE FROM missing", UnknownTable},
		{"DELETE FROM sales WHERE 3", InvalidArgument},
		{"DELETE FROM sales WHERE absent > 0", UnknownColumn},
		{"DELETE FROM sales WHERE 1 / (id - 2) > 0", DivisionByZero},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			if _, err := s.Exec(ctx, tc.sql); !IsCode(err, tc.code) {
				t.Fatalf("got %v, want %s", err, tc.code)
			}
		})
	}
	after, err := s.Query(ctx, "SELECT * FROM sales ORDER BY id")
	if err != nil || !reflect.DeepEqual(after.Rows, before.Rows) {
		t.Fatalf("failed writes changed the table: %#v, %v", after, err)
	}

	readonly := &failingTable{rows: []Row{{int64(1)}}}
	if err := s.Register("readonly", readonly); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{"INSERT INTO readonly VALUES (1)", "UPDATE readonly SET x = 2", "DELETE FROM readonly"} {
		if _, err := s.Exec(ctx, sql); !IsCode(err, InvalidOperation) {
			t.Errorf("%s: got %v", sql, err)
		}
	}
}

func TestNestedAssignments(t *testing.T) {
	inner := Type{Kind: StructKind, Fields: []Column{{Name: "x", Type: Type{Kind: IntKind}, Nullable: true}}}
	outer := Type{Kind: StructKind, Fields: []Column{{Name: "inner", Type: inner, Nullable: true}}}
	table, err := NewMemoryTable([]Column{
		{Name: "id", Type: Type{Kind: IntKind}},
		{Name: "data", Type: outer, Nullable: true},
	}, []Row{{int64(1), StructValue{StructValue{int64(2)}}}, {int64(2), nil}})
	if err != nil {
		t.Fatal(err)
	}
	s := NewSession()
	if err := s.Register("items", table); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	r, err := s.Exec(ctx, "UPDATE items AS t SET t.data.inner.x = 9 WHERE t.id = 1")
	if err != nil || r.RowsAffected != 1 {
		t.Fatalf("update: %#v, %v", r, err)
	}
	got, err := s.Query(ctx, "SELECT data.inner.x FROM items WHERE id = 1")
	if err != nil || !reflect.DeepEqual(got.Rows, []Row{{int64(9)}}) {
		t.Fatalf("updated value: %#v, %v", got, err)
	}
	for _, tc := range []struct {
		sql  string
		code ErrorCode
	}{
		{"UPDATE items SET data.inner.x = 1 WHERE id = 2", InvalidArgument},
		{"UPDATE items SET data.nope = 1", UnknownColumn},
		{"UPDATE items SET data = NULL, data.inner.x = 1", InvalidArgument},
		{"UPDATE items SET data.inner.x = 1, data = NULL", InvalidArgument},
	} {
		if _, err := s.Exec(ctx, tc.sql); !IsCode(err, tc.code) {
			t.Errorf("%s: got %v, want %s", tc.sql, err, tc.code)
		}
	}
}

func TestMergeActionsAndValidation(t *testing.T) {
	s, _ := testSession(t)
	ctx := context.Background()
	incoming, err := NewMemoryTable([]Column{
		{Name: "id", Type: Type{Kind: IntKind}},
		{Name: "dept", Type: Type{Kind: StringKind}},
		{Name: "amount", Type: Type{Kind: IntKind}, Nullable: true},
	}, []Row{{int64(1), "Z", int64(30)}, {int64(8), "D", int64(8)}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Register("incoming", incoming); err != nil {
		t.Fatal(err)
	}
	r, err := s.Exec(ctx, "MERGE INTO sales t USING incoming s ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT * WHEN NOT MATCHED BY SOURCE AND t.id = 2 THEN DELETE")
	if err != nil || r.RowsAffected != 3 {
		t.Fatalf("merge: %#v, %v", r, err)
	}
	got, err := s.Query(ctx, "SELECT id, dept, amount FROM sales WHERE id IN (1,2,8) ORDER BY id")
	if err != nil || !reflect.DeepEqual(got.Rows, []Row{{int64(1), "Z", int64(30)}, {int64(8), "D", int64(8)}}) {
		t.Fatalf("merged rows: %#v, %v", got, err)
	}
	// A non-equality condition uses the general matching path.
	r, err = s.Exec(ctx, "MERGE INTO sales t USING incoming s ON t.id + 0 = s.id WHEN MATCHED AND s.amount > 10 THEN UPDATE SET amount = s.amount + 1 WHEN NOT MATCHED BY TARGET THEN INSERT (id, dept) VALUES (s.id, s.dept)")
	if err != nil || r.RowsAffected != 1 {
		t.Fatalf("general merge: %#v, %v", r, err)
	}
	for _, sql := range []string{
		"MERGE INTO missing t USING incoming s ON t.id = s.id WHEN MATCHED THEN DELETE",
		"MERGE INTO sales t USING missing s ON t.id = s.id WHEN MATCHED THEN DELETE",
		"MERGE INTO sales t USING incoming s ON 3 WHEN MATCHED THEN DELETE",
		"MERGE INTO sales t USING incoming s ON t.id = s.id WHEN MATCHED AND 3 THEN DELETE",
		"MERGE INTO sales t USING incoming s ON t.id = s.id WHEN MATCHED THEN INSERT *",
		"MERGE INTO sales t USING incoming s ON t.id = s.id WHEN NOT MATCHED THEN DELETE",
		"MERGE INTO sales t USING incoming s ON t.id = s.id WHEN NOT MATCHED BY SOURCE THEN INSERT *",
		"MERGE INTO sales t USING incoming s ON t.id = s.id WHEN MATCHED THEN UPDATE SET absent = 1",
		"MERGE INTO sales t USING incoming s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (absent) VALUES (1)",
		"MERGE INTO sales t USING incoming s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (missing)",
		"MERGE INTO sales t USING (SELECT id FROM incoming) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET *",
		"MERGE INTO sales t USING (SELECT id FROM incoming) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *",
		"MERGE INTO sales t USING (SELECT 1 AS id UNION ALL SELECT 1) s ON t.id = s.id WHEN MATCHED THEN DELETE",
		"MERGE INTO sales t USING incoming s ON t.id = s.id WHEN MATCHED AND 1 / 0 > 1 THEN DELETE",
		"MERGE INTO sales t USING incoming s ON t.id = s.id WHEN MATCHED THEN UPDATE SET amount = 1 / 0",
		"MERGE INTO sales t USING (SELECT 99 AS id) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id, dept) VALUES (s.id, 1 / 0)",
	} {
		t.Run(sql, func(t *testing.T) {
			if _, err := s.Exec(ctx, sql); err == nil {
				t.Fatalf("accepted %s", sql)
			}
		})
	}
}

func TestStructFieldAndRowAlignment(t *testing.T) {
	for _, tc := range []struct {
		value any
		path  []int
	}{
		{nil, []int{0}}, {"text", []int{0}}, {StructValue{int64(1)}, nil},
		{StructValue{int64(1)}, []int{1}}, {StructValue{nil}, []int{0, 0}},
	} {
		if err := setStructField(tc.value, tc.path, int64(9)); !IsCode(err, InvalidArgument) {
			t.Errorf("%#v %v: got %v", tc.value, tc.path, err)
		}
	}
	v := []any{[]any{int64(1)}}
	if err := setStructField(v, []int{0, 0}, int64(9)); err != nil || testType[[]any](t, v[0])[0] != int64(9) {
		t.Fatalf("nested array: %#v, %v", v, err)
	}
	cols := []Column{{Name: "id", Type: Type{Kind: IntKind}}}
	if _, err := alignRow(cols, []int{0}, nil); !IsCode(err, InvalidArgument) {
		t.Fatalf("alignment: %v", err)
	}
}

type rejectingWriteTable struct {
	*failingTable
	err error
}

func (t *rejectingWriteTable) Apply(context.Context, Table, TableChange) error { return t.err }

func TestWritePropagatesStorageFailures(t *testing.T) {
	boom := errors.New("write failed")
	for _, sql := range []string{
		"INSERT INTO broken VALUES (2)",
		"UPDATE broken SET x = 2",
		"DELETE FROM broken",
		"MERGE INTO broken t USING (SELECT 1 AS x) s ON t.x = s.x WHEN MATCHED THEN DELETE",
	} {
		t.Run(sql, func(t *testing.T) {
			s := NewSession()
			table := &rejectingWriteTable{failingTable: &failingTable{rows: []Row{{int64(1)}}}, err: boom}
			if err := s.Register("broken", table); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Exec(context.Background(), sql); !errors.Is(err, boom) {
				t.Fatalf("got %v", err)
			}
		})
	}
}
