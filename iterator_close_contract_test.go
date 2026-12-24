package icebergsql

import (
	"context"
	"errors"
	"io"
	"reflect"
	"testing"
)

type closeFailureTable struct {
	*failingTable
	writes int
}

func (t *closeFailureTable) Apply(context.Context, Table, TableChange) error {
	t.writes++
	return nil
}

func TestOperatorsPropagateCloseFailures(t *testing.T) {
	boom := errors.New("close failed")
	for _, query := range []string{
		"SELECT x FROM broken ORDER BY x",
		"SELECT SUM(x) FROM broken",
		"SELECT (SELECT x FROM broken)",
		"SELECT EXISTS (SELECT x FROM broken)",
		"SELECT 1 IN (SELECT x FROM broken)",
		"SELECT 2 IN (SELECT x FROM broken)",
	} {
		t.Run(query, func(t *testing.T) {
			table := &failingTable{rows: []Row{{int64(1)}}, closeErr: boom}
			s := NewSession()
			if err := s.Register("broken", table); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Query(context.Background(), query); !errors.Is(err, boom) {
				t.Fatalf("got %v, want close error", err)
			}
			if table.closed != 1 {
				t.Fatalf("closed %d times, want 1", table.closed)
			}
		})
	}
}

func TestMutationsDoNotCommitAfterCloseFailure(t *testing.T) {
	boom := errors.New("close failed")
	for _, query := range []string{
		"INSERT INTO target SELECT x FROM broken",
		"UPDATE broken SET x = 2",
		"DELETE FROM broken WHERE x = 1",
		"MERGE INTO broken t USING (SELECT 1 AS x) s ON t.x = s.x WHEN MATCHED THEN DELETE",
	} {
		t.Run(query, func(t *testing.T) {
			broken := &closeFailureTable{failingTable: &failingTable{rows: []Row{{int64(1)}}, closeErr: boom}}
			target := &closeFailureTable{failingTable: &failingTable{}}
			s := NewSession()
			for name, table := range map[string]Table{"broken": broken, "target": target} {
				if err := s.Register(name, table); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := s.Exec(context.Background(), query); !errors.Is(err, boom) {
				t.Fatalf("got %v, want close error", err)
			}
			if broken.writes+target.writes != 0 || broken.closed != 1 {
				t.Fatalf("writes %d, closes %d", broken.writes+target.writes, broken.closed)
			}
		})
	}
}

func TestReadFailureTakesPrecedenceOverCloseFailure(t *testing.T) {
	readErr, closeErr := errors.New("read failed"), errors.New("close failed")
	table := &failingTable{nextErr: readErr, closeErr: closeErr}
	s := NewSession()
	if err := s.Register("broken", table); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Query(context.Background(), "SELECT x FROM broken ORDER BY x"); !errors.Is(err, readErr) {
		t.Fatalf("got %v, want read error", err)
	}
	if table.closed != 1 {
		t.Fatalf("closed %d times, want 1", table.closed)
	}
}

func TestWrappedEOFRemainsAReadFailure(t *testing.T) {
	boom := errors.New("read failed")
	for _, query := range []string{
		"SELECT x FROM broken",
		"SELECT x FROM broken ORDER BY x",
		"SELECT SUM(x) FROM broken",
		"SELECT (SELECT x FROM broken)",
	} {
		t.Run(query, func(t *testing.T) {
			table := &failingTable{rows: []Row{{int64(1)}}, nextErr: errors.Join(io.EOF, boom)}
			s := NewSession()
			if err := s.Register("broken", table); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Query(context.Background(), query); !errors.Is(err, boom) {
				t.Fatalf("got %v, want read failure", err)
			}
			if table.closed != 1 {
				t.Fatalf("closed %d times, want 1", table.closed)
			}
		})
	}

	broken := &failingTable{rows: []Row{{int64(1)}}, nextErr: errors.Join(io.EOF, boom)}
	target := &closeFailureTable{failingTable: &failingTable{}}
	s := NewSession()
	for name, table := range map[string]Table{"broken": broken, "target": target} {
		if err := s.Register(name, table); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Exec(context.Background(), "INSERT INTO target SELECT x FROM broken"); !errors.Is(err, boom) {
		t.Fatalf("got %v, want read failure", err)
	}
	if target.writes != 0 || broken.closed != 1 {
		t.Fatalf("writes %d, closes %d", target.writes, broken.closed)
	}
}

type reusedValueTable struct{}

func (reusedValueTable) Columns() []Column {
	return []Column{{Name: "x", Type: Type{Kind: BinaryKind}}}
}

func (reusedValueTable) Scan(context.Context, ScanRequest) (RowIterator, error) {
	return &reusedValueRows{row: Row{[]byte{1, 2, 3}}}, nil
}

type reusedValueRows struct {
	row  Row
	read bool
}

func (r *reusedValueRows) Next() (Row, error) {
	if r.read {
		if len(r.row) == 0 {
			return nil, failure(InvalidOperation, "missing reused value")
		}
		value, ok := r.row[0].([]byte)
		if !ok || len(value) == 0 {
			return nil, failure(InvalidOperation, "invalid reused value")
		}
		value[0] = 9
		return nil, io.EOF
	}
	r.read = true
	return r.row, nil
}

func (r *reusedValueRows) Close() error {
	if len(r.row) == 0 {
		return failure(InvalidOperation, "missing reused value")
	}
	value, ok := r.row[0].([]byte)
	if !ok || len(value) < 2 {
		return failure(InvalidOperation, "invalid reused value")
	}
	value[1] = 9
	return nil
}

func TestScalarSubqueryOwnsItsResult(t *testing.T) {
	s := NewSession()
	if err := s.Register("reused", reusedValueTable{}); err != nil {
		t.Fatal(err)
	}
	result, err := s.Query(context.Background(), "SELECT (SELECT x FROM reused)")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(result.Rows, []Row{{[]byte{1, 2, 3}}}) {
		t.Fatalf("result changed after advancing the iterator: %#v", result.Rows)
	}
}
