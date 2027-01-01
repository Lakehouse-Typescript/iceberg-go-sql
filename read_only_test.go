package icebergsql

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
)

func TestReadOnlySession(t *testing.T) {
	ctx := context.Background()
	limits := DefaultLimits()
	limits.MaxResultRows = 2
	limits.MaxScannedRows = 2
	s, err := NewReadOnlySessionWithLimits(limits)
	if err != nil {
		t.Fatal(err)
	}
	table, err := NewMemoryTable([]Column{{Name: "id", Type: Type{Kind: LongKind}}}, []Row{{int64(1)}, {int64(2)}, {int64(3)}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Register("events", table); err != nil {
		t.Fatal(err)
	}
	result, err := s.Query(ctx, "SELECT 1")
	if err != nil || !reflect.DeepEqual(result.Rows, []Row{{int64(1)}}) {
		t.Fatalf("query: %#v, %v", result, err)
	}
	if _, err := s.Explain(ctx, "SELECT id FROM events", false); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"INSERT INTO events VALUES (4)",
		"UPDATE events SET id = 4",
		"DELETE FROM events",
		"CREATE TABLE other (id BIGINT)",
		"USE NAMESPACE db",
		"CALL system.expire_snapshots('db.events')",
	} {
		if _, err := s.Exec(ctx, sql); !IsCode(err, InvalidOperation) {
			t.Errorf("Exec(%q): %v", sql, err)
		}
	}
	for _, sql := range []string{"CALL system.expire_snapshots('db.events')", "DELETE FROM events"} {
		if _, err := s.Query(ctx, sql); !IsCode(err, InvalidOperation) {
			t.Errorf("Query(%q): %v", sql, err)
		}
	}
	for _, sql := range []string{"SELECT id FROM events", "SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3"} {
		_, err := s.Query(ctx, sql)
		var limit *LimitError
		if !errors.As(err, &limit) {
			t.Errorf("Query(%q): expected a limit error, got %v", sql, err)
		}
	}
	defaults := NewReadOnlySession()
	if !defaults.readOnly || defaults.limits.MaxResultRows != 10_000 || defaults.limits.MaxScannedRows != 1_000_000 {
		t.Fatalf("read-only defaults: %#v", defaults.limits)
	}
	limits.MaxScannedRows = -1
	if _, err := NewReadOnlySessionWithLimits(limits); !IsCode(err, InvalidArgument) {
		t.Fatalf("invalid limits: %v", err)
	}
	writer := NewSession()
	if err := writer.Register("events", table); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Exec(ctx, "INSERT INTO events VALUES (4)"); err != nil {
		t.Fatalf("write session: %v", err)
	}
}

func TestReadOnlySessionConcurrentSnapshots(t *testing.T) {
	ctx := context.Background()
	table, err := NewMemoryTable([]Column{{Name: "id", Type: Type{Kind: LongKind}}}, []Row{{int64(1)}})
	if err != nil {
		t.Fatal(err)
	}
	reader, writer := NewReadOnlySession(), NewSession()
	for _, s := range []*Session{reader, writer} {
		if err := s.Register("events", table); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	errs := make(chan error, 9)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for id := int64(2); id <= 16; id++ {
			if _, err := writer.Exec(ctx, "INSERT INTO events VALUES ($1)", id); err != nil {
				errs <- err
				return
			}
		}
	}()
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 10 {
				result, err := reader.Query(ctx, "SELECT COUNT(*), MIN(id), MAX(id) FROM events")
				if err != nil {
					errs <- err
					return
				}
				row := result.Rows[0]
				if row[0] != row[2] || row[1] != int64(1) {
					errs <- failure(Conflict, "inconsistent snapshot %v", row)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func TestReadOnlyLimitOverrides(t *testing.T) {
	limits := DefaultReadOnlyLimits()
	limits.MaxResultRows = 1
	session, err := NewReadOnlySessionWithLimits(limits)
	if err != nil {
		t.Fatal(err)
	}
	want := NewReadOnlySession().Limits()
	if want.MaxResultRows != 10_000 || want.MaxScannedRows != 1_000_000 {
		t.Fatal("default row budgets changed")
	}
	want.MaxResultRows = 1
	if session.Limits() != want || !session.readOnly {
		t.Fatalf("unexpected session limits: %+v", session.Limits())
	}
}

func TestSessionLimitsAreIndependent(t *testing.T) {
	if NewSession().Limits() != DefaultLimits() {
		t.Fatal("unexpected session defaults")
	}
	limits := Limits{MaxResultRows: 1, SpillDirectory: t.TempDir(), DisableSpill: true}
	session, err := NewSessionWithLimits(limits)
	if err != nil {
		t.Fatal(err)
	}
	snapshot := session.Limits()
	snapshot.MaxResultRows = 0
	if snapshot == limits || session.Limits() != limits {
		t.Fatalf("mutating the snapshot changed the session: %+v", session.Limits())
	}
}
