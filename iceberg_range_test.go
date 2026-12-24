package icebergsql

import (
	"context"
	"fmt"
	"reflect"
	"testing"

	"github.com/apache/iceberg-go/catalog/hadoop"
)

func TestIcebergSnapshotRanges(t *testing.T) {
	ctx := context.Background()
	cat, err := hadoop.NewCatalog(ctx, "local", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestResource(t, cat)
	s := NewSession()
	if err := s.AttachCatalog("local", NewIcebergCatalog(cat), "db"); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"CREATE NAMESPACE db",
		"CREATE TABLE events (id INT NOT NULL, label STRING) USING ICEBERG",
		"ALTER TABLE events SET IDENTIFIER FIELDS id",
		"INSERT INTO events VALUES (1, 'one'), (2, 'two')",
		"ALTER TABLE events CREATE TAG first",
		"ALTER TABLE events CREATE BRANCH audit",
		"INSERT INTO events VALUES (3, 'three'), (4, 'four')",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	table, err := cat.LoadTable(ctx, []string{"db", "events"})
	if err != nil {
		t.Fatal(err)
	}
	appendID := table.Metadata().CurrentSnapshot().SnapshotID
	firstMillis := table.Metadata().Snapshots()[0].TimestampMs
	for _, sql := range []string{
		"UPDATE events SET label = 'TWO' WHERE id = 2",
		"DELETE FROM events WHERE id = 3",
		"ALTER TABLE events CREATE TAG last",
		"ALTER TABLE events ADD COLUMN source STRING",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	query := func(sql string, args ...any) []Row {
		t.Helper()
		result, err := s.Query(ctx, sql, args...)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		return result.Rows
	}
	if got, want := query("SELECT id FROM events TIMESTAMP AS OF $1 ORDER BY id", TimestampTZ(firstMillis*1000)), []Row{{int64(1)}, {int64(2)}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("timestamp: got %#v, want %#v", got, want)
	}
	if got, want := query("SELECT id FROM TABLE(TABLE_APPENDS(events, 'first', $1)) ORDER BY id", appendID), []Row{{int64(3)}, {int64(4)}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("appends: got %#v, want %#v", got, want)
	}
	if got, want := query("SELECT id, label, _change_type FROM TABLE_CHANGES(events, 'first', 'last', TRUE) ORDER BY _change_ordinal, id, _change_type"), []Row{
		{int64(3), "three", "INSERT"}, {int64(4), "four", "INSERT"},
		{int64(2), "TWO", "UPDATE_AFTER"}, {int64(2), "two", "UPDATE_BEFORE"},
		{int64(3), "three", "DELETE"},
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("changes: got %#v, want %#v", got, want)
	}
	if got, want := query("SELECT COUNT(*) FROM TABLE_CHANGES(events, 'first', 'last') WHERE _change_type = 'DELETE'"), []Row{{int64(2)}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("filtered changes: got %#v, want %#v", got, want)
	}
	if got, want := query("SELECT COUNT(*) FROM TABLE_APPENDS(events, 'last', 'last')"), []Row{{int64(0)}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("empty range: got %#v, want %#v", got, want)
	}
	for _, sql := range []string{
		"SELECT id FROM events FOR SYSTEM_VERSION AS OF 'first' ORDER BY id",
		"SELECT id FROM events.tag_first ORDER BY id",
		"SELECT id FROM events.branch_audit ORDER BY id",
	} {
		if got, want := query(sql), []Row{{int64(1)}, {int64(2)}}; !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: got %#v, want %#v", sql, got, want)
		}
	}
	if got, want := query("SELECT source FROM events.branch_audit ORDER BY id"), []Row{{nil}, {nil}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("branch schema: got %#v, want %#v", got, want)
	}
	if got, want := query("SELECT COUNT(*) FROM events FOR SYSTEM_TIME AS OF '2999-01-01 00:00:00'"), []Row{{int64(3)}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("system time: got %#v, want %#v", got, want)
	}
	if got, want := query("SELECT SUM(record_count) FROM events.files VERSION AS OF 'first'"), []Row{{int64(2)}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("historical files: got %#v, want %#v", got, want)
	}
	if got := query("SELECT COUNT(*) FROM events.manifests FOR SYSTEM_VERSION AS OF 'first'"); testType[int64](t, got[0][0]) < 1 {
		t.Fatalf("historical manifests: %#v", got)
	}
	for _, sql := range []string{
		"SELECT * FROM TABLE_CHANGES(events, 'first', 'last', 1)",
		"SELECT * FROM TABLE_CHANGES(events, TRUE, 'last')",
		"SELECT * FROM TABLE_CHANGES(events, 1.5, 'last')",
		"SELECT * FROM TABLE_APPENDS(events, 'first', 'missing')",
		"SELECT source FROM events.tag_first",
		"SELECT * FROM events.tag_audit",
		"SELECT * FROM events.branch_audit VERSION AS OF 'first'",
		"SELECT * FROM events.snapshots VERSION AS OF 'first'",
		fmt.Sprintf("SELECT * FROM TABLE_APPENDS(events, 'last', %d)", appendID),
	} {
		if _, err := s.Query(ctx, sql); err == nil {
			t.Errorf("expected an error for %s", sql)
		}
	}
}

func TestSnapshotTimestampUnits(t *testing.T) {
	p := planner{ctx: context.Background()}
	value := &expression{kind: "literal", value: int64(1234), typ: Type{Kind: LongKind}}
	selection, err := p.snapshotSelection(&snapshotSelector{kind: "timestamp", value: value}, nil, nil)
	if err != nil || selection.AsOfMillis == nil || *selection.AsOfMillis != 1234000 {
		t.Fatalf("numeric timestamp: %#v, %v", selection, err)
	}
}
