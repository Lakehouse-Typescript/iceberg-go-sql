package icebergsql

import "testing"

func TestTableOwnsNestedSchemaAndDefaults(t *testing.T) {
	element := Type{Kind: IntKind}
	fields := []Column{{Name: "items", Type: Type{Kind: ArrayKind, Element: &element}}}
	defaultValue := StructValue{[]any{int64(1)}}
	columns := []Column{{Name: "record", Type: Type{Kind: StructKind, Fields: fields}, HasDefault: true, Default: defaultValue}}
	table, err := NewMemoryTable(columns, nil)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := table.Snapshot(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}

	element.Kind = StringKind
	fields[0].Name = "changed"
	testType[[]any](t, defaultValue[0])[0] = int64(9)
	returned := table.Columns()
	returned[0].Type.Fields[0].Type.Element.Kind = DoubleKind
	testType[[]any](t, testType[StructValue](t, returned[0].Default)[0])[0] = int64(8)

	for _, got := range [][]Column{table.Columns(), snapshot.Columns()} {
		field := got[0].Type.Fields[0]
		if field.Name != "items" || field.Type.Element.Kind != IntKind || testType[[]any](t, testType[StructValue](t, got[0].Default)[0])[0] != int64(1) {
			t.Fatalf("schema changed through an external reference: %#v", got)
		}
	}
}

func TestCopyColumnsPreservesTypeCycles(t *testing.T) {
	typ := Type{Kind: ArrayKind}
	typ.Element = &typ
	cloned := copyColumns([]Column{{Name: "cycle", Type: typ}})[0].Type.Element
	if cloned == &typ || cloned.Element != cloned {
		t.Fatal("type cycle was not copied")
	}
}
