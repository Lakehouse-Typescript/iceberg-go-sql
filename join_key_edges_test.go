package icebergsql

import "testing"

func TestJoinKeyExtractionBoundaries(t *testing.T) {
	intType := Type{Kind: IntKind}
	arrayType := Type{Kind: ArrayKind, Element: &intType}
	fields := []field{
		{Column: Column{Name: "x", Type: intType}, qualifier: []string{"l"}},
		{Column: Column{Name: "a", Type: arrayType}, qualifier: []string{"l"}},
		{Column: Column{Name: "x", Type: intType}, qualifier: []string{"r"}},
		{Column: Column{Name: "a", Type: arrayType}, qualifier: []string{"r"}},
	}
	col := func(path ...string) *expression { return &expression{kind: "column", path: path} }
	eq := func(a, b *expression) *expression {
		return &expression{kind: "binary", name: "=", args: []*expression{a, b}}
	}
	for _, x := range []*expression{
		nil, col("x"), eq(col("missing"), col("r", "x")),
		eq(col("l", "x"), col("l", "a")), eq(col("l", "a"), col("r", "a")),
		eq(&expression{kind: "literal"}, col("r", "x")),
	} {
		if keys := extractJoinKeys(x, &scope{fields: fields}, 2); len(keys) != 0 {
			t.Errorf("unexpected keys for %#v: %v", x, keys)
		}
	}
	keys := extractJoinKeys(eq(col("r", "x"), col("l", "x")), &scope{fields: fields}, 2)
	if len(keys) != 1 {
		t.Fatalf("reversed key: %v", keys)
	}
	if _, ok, err := makeJoinKey(Row{nil}, keys, true); err != nil || ok {
		t.Fatalf("null key: %t %v", ok, err)
	}
	if _, _, err := makeJoinKey(Row{"bad"}, keys, false); !IsCode(err, InvalidCast) {
		t.Fatalf("invalid key: %v", err)
	}
	j := &joinRows{projection: []joinedColumn{{left: 0, right: -1, typ: intType}}}
	if _, err := j.output(Row{"bad"}, nil); !IsCode(err, InvalidCast) {
		t.Fatalf("invalid projected key: %v", err)
	}
}
