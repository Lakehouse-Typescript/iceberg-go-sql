package main

import (
	"go/parser"
	"go/token"
	"strings"
	"testing"
)

func TestStructureUsesPhysicalCodeLines(t *testing.T) {
	const header = "package sample\n//line other.go:9000\nfunc run() {\n"
	const body = "\n/* a comment\non two lines */\n" + "_ = `first\nsecond`\n"
	for _, tt := range []struct {
		count       int
		wantWarning bool
	}{{116, false}, {117, true}} {
		source := []byte(header + body + strings.Repeat("_ = 1 // comment\n", tt.count) + "}\n")
		positions := token.NewFileSet()
		tree, err := parser.ParseFile(positions, "sample.go", source, parser.ParseComments)
		if err != nil {
			t.Fatal(err)
		}
		warnings := structure("sample.go", source, positions, tree)
		if tt.wantWarning {
			if len(warnings) != 1 || warnings[0] != "sample.go:3: run has 121 code lines (maximum 120)" {
				t.Errorf("warnings = %v", warnings)
			}
		} else if len(warnings) != 0 {
			t.Errorf("unexpected warnings at the limit: %v", warnings)
		}
	}
}
