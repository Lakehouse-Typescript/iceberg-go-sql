package main

import (
	"fmt"
	"go/ast"
	"go/scanner"
	"go/token"
	"strings"
)

// Count lines occupied by Go tokens. The scanner skips comments and blank lines.
func codeLines(source []byte, lineCount int) []int {
	file := token.NewFileSet().AddFile("", -1, len(source))
	var scan scanner.Scanner
	scan.Init(file, source, nil, 0)
	lines := make([]int, lineCount+1)
	for {
		pos, kind, text := scan.Scan()
		if kind == token.EOF {
			break
		}
		if kind == token.SEMICOLON && text == "\n" {
			continue
		}
		first := file.PositionFor(pos, false).Line
		last := first + strings.Count(text, "\n")
		for line := first; line <= last; line++ {
			lines[line] = 1
		}
	}
	for i := 1; i < len(lines); i++ {
		lines[i] += lines[i-1]
	}
	return lines
}

func structure(file string, source []byte, positions *token.FileSet, tree *ast.File) []string {
	var problems []string
	lines := codeLines(source, positions.File(tree.Pos()).LineCount())
	if count := lines[len(lines)-1]; count > 500 {
		problems = append(problems, fmt.Sprintf("%s: %d code lines (maximum 500)", file, count))
	}
	for _, decl := range tree.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		first := positions.PositionFor(fn.Pos(), false).Line
		last := positions.PositionFor(fn.End(), false).Line
		if count := lines[last] - lines[first-1]; count > 120 {
			problems = append(problems, fmt.Sprintf("%s:%d: %s has %d code lines (maximum 120)", file, first, fn.Name, count))
		}
		if depth := nesting(fn.Body); depth > 4 {
			problems = append(problems, fmt.Sprintf("%s:%d: %s has nesting depth %d (maximum 4)", file, first, fn.Name, depth))
		}
	}
	return problems
}

func nesting(body *ast.BlockStmt) int {
	var deepest int
	ast.Inspect(body, func(node ast.Node) bool {
		switch child := node.(type) {
		case *ast.FuncLit:
			return false
		case *ast.BlockStmt:
			if child != body {
				deepest = max(deepest, 1+nesting(child))
				return false
			}
		}
		return true
	})
	return deepest
}
