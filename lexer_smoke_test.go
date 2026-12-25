package icebergsql

import "testing"

func TestSmokeLexer(t *testing.T) {
	tokens, err := lex("SELECT `order` FROM events")
	if err != nil {
		t.Fatal(err)
	}
	if len(tokens) != 5 || !tokens[0].keyword("select") ||
		tokens[1].kind != tokenIdentifier || tokens[1].text != "order" ||
		!tokens[2].keyword("from") || tokens[3].text != "events" || tokens[4].kind != tokenEOF {
		t.Fatalf("unexpected tokens: %+v", tokens)
	}
	if _, err := lex("SELECT 'unfinished"); err == nil {
		t.Fatal("accepted an unterminated string")
	}
}
