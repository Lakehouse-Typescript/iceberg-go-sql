package icebergsql

import (
	"errors"
	"reflect"
	"strings"
	"testing"
)

func TestLexEscapesAndTokens(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		kind tokenKind
		text string
	}{
		{"'a''b'", tokenString, "a'b"},
		{"'\\n\\r\\t\\b\\0\\Z'", tokenString, "\n\r\t\b\x00\x1a"},
		{"'\\%\\_'", tokenString, "\\%\\_"},
		{"'\\u0041\\U0001F600\\uD83D\\uDE00'", tokenString, "A😀😀"},
		{"'\\uZZZZ'", tokenString, "uZZZZ"},
		{"R'\\n'", tokenString, "\\n"},
		{"\x60a\x60\x60b\x60", tokenIdentifier, "a\x60b"},
		{"über_2$", tokenWord, "über_2$"},
		{".25e+2BD", tokenNumber, ".25e+2BD"},
		{"3foo", tokenNumber, "3"},
		{"$12", tokenParameter, "12"},
		{"?", tokenParameter, "1"},
		{"<=>", tokenSymbol, "<=>"},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			tokens, err := lex(tc.sql)
			if err != nil || len(tokens) < 2 || tokens[0].kind != tc.kind || tokens[0].text != tc.text {
				t.Fatalf("tokens %#v, %v", tokens, err)
			}
		})
	}
	tokens, err := lex("-- comment\n/* outer /* nested */ end */ SELECT ? + ? -- end")
	if err != nil {
		t.Fatal(err)
	}
	var texts []string
	for _, tok := range tokens {
		texts = append(texts, tok.text)
	}
	if want := []string{"SELECT", "1", "+", "2", ""}; !reflect.DeepEqual(texts, want) {
		t.Fatalf("got %v, want %v", texts, want)
	}
}

func TestLexErrorsAndPositions(t *testing.T) {
	for _, sql := range []string{
		string([]byte{0xff}), "/* missing", "'missing", "1e+", "$", "$0", "$999999999999999999999999", "@",
	} {
		t.Run(sql, func(t *testing.T) {
			_, err := lex(sql)
			var syntax *SyntaxError
			if !errors.As(err, &syntax) || syntax.Line != 1 || !strings.Contains(err.Error(), "line 1") {
				t.Fatalf("got %v", err)
			}
		})
	}
	_, err := lex("SELECT 'é'\n  @")
	var syntax *SyntaxError
	if !errors.As(err, &syntax) || syntax.Line != 2 || syntax.Column != 3 || syntax.Offset != len("SELECT 'é'\n  ") {
		t.Fatalf("position: %#v", err)
	}
	got, ok := errors.AsType[*SyntaxError](syntaxAt("a", 50, "end"))
	if !ok {
		t.Fatal("expected a syntax error")
	}
	if got.Offset != 1 || got.Column != 2 {
		t.Fatalf("clamped position: %#v", got)
	}
	for _, tc := range []struct {
		sql   string
		at, n int
		ok    bool
	}{
		{"12", 0, 4, false}, {"zzzz", 0, 4, false}, {"D800\\uDE00", 0, 4, true},
		{"D800\\uZZZZ", 0, 4, false}, {"0001F600", 0, 8, true}, {"00110000", 0, 8, false},
	} {
		_, _, ok := sqlUnicodeEscape(tc.sql, tc.at, tc.n)
		if ok != tc.ok {
			t.Errorf("%q: got %v", tc.sql, ok)
		}
	}
}

func TestParserStatementsAndClauses(t *testing.T) {
	for _, sql := range []string{
		"EXPLAIN ANALYZE SELECT 1",
		"SELECT 1 FETCH FIRST ROW ONLY",
		"SELECT 1 OFFSET 0 ROWS FETCH NEXT 2 ROWS ONLY",
		"(SELECT 1) UNION ALL SELECT 2 INTERSECT SELECT 2",
		"VALUES 1, 2, 3",
		"SELECT * FROM a, b",
		"SELECT * FROM a INNER JOIN b ON a.id = b.id",
		"SELECT * FROM a CROSS JOIN b",
		"SELECT * FROM a LEFT SEMI JOIN b USING (id)",
		"SELECT * FROM a LEFT ANTI JOIN b USING (id)",
		"SELECT * FROM a RIGHT OUTER JOIN b ON a.id = b.id",
		"SELECT * FROM (a JOIN b USING (id))",
		"SELECT * FROM LATERAL UNNEST(array(1)) AS t(x)",
		"SELECT 1 IS NOT UNKNOWN, 1 NOT IN (), 1 NOT BETWEEN 2 AND 3",
		"SELECT CASE WHEN TRUE THEN 1 END",
		"SELECT -2147483648, -9223372036854775808L, 99999999999999999999",
		"SELECT 1e2BD, 1.2e-2BD, 0e38BD, 1.25F",
		"SELECT INTERVAL -'2' DAYS, INTERVAL '2' DAYS 3 HOURS",
		"SELECT INTERVAL 1 DAY - 2 HOURS + 3 MINUTES",
		"SELECT INTERVAL '-1 day 2 hours'",
		"SELECT SUM(1) OVER (ORDER BY 1 ROWS CURRENT ROW)",
		"SELECT CAST(NULL AS VARCHAR(12)), CAST(NULL AS STRUCT< >), CAST(NULL AS FIXED(4))",
		"SELECT CAST(NULL AS INTERVAL DAY TO SECOND)",
		"INSERT INTO a DEFAULT VALUES",
		"MERGE INTO a t USING b s ON t.id = s.id WHEN NOT MATCHED BY SOURCE THEN DELETE",
		"MERGE INTO a t USING b s ON t.id = s.id WHEN NOT MATCHED BY TARGET THEN INSERT *",
		"CREATE VIEW v COMMENT 'hi' TBLPROPERTIES ('a' = 'b') AS SELECT 1",
		"CREATE NAMESPACE db COMMENT 'hi' LOCATION 'file:/tmp/db' WITH PROPERTIES ('x'='y')",
		"CREATE TABLE t (id INT DEFAULT 1) LOCATION 'file:/tmp/t'",
		"ALTER TABLE t ADD COLUMNS (a INT DEFAULT 1, b STRING)",
		"ALTER TABLE t SET IDENTIFIER FIELDS id, nested.x",
		"ALTER TABLE t CREATE BRANCH audit AS OF VERSION 12 RETAIN 2 DAYS WITH SNAPSHOT RETENTION 3 SNAPSHOTS 1 HOUR",
		"ALTER TABLE t CREATE TAG audit RETAIN 1 DAY",
		"ALTER TABLE t WRITE DISTRIBUTED BY PARTITION UNORDERED",
		"ALTER TABLE t WRITE LOCALLY ORDERED BY id DESC NULLS LAST",
		"CREATE TABLE t (id INT) TBLPROPERTIES ()",
	} {
		t.Run(sql, func(t *testing.T) {
			if _, err := parse(sql); err != nil {
				t.Fatalf("parse: %v", err)
			}
		})
	}
}

func TestParserRejectsMalformedSQL(t *testing.T) {
	for _, sql := range []string{
		"", "SELECT 1; SELECT 2", "SELECT 1 +", "SELECT 1 NOT potato",
		"SELECT 1 IS potato", "SELECT CASE 1 END", "SELECT 1 FETCH FIRST 1 ROW",
		"SELECT * FROM a NATURAL", "SELECT * FROM a LEFT JOIN b",
		"SELECT * FROM a RIGHT JOIN UNNEST(array(1)) AS t(x)",
		"SELECT * FROM LATERAL a", "SELECT a.\x60\x60",
		"SELECT 1e999", "SELECT 1e39BD", "SELECT 1e-39BD",
		"SELECT 99999999999999999999999999999999999999e1BD",
		"SELECT 9223372036854775808L", "SELECT 1.2L",
		"SELECT INTERVAL '1' DAY TO YEAR", "SELECT INTERVAL 'bad' DAY",
		"SELECT INTERVAL 1", "SELECT INTERVAL 1 UNKNOWN",
		"SELECT CAST(NULL AS DECIMAL(0))", "SELECT CAST(NULL AS DECIMAL(2,3))",
		"SELECT CAST(NULL AS INTERVAL DAY TO YEAR)", "SELECT CAST(NULL AS FIXED(0))",
		"SELECT CAST(NULL AS ARRAY<UNKNOWN_TYPE>)",
		"CREATE TEMP VIEW IF NOT EXISTS v AS SELECT 1",
		"CREATE VIEW v COMMENT 1 AS SELECT 1",
		"CREATE VIEW v AS SELECT ?",
		"CREATE NAMESPACE db LOCATION 1",
		"CREATE TABLE t (x INT DEFAULT 1 DEFAULT 2)",
		"CREATE TABLE t (x INT) LOCATION 1",
		"CREATE TABLE t (x INT) TBLPROPERTIES ('x'=1,'x'=2)",
		"CREATE TABLE t (x INT) TBLPROPERTIES ('x'=?)",
		"ALTER TABLE t SET LOCATION 1",
		"ALTER TABLE t WRITE", "ALTER TABLE t WRITE UNORDERED ORDERED BY id",
		"ALTER TABLE t CREATE TAG x WITH SNAPSHOT RETENTION 1 SNAPSHOTS",
		"ALTER TABLE t CREATE BRANCH x WITH SNAPSHOT RETENTION 0 SNAPSHOTS",
		"ALTER TABLE t CREATE BRANCH x WITH SNAPSHOT RETENTION",
		"ALTER TABLE t CREATE TAG x RETAIN 0 DAYS",
		"ALTER TABLE t CREATE TAG x RETAIN 2 WEEKS",
		"MERGE INTO a USING b ON TRUE",
		"MERGE INTO a USING b ON TRUE WHEN MATCHED THEN POTATO",
		"SHOW BAD", "SHOW TABLES LIKE 1",
	} {
		t.Run(sql, func(t *testing.T) {
			if _, err := parse(sql); err == nil {
				t.Fatalf("accepted %q", sql)
			}
		})
	}
}

func TestParserResourceBounds(t *testing.T) {
	for _, sql := range []string{
		strings.Repeat(" ", (1<<20)+1),
		"SELECT " + strings.Repeat("1,", 50001) + "1",
		"SELECT " + strings.Repeat("(", 260) + "1" + strings.Repeat(")", 260),
		"SELECT " + strings.Repeat("1+", 514) + "1",
		"SELECT 1" + strings.Repeat(" UNION SELECT 1", 258),
		"SELECT * FROM t" + strings.Repeat(" JOIN t ON TRUE", 258),
	} {
		if _, err := parse(sql); err == nil {
			t.Errorf("accepted SQL of length %d", len(sql))
		}
	}
	p := parser{tokens: []token{{kind: tokenEOF}}}
	if p.look(1).kind != tokenEOF {
		t.Fatal("lookahead did not stop at EOF")
	}
}

func TestQuotedIntervalUnits(t *testing.T) {
	for _, sql := range []string{
		"SELECT INTERVAL '2' WEEK 1 DAY",
		"SELECT INTERVAL -'2' WEEK 1 DAY",
		"SELECT INTERVAL '100' MILLISECONDS 2 SECONDS",
		"SELECT INTERVAL '2' DAYS - 3 HOURS",
		"SELECT INTERVAL '-2' DAYS - 3 HOURS",
	} {
		t.Run(sql, func(t *testing.T) {
			if _, err := NewSession().Query(t.Context(), sql); err != nil {
				t.Fatal(err)
			}
		})
	}
	for _, sql := range []string{
		"SELECT INTERVAL 'bad' WEEK",
		"SELECT INTERVAL 'bad' DAY 2 HOURS",
		"SELECT INTERVAL '1' YEAR 2 DAYS",
		"SELECT CAST(NULL AS DECIMAL(foo))",
		"SELECT CAST(NULL AS DECIMAL(1.5))",
		"SELECT 0.1e-38BD",
		"SELECT * FROM t RIGHT JOIN UNNEST(array(1)) AS u(x) ON TRUE",
		"SELECT * FROM t FULL JOIN UNNEST(array(1)) AS u(x) ON TRUE",
	} {
		t.Run(sql, func(t *testing.T) {
			if _, err := parse(sql); err == nil {
				t.Fatal("accepted invalid SQL")
			}
		})
	}
}
