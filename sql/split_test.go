package sql

import (
	"slices"
	"testing"
)

func TestSplitStatementsUsesLexerBoundaries(t *testing.T) {
	for _, tc := range []struct {
		src  string
		want []string
	}{
		{"CREATE TABLE t (PRIMARY KEY (id))", []string{"CREATE TABLE t (PRIMARY KEY (id))"}},
		{"CREATE TABLE t (PRIMARY KEY (id));\n", []string{"CREATE TABLE t (PRIMARY KEY (id))"}},
		{"-- head\nCREATE TABLE t (PRIMARY KEY (id)); CREATE INDEX a ON t (x) -- tail\n",
			[]string{"CREATE TABLE t (PRIMARY KEY (id))", "CREATE INDEX a ON t (x)"}},
		{`SELECT ';' FROM "a;b" /* ; */ WHERE x = $$;$$; SELECT 1`,
			[]string{`SELECT ';' FROM "a;b" /* ; */ WHERE x = $$;$$`, "SELECT 1"}},
	} {
		got, err := SplitStatements(tc.src)
		if err != nil || !slices.Equal(got, tc.want) {
			t.Fatalf("SplitStatements(%q)=%q err=%v want %q", tc.src, got, err, tc.want)
		}
	}
	for _, src := range []string{"", "  -- only\n", ";", "SELECT 1;;", "SELECT 1; ; SELECT 2", "SELECT 'open"} {
		if got, err := SplitStatements(src); err == nil {
			t.Fatalf("SplitStatements(%q)=%q accepted", src, got)
		}
	}
}
