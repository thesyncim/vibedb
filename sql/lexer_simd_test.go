package sql

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
)

func lexAllTokens(src string) []token {
	lx := lexer{src: src}
	var out []token
	for {
		tok := lx.next()
		out = append(out, tok)
		if tok.kind == tokEOF || tok.kind == tokError {
			return out
		}
	}
}

func lexAllTokensScalar(src string) []token {
	lx := lexer{src: src, cancel: func() error { return nil }}
	var out []token
	for {
		tok := lx.next()
		out = append(out, tok)
		if tok.kind == tokEOF || tok.kind == tokError {
			return out
		}
	}
}

func TestLexerSIMDEquivalence(t *testing.T) {
	oltp, insertWide, longStr, comments := makeBenchSQLInputs()
	inputs := []string{
		"",
		"   \t\r\n\v\f  ",
		oltp,
		insertWide,
		longStr,
		comments,
		"SELECT café_naïve_αβγ_01234567890123456789 FROM münchen_tabelle_long_name",
		"SELECT 'unterminated string with lots of characters here 0123456789",
		`SELECT "quoted_ident_with_lots_of_chars_and_""double""_quotes_0123456789" FROM t`,
		"SELECT 123456789012345678901234567890, 007, 1.2345e-6, -98765432109876543210",
		"SELECT -- line comment without newline at end 012345678901234567890123456789",
		"SELECT /* block comment */ 1, E'esc\\nquote''here', $$dollar body$$",
	}
	for i, src := range inputs {
		got := lexAllTokens(src)
		want := lexAllTokensScalar(src)
		if len(got) != len(want) {
			t.Fatalf("case %d token len got=%d want=%d", i, len(got), len(want))
		}
		for k := range got {
			if got[k] != want[k] {
				t.Fatalf("case %d tok %d mismatch:\n got=%+v\nwant=%+v", i, k, got[k], want[k])
			}
		}
	}
	// Check exact boundary tails for SIMD helpers (0..80 bytes).
	for _, n := range []int{0, 1, 15, 16, 17, 31, 32, 33, 47, 48, 63, 64, 65, 80} {
		ws := strings.Repeat(" ", n) + "X"
		if got, want := skipSpaceSIMD(ws, 0), skipSpaceScalar(ws, 0); got != want {
			t.Fatalf("skipSpace n=%d got=%d want=%d", n, got, want)
		}
		id := strings.Repeat("aZ0_", (n+3)/4)[:n] + " "
		if got, want := scanIdentSIMD(id, 0), scanIdentScalar(id, 0); got != want {
			t.Fatalf("scanIdent n=%d got=%d want=%d", n, got, want)
		}
		dg := strings.Repeat("0123456789", (n+9)/10)[:n] + " "
		if got, want := scanDigitsSIMD(dg, 0), scanDigitsScalar(dg, 0); got != want {
			t.Fatalf("scanDigits n=%d got=%d want=%d", n, got, want)
		}
	}
}

func TestLexerSIMDZeroAllocs(t *testing.T) {
	oltp, insertWide, longStr, comments := makeBenchSQLInputs()
	for _, tc := range []struct {
		name string
		src  string
	}{
		{"oltp_short", oltp},
		{"insert_wide", insertWide},
		{"long_strings", longStr},
		{"comments_ws_idents", comments},
	} {
		if a := testing.AllocsPerRun(100, func() {
			if benchLexAll(tc.src) == 0 {
				t.Fatal("no tokens")
			}
		}); a != 0 {
			t.Fatalf("%s allocated %.2f", tc.name, a)
		}
	}
}

func FuzzLexerSIMD(f *testing.F) {
	oltp, _, longStr, comments := makeBenchSQLInputs()
	f.Add(oltp)
	f.Add(longStr)
	f.Add(comments)
	f.Add("SELECT 'a''b', \"c\"\"d\", café_12345678901234567890, 99999999999999999999 -- eof")
	f.Fuzz(func(t *testing.T, src string) {
		got := lexAllTokens(src)
		want := lexAllTokensScalar(src)
		if len(got) != len(want) {
			t.Fatalf("len mismatch got=%d want=%d for %q", len(got), len(want), src)
		}
		for i := range got {
			if got[i] != want[i] {
				t.Fatalf("tok %d mismatch got=%+v want=%+v for %q", i, got[i], want[i], src)
			}
		}
	})
}

func benchLexAll(src string) int {
	lx := lexer{src: src}
	n := 0
	for {
		tok := lx.next()
		if tok.kind == tokEOF || tok.kind == tokError {
			return n
		}
		n++
	}
}

func makeBenchSQLInputs() (oltp, insertWide, longStr, comments string) {
	oltp = `SELECT id, name, score, active FROM users WHERE tenant_id = 42 AND status = 'active' AND score >= 100 ORDER BY score DESC LIMIT 20`

	var ib strings.Builder
	ib.WriteString("INSERT INTO events (id, tenant_id, kind, payload, score) VALUES ")
	for i := range 128 {
		if i > 0 {
			ib.WriteByte(',')
		}
		fmt.Fprintf(&ib, "(%d, %d, 'click_event_type_alpha', 'https://example.com/api/v1/items/%d?ref=home&tab=main', %d)", i, i%32, i, i*7)
	}
	insertWide = ib.String()

	longStr = "SELECT '" + strings.Repeat("abcdefghijklmnopqrstuvwxyz0123456789 ", 120) + "', '" +
		strings.Repeat("it''s a long literal with quotes ", 40) + "' FROM docs WHERE id = 1"

	var cb strings.Builder
	for i := range 64 {
		cb.WriteString(strings.Repeat(" \t\r\n", 8))
		cb.WriteString("-- ")
		cb.WriteString(strings.Repeat("comment text here ", 6))
		cb.WriteByte('\n')
		fmt.Fprintf(&cb, "SELECT identifier_column_name_%04d FROM table_name_with_suffix_%04d WHERE val = %d;\n", i, i, i)
	}
	comments = cb.String()
	return
}

func BenchmarkLexer(b *testing.B) {
	oltp, insertWide, longStr, comments := makeBenchSQLInputs()
	cases := []struct {
		name string
		src  string
	}{
		{"oltp_short", oltp},
		{"insert_wide_128rows", insertWide},
		{"long_strings", longStr},
		{"comments_ws_idents", comments},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.SetBytes(int64(len(tc.src)))
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if benchLexAll(tc.src) == 0 {
					b.Fatal("no tokens")
				}
			}
		})
	}
	ws := string(bytes.Repeat([]byte(" \t\r\n"), 256)) + "SELECT"
	id := strings.Repeat("alpha_beta_gamma_0123", 12) + " "
	qs := "'" + strings.Repeat("plain string content without quote ", 64) + "'"
	dg := strings.Repeat("0123456789", 32) + " "
	b.Run("micro/ws_1024", func(b *testing.B) {
		b.SetBytes(int64(len(ws)))
		b.ReportAllocs()
		for b.Loop() {
			lx := lexer{src: ws}
			_ = lx.next()
		}
	})
	b.Run("micro/ident_252", func(b *testing.B) {
		b.SetBytes(int64(len(id)))
		b.ReportAllocs()
		for b.Loop() {
			lx := lexer{src: id}
			_ = lx.next()
		}
	})
	b.Run("micro/quoted_2240", func(b *testing.B) {
		b.SetBytes(int64(len(qs)))
		b.ReportAllocs()
		for b.Loop() {
			lx := lexer{src: qs}
			_ = lx.next()
		}
	})
	b.Run("micro/digits_320", func(b *testing.B) {
		b.SetBytes(int64(len(dg)))
		b.ReportAllocs()
		for b.Loop() {
			lx := lexer{src: dg}
			_ = lx.next()
		}
	})
}
