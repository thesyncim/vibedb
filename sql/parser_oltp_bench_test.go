package sql

import (
	"fmt"
	"strings"
	"testing"
)

func buildInsert100SQL() string {
	var b strings.Builder
	b.WriteString("INSERT INTO orders (id, name, amount) VALUES ")
	for i := range 100 {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "(%d, 'item_%d', %d)", i+1, i+1, (i+1)*10)
	}
	return b.String()
}

func BenchmarkParserOLTP(b *testing.B) {
	cases := []struct {
		name string
		sql  string
	}{
		{"select_point", "SELECT id, name, amount FROM orders WHERE id = ?"},
		{"select_agg", "SELECT grp, SUM(qty), COUNT(*) FROM orders WHERE amount > ? GROUP BY grp ORDER BY grp LIMIT 20"},
		{"insert_1row", "INSERT INTO orders (id, name, amount) VALUES (?, ?, ?)"},
		{"insert_100rows", buildInsert100SQL()},
		{"update_returning", "UPDATE orders SET amount = ?, name = ? WHERE id = ? RETURNING id, amount"},
		{"delete_point", "DELETE FROM orders WHERE id = ?"},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			var p Parser
			var st Statement
			if err := p.ParseStatement(&st, tc.sql); err != nil {
				b.Fatalf("parse %s: %v", tc.name, err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(len(tc.sql)))
			b.ResetTimer()
			for range b.N {
				if err := p.ParseStatement(&st, tc.sql); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
	b.Run("keywordOf_mixed", func(b *testing.B) {
		words := []string{
			"SELECT", "from", "WHERE", "insert", "INTO", "values",
			"UPDATE", "set", "DELETE", "order", "BY", "group",
			"limit", "RETURNING", "conflict", "user_id", "amount", "created_at",
		}
		b.ReportAllocs()
		b.ResetTimer()
		var sink keyword
		for range b.N {
			for _, w := range words {
				sink ^= keywordOf(w)
			}
		}
		_ = sink
	})
}

func TestParserOLTPZeroAllocs(t *testing.T) {
	cases := []struct {
		name string
		sql  string
	}{
		{"select_point", "SELECT id, name, amount FROM orders WHERE id = ?"},
		{"select_agg", "SELECT grp, SUM(qty), COUNT(*) FROM orders WHERE amount > ? GROUP BY grp ORDER BY grp LIMIT 20"},
		{"insert_1row", "INSERT INTO orders (id, name, amount) VALUES (?, ?, ?)"},
		{"insert_100rows", buildInsert100SQL()},
		{"update_returning", "UPDATE orders SET amount = ?, name = ? WHERE id = ? RETURNING id, amount"},
		{"delete_point", "DELETE FROM orders WHERE id = ?"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var p Parser
			var st Statement
			if err := p.ParseStatement(&st, tc.sql); err != nil {
				t.Fatalf("warmup parse: %v", err)
			}
			allocs := testing.AllocsPerRun(200, func() {
				if err := p.ParseStatement(&st, tc.sql); err != nil {
					t.Fatal(err)
				}
			})
			if allocs != 0 {
				t.Fatalf("%s allocated %.2f allocs/run warm", tc.name, allocs)
			}
		})
	}
}

func TestKeywordOfMatchesTable(t *testing.T) {
	byUpper := make(map[string]keyword, len(keywordText))
	for i := 1; i < len(keywordText); i++ {
		if keywordText[i] != "" {
			byUpper[keywordText[i]] = keyword(i)
		}
	}
	for i := 1; i < len(keywordText); i++ {
		want := keyword(i)
		upper := keywordText[i]
		if upper == "" {
			continue
		}
		lower := strings.ToLower(upper)
		if got := keywordOf(upper); got != want {
			t.Fatalf("keywordOf(%q) = %d, want %d", upper, got, want)
		}
		if got := keywordOf(lower); got != want {
			t.Fatalf("keywordOf(%q) = %d, want %d", lower, got, want)
		}
		mixed := []byte(lower)
		for j := 0; j < len(mixed); j += 2 {
			if mixed[j] >= 'a' && mixed[j] <= 'z' {
				mixed[j] -= 'a' - 'A'
			}
		}
		if got := keywordOf(string(mixed)); got != want {
			t.Fatalf("keywordOf(%q) = %d, want %d", string(mixed), got, want)
		}
		if got, exp := keywordOf(upper+"X"), byUpper[upper+"X"]; got != exp {
			t.Fatalf("keywordOf(%q) = %d, want %d", upper+"X", got, exp)
		}
		short := upper[:len(upper)-1]
		if got, exp := keywordOf(short), byUpper[short]; got != exp {
			t.Fatalf("keywordOf(%q) = %d, want %d", short, got, exp)
		}
		// Ensure '_' never collides with 0x7f (DEL).
		if strings.ContainsRune(upper, '_') {
			del := strings.ReplaceAll(upper, "_", "\x7f")
			if got := keywordOf(del); got != kwNone {
				t.Fatalf("keywordOf(%q) = %d, want kwNone", del, got)
			}
		}
	}
	for _, nonKW := range []string{"", "a", "user_id", "orders", "created_at", "selects", "materializedx", "s\x80lect"} {
		if got := keywordOf(nonKW); got != kwNone {
			t.Fatalf("keywordOf(%q) = %d, want kwNone", nonKW, got)
		}
	}
}
