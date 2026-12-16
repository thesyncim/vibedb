package driver

import (
	"fmt"
	"strings"
	"testing"
)

func memorySearchSession(t testing.TB) *Session {
	s := NewMemorySession()
	t.Cleanup(func() { s.Close() })
	memoryViewExec(t, s, "CREATE TABLE posts (id INTEGER PRIMARY KEY, title TEXT)", "INSERT INTO posts (id,title) VALUES (1,'quantum mechanics'),(2,'other')", "CREATE INDEX titles ON posts USING tin (title)")
	return s
}

func TestMemorySearch(t *testing.T) {
	s := memorySearchSession(t)
	const q = "SELECT id FROM posts WHERE title ==> 'quantum' ORDER BY SCORE() DESC LIMIT 1"
	memoryViewInt(t, s, q, 1)
	memoryViewInt(t, s, "SELECT id FROM posts WHERE id=1 AND title ==> 'quantum'", 1)
	if err := s.Begin(t.Context(), TxOptions{}); err != nil {
		t.Fatal(err)
	}
	memoryViewExec(t, s, "UPDATE posts SET title='noise' WHERE id=1", "UPDATE posts SET title='quantum theory' WHERE id=2")
	memoryViewInt(t, s, q, 2)
	if err := s.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	memoryViewInt(t, s, q, 1)
	memoryViewExec(t, s, "DROP INDEX titles")
	if _, err := s.Query(t.Context(), q); err == nil {
		t.Fatal("used dropped index")
	}
}

func BenchmarkMemorySearch(b *testing.B) {
	s := memorySearchSession(b)
	ctx := b.Context()
	var cur Cursor
	const q = "SELECT id FROM posts WHERE title ==> ? ORDER BY SCORE() DESC LIMIT 1"
	args := []any{"quantum"}
	run := func() {
		if err := s.QueryInto(ctx, q, args, &cur); err != nil {
			b.Fatal(err)
		}
		if !cur.Next() {
			b.Fatal("no match")
		}
		if err := cur.Close(); err != nil {
			b.Fatal(err)
		}
	}
	run()
	b.ReportAllocs()
	for b.Loop() {
		run()
	}
}

func TestMemoryRankedRebind(t *testing.T) {
	s := memorySearchSession(t)
	memoryViewExec(t, s, "INSERT INTO posts (id,title) VALUES (3,'physics')")
	var cur Cursor
	const q = "SELECT id FROM posts WHERE title ==> ? ORDER BY SCORE() DESC LIMIT 1"
	for _, tc := range []struct {
		term string
		want int64
	}{{"quantum", 1}, {"physics", 3}, {"quantum", 1}, {"other", 2}, {"unmatched", 0}, {"mechanics", 1}} {
		if err := s.QueryInto(t.Context(), q, []any{tc.term}, &cur); err != nil {
			t.Fatal(err)
		}
		if cur.Next() {
			if got, ok := cur.Cell(0).Int64(); !ok || got != tc.want || cur.Next() {
				t.Fatalf("%s: got %d, want %d", tc.term, got, tc.want)
			}
		} else if tc.want != 0 {
			t.Fatal(tc.term)
		}
		if err := cur.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func BenchmarkMemorySearchChangingTerm(b *testing.B) {
	s := memorySearchSession(b)
	memoryViewExec(b, s, "INSERT INTO posts (id,title) VALUES (3,'physics')")
	run := changingTermLookup(b, s)
	run()
	run()
	b.ReportAllocs()
	for b.Loop() {
		run()
	}
}

func changingTermLookup(t testing.TB, s *Session) func() {
	ctx := t.Context()
	var cur Cursor
	const q = "SELECT id FROM posts WHERE title ==> ? ORDER BY SCORE() DESC LIMIT 1"
	terms := [2]any{"quantum", "physics"}
	ids := [2]int64{1, 3}
	args := []any{nil}
	i := 0
	return func() {
		args[0] = terms[i]
		if err := s.QueryInto(ctx, q, args, &cur); err != nil {
			t.Fatal(err)
		}
		if !cur.Next() {
			t.Fatal("missing row")
		}
		if got, ok := cur.Cell(0).Int64(); !ok || got != ids[i] {
			t.Fatal(got)
		}
		if err := cur.Close(); err != nil {
			t.Fatal(err)
		}
		i ^= 1
	}
}

// Exercise ranking at the session's retained scan limit. Each search has
// 2,048 matching candidates; verify the top ten belong to the requested half.
func BenchmarkMemorySearchTop10(b *testing.B) {
	s := NewMemorySession()
	defer s.Close()
	memoryViewExec(b, s, "CREATE TABLE posts (id INTEGER PRIMARY KEY, title TEXT)")
	const batch = 64
	for base := 0; base < 4096; base += batch {
		var sql strings.Builder
		sql.WriteString("INSERT INTO posts (id, title) VALUES ")
		for j := range batch {
			if j > 0 {
				sql.WriteByte(',')
			}
			fmt.Fprintf(&sql, "(%d,'%s')", base+j, []string{"quantum", "physics"}[j%2])
		}
		memoryViewExec(b, s, sql.String())
	}
	memoryViewExec(b, s, "CREATE INDEX titles ON posts USING tin (title)")
	ctx := b.Context()
	var cur Cursor
	const q = "SELECT id FROM posts WHERE title ==> ? ORDER BY SCORE() DESC LIMIT 10"
	terms := [2]any{"quantum", "physics"}
	args := []any{nil}
	i := 0
	run := func() {
		args[0] = terms[i]
		if err := s.QueryInto(ctx, q, args, &cur); err != nil {
			b.Fatal(err)
		}
		n := 0
		for cur.Next() {
			if id, ok := cur.Cell(0).Int64(); !ok || id%2 != int64(i) {
				b.Fatal(id)
			}
			n++
		}
		if err := cur.Close(); err != nil {
			b.Fatal(err)
		}
		if n != 10 {
			b.Fatal(n)
		}
		i ^= 1
	}
	run()
	run()
	b.ReportAllocs()
	for b.Loop() {
		run()
	}
}
