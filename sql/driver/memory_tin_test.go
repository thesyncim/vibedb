package driver

import "testing"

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
