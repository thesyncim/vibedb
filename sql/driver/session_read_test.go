package driver

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

func TestSessionReadStorage(t *testing.T) {
	s := NewMemorySession()
	defer s.Close()
	memoryViewExec(t, s, "CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER, title TEXT)", "INSERT INTO scores (id,score) VALUES (1,42)")
	var cur Cursor
	const q = "SELECT score FROM scores WHERE id = 1"
	read := func(text string) {
		t.Helper()
		if err := s.QueryInto(t.Context(), text, nil, &cur); err != nil {
			t.Fatal(err)
		}
		if !cur.Next() {
			t.Fatal("no row")
		}
		if err := cur.Close(); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 128 {
		read(fmt.Sprintf("%s AND score < %d", q, 100+i))
		if s.lastRead == nil || len(s.prepared) != 1 || cap(s.lastSQL) > 2048 {
			t.Fatal("unexpected session storage")
		}
		if s.readCancel == nil || s.readCancel.ctx != nil || s.readCancel.flag != nil {
			t.Fatal("retained a request")
		}
	}
	// An oversized request must not replace the bounded entry.
	old := s.lastRead
	read(q + strings.Repeat(" ", 4096))
	if s.lastRead != old || len(s.prepared) != 1 {
		t.Fatal("oversized request displaced the cached plan")
	}
	if err := s.QueryInto(t.Context(), "SELECT score FROM scores WHERE id = ? AND title = ?", []any{1, strings.Repeat("x", 32<<10)}, &cur); err != nil {
		t.Fatal(err)
	}
	if err := cur.Close(); err != nil {
		t.Fatal(err)
	}
	if s.lastRead != nil || len(s.prepared) != 0 {
		t.Fatal("retained a large parameter binding")
	}
	var flag query.CancelFlag
	if err := s.SetCancelFlag(&flag); err != nil {
		t.Fatal(err)
	}
	flag.Cancel()
	if err := s.QueryInto(t.Context(), q, nil, &cur); !errors.Is(err, query.ErrCanceled) {
		t.Fatalf("canceled parse: %v", err)
	}
	flag.Reset()
	if s.readCancel.ctx != nil || s.readCancel.flag != nil {
		t.Fatal("retained cancellation state")
	}
	read(q)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := s.QueryInto(ctx, q, nil, &cur); !errors.Is(err, context.Canceled) {
		t.Fatalf("cache hit ignored cancellation: %v", err)
	}
	read(q)
}
