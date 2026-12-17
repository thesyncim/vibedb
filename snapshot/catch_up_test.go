package snapshot

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
)

func TestJournalCatchUp(t *testing.T) {
	db := openSource(t, "local")
	seed(t, db)
	p, m, src := streamPair(t, db)
	var count atomic.Int32
	h := p.Handler("key")
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count.Add(1)
		h.ServeHTTP(w, r)
	}))
	defer server.Close()
	m.peer.url = server.URL
	m.peer.client = server.Client()
	for i := 2; i <= 5; i++ {
		execSQL(t, db, fmt.Sprintf("INSERT INTO items (id,kind) VALUES (%d,'a')", i))
		step(t, p)
	}
	if ok, err := m.CatchUp(t.Context()); !ok || err != nil || m.Position() != p.Position() || count.Load() != 1 {
		t.Fatal(ok, err, m.Position(), count.Load())
	}
	if ok, err := m.CatchUp(t.Context()); ok || err != nil || count.Load() != 2 {
		t.Fatal(ok, err, count.Load())
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	resumed, err := src.OpenCursor(t.Context(), m.root)
	if err != nil {
		t.Fatal(err)
	}
	defer resumed.Close()
	if resumed.Position() != p.Position() {
		t.Fatal("lost batch after restart")
	}
	checkRows(t, m.root, p.Position().String(), 5)
}

func TestJournalCatchUpTornResponse(t *testing.T) {
	db := openSource(t, "local")
	seed(t, db)
	p, m, src := streamPair(t, db)
	execSQL(t, db, "INSERT INTO items (id,kind) VALUES (2,'a')")
	first := step(t, p)
	execSQL(t, db, "INSERT INTO items (id,kind) VALUES (3,'a')")
	last := step(t, p)
	raw, err := os.ReadFile(filepath.Join(p.root, last.Base+".wal"))
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(raw[:len(raw)-1])
	}))
	defer server.Close()
	m.peer.url = server.URL
	m.peer.client = server.Client()
	if ok, err := m.CatchUp(t.Context()); !ok || err != io.ErrUnexpectedEOF || m.Position() != first {
		t.Fatal(ok, err, m.Position())
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	resumed, err := src.OpenCursor(t.Context(), m.root)
	if err != nil {
		t.Fatal(err)
	}
	defer resumed.Close()
	if resumed.Position() != first {
		t.Fatal("lost verified prefix")
	}
	if ok, err := resumed.CatchUp(t.Context()); !ok || err != nil || resumed.Position() != last {
		t.Fatal(ok, err, resumed.Position())
	}
	checkRows(t, m.root, last.String(), 3)
}

func BenchmarkJournalCatchUp(b *testing.B) {
	for _, batch := range []bool{false, true} {
		b.Run(map[bool]string{false: "next", true: "batch"}[batch], func(b *testing.B) {
			db := openSource(b, "local")
			seed(b, db)
			p, m, _ := streamPair(b, db)
			n := 0
			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				for range 8 {
					n++
					execSQL(b, db, fmt.Sprintf("UPDATE items SET kind = 'v%d' WHERE id = 1", n))
					step(b, p)
				}
				b.StartTimer()
				if batch {
					if _, err := m.CatchUp(b.Context()); err != nil {
						b.Fatal(err)
					}
				} else {
					for {
						ok, err := m.Next(b.Context())
						if err != nil {
							b.Fatal(err)
						}
						if !ok {
							break
						}
					}
				}
				if m.Position() != p.Position() {
					b.Fatal("incomplete catch-up")
				}
			}
		})
	}
}
