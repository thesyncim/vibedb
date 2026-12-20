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

func TestJournalLocalCatchUp(t *testing.T) {
	db := openSource(t, "local")
	seed(t, db)
	p, m, _ := streamPair(t, db)
	base := p.Position()
	for i := 2; i <= 9; i++ {
		execSQL(t, db, fmt.Sprintf("INSERT INTO items (id,kind) VALUES (%d,'a')", i))
	}
	if ok, err := p.CatchUp(t.Context()); !ok || err != nil {
		t.Fatal(ok, err)
	}
	cut := p.Position()
	if cut.Base != base.Base || cut.End <= base.End || step(t, m) != cut {
		t.Fatal("expected one incremental frame", base, cut, m.Position())
	}
	if ok, err := p.CatchUp(t.Context()); ok || err != nil || p.Position() != cut {
		t.Fatal(ok, err, p.Position())
	}
	execSQL(t, db, "INSERT INTO items (id,kind) VALUES (10,'a')")
	last := step(t, p)
	if step(t, m) != last || last.Base != base.Base {
		t.Fatal("could not resume single commits")
	}
	checkRows(t, m.root, base.String(), 1)
	checkRows(t, m.root, cut.String(), 9)
	checkRows(t, m.root, last.String(), 10)
}

func TestJournalLocalCatchUpFailedWrite(t *testing.T) {
	db := openSource(t, "local")
	seed(t, db)
	p, _, _ := streamPair(t, db)
	base := p.Position()
	execSQL(t, db, "INSERT INTO items (id,kind) VALUES (2,'a')")
	if err := p.log.f.Close(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if ok, err := p.CatchUp(t.Context()); ok || err == nil || p.Position() != base {
			t.Fatal(ok, err, p.Position())
		}
	}
}

func BenchmarkJournalLocalCatchUp(b *testing.B) {
	for _, batch := range []bool{false, true} {
		b.Run(map[bool]string{false: "next", true: "batch"}[batch], func(b *testing.B) {
			db := openSource(b, "local")
			seed(b, db)
			p, _, _ := streamPair(b, db)
			base := p.Position()
			n := 0
			run := func() {
				for range 8 {
					n++
					execSQL(b, db, fmt.Sprintf("UPDATE items SET kind = 'v%d' WHERE id = 1", n))
				}
			}
			drain := func() {
				// Next can group several records when the journal grows.
				// Both runs must drain the same eight source commits.
				for i := 0; ; i++ {
					var ok bool
					var err error
					if batch {
						ok, err = p.CatchUp(b.Context())
					} else {
						ok, err = p.Next(b.Context())
					}
					if err != nil || i == 0 && !ok || batch && i > 0 && ok {
						b.Fatal(i, ok, err)
					}
					if !ok {
						break
					}
				}
				if p.Position().Base != base.Base {
					b.Fatal("unexpected rebase")
				}
			}
			run()
			drain()
			start := p.Position().End
			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				run()
				b.StartTimer()
				drain()
			}
			b.ReportMetric(float64(p.Position().End-start)/float64(b.N), "WAL-B/op")
		})
	}
}

type closeBeforeBarrier struct{ f *os.File }

func (r closeBeforeBarrier) Read([]byte) (int, error) {
	if err := r.f.Close(); err != nil {
		return 0, err
	}
	return 0, io.EOF
}

func TestJournalCatchUpFailedBarrier(t *testing.T) {
	db := openSource(t, "local")
	seed(t, db)
	p, m, _ := streamPair(t, db)
	base := m.Position()
	execSQL(t, db, "INSERT INTO items (id,kind) VALUES (2,'a')")
	step(t, p)
	if ok, err := m.receive(t.Context(), false); !ok || err != nil || m.response == nil {
		t.Fatal(ok, err)
	}
	m.closeResponse()
	m.response = io.NopCloser(closeBeforeBarrier{m.log.f})
	ok, err := m.syncResponse(t.Context())
	if ok || err == nil || m.Position() != base || !m.stopped || m.response != nil {
		t.Fatal(ok, err, m.Position())
	}
	if ok, retry := m.Next(t.Context()); ok || retry != err {
		t.Fatal(ok, retry)
	}
	_ = m.Close()
	if m.Position() != base {
		t.Fatal("close published an unsynced frame")
	}
}
