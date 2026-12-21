package snapshot

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A frame that streams for longer than any fixed per-attempt deadline must
// still reach a healthy mirror while another mirror is blackholed, and the
// blackholed mirror must catch up once its link heals. This is the
// wal-handoff VM scenario: under TCG one ~34 MB columnar frame outlasted the
// mirror's 2s attempt deadline, so every attempt was cancelled midway and
// restarted from the same cut.
func TestMirrorFollowsSlowFrameBesidePartitionedMirror(t *testing.T) {
	db := openSource(t, "local")
	execSQL(t, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL, pad TEXT) USING columnar")
	pub, e := (Source{DB: db, Name: "test"}).OpenCursor(t.Context(), t.TempDir())
	if e != nil {
		t.Fatal(e)
	}
	defer pub.Close()
	// About 16 KB every 10ms: a 1 MB frame takes well over half a second.
	server := httptest.NewTLSServer(throttle(pub.Handler("key"), 16<<10, 10*time.Millisecond))
	defer server.Close()
	base := server.Client().Transport.(*http.Transport)
	healthy, cut := newLink(t, server.Listener.Addr().String()), newLink(t, server.Listener.Addr().String())
	const stall = 250 * time.Millisecond
	source := func(l *link) Source {
		return Source{URL: "https://" + l.addr(), Token: "key", Client: stallClient(base.Clone(), stall)}
	}
	ctx, stop := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	defer func() { stop(); wg.Wait() }()
	mirror := func(l *link) *atomic.Value {
		var at atomic.Value
		at.Store(Position{})
		wg.Add(1)
		go func() {
			defer wg.Done()
			followMirror(ctx, source(l), t.TempDir(), func(p Position) { at.Store(p) }, func(...any) {})
		}()
		return &at
	}
	await := func(at *atomic.Value, want Position, within time.Duration) {
		t.Helper()
		for until := time.Now().Add(within); at.Load().(Position) != want; {
			if time.Now().After(until) {
				t.Fatalf("mirror at %v, want %v", at.Load(), want)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	a, b := mirror(healthy), mirror(cut)
	first := pub.Position()
	await(a, first, 10*time.Second)
	await(b, first, 10*time.Second)

	cut.blackhole(true)
	for batch := range 2 {
		execSQL(t, db, wideColumnarInsert(batch*512))
	}
	second := step(t, pub)
	if second.End < 1<<20 {
		t.Fatal("frame too small to outlast the stall bound", second)
	}
	await(a, second, 20*time.Second)
	if got := b.Load().(Position); got != first {
		t.Fatal("partitioned mirror advanced", got)
	}

	// The same mirror with a whole-attempt deadline of the stall bound
	// never completes the frame: this was the CI livelock.
	fixed := Source{URL: "https://" + healthy.addr(), Token: "key", Client: &http.Client{Transport: base.Clone()}}
	root := t.TempDir()
	for range 4 {
		attempt, cancel := context.WithTimeout(ctx, stall)
		if m, e := fixed.OpenCursor(attempt, root); e == nil {
			_ = m.Follow(attempt, time.Millisecond, nil)
			if m.Position() == second {
				t.Fatal("frame finished within the fixed deadline; throttle too weak")
			}
			m.Close()
		}
		cancel()
	}

	cut.blackhole(false)
	await(b, second, 20*time.Second)
}

func throttle(h http.Handler, chunk int, every time.Duration) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.ServeHTTP(&slowWriter{w, chunk, every}, r)
	})
}

type slowWriter struct {
	http.ResponseWriter
	chunk int
	every time.Duration
}

func (w *slowWriter) Write(b []byte) (int, error) {
	n := 0
	for len(b) > 0 {
		part := b[:min(len(b), w.chunk)]
		m, err := w.ResponseWriter.Write(part)
		n += m
		if err != nil {
			return n, err
		}
		if f, ok := w.ResponseWriter.(http.Flusher); ok {
			f.Flush()
		}
		b = b[m:]
		time.Sleep(w.every)
	}
	return n, nil
}

func (w *slowWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// link is a TCP relay that can drop all traffic, like the VM's cut: open
// connections stall rather than close, and new ones are never answered.
type link struct {
	ln   net.Listener
	mu   sync.Mutex
	hole bool
	heal chan struct{}
}

func newLink(t *testing.T, target string) *link {
	ln, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	l := &link{ln: ln, heal: make(chan struct{})}
	t.Cleanup(func() { ln.Close(); l.blackhole(false) })
	go func() {
		for {
			c, e := ln.Accept()
			if e != nil {
				return
			}
			go l.relay(c, target)
		}
	}()
	return l
}

func (l *link) addr() string { return l.ln.Addr().String() }

func (l *link) blackhole(on bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.hole && !on {
		close(l.heal)
		l.heal = make(chan struct{})
	}
	l.hole = on
}

// wait blocks while the link is cut.
func (l *link) wait() {
	l.mu.Lock()
	hole, heal := l.hole, l.heal
	l.mu.Unlock()
	if hole {
		<-heal
	}
}

func (l *link) relay(c net.Conn, target string) {
	defer c.Close()
	l.wait()
	s, e := net.Dial("tcp", target)
	if e != nil {
		return
	}
	defer s.Close()
	pipe := func(dst, src net.Conn) {
		buf := make([]byte, 4<<10)
		for {
			n, e := src.Read(buf)
			if n > 0 {
				l.wait()
				if _, e := dst.Write(buf[:n]); e != nil {
					break
				}
			}
			if e != nil {
				break
			}
		}
		c.Close()
		s.Close()
	}
	go pipe(s, c)
	pipe(c, s)
}
