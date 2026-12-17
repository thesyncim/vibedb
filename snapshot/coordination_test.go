package snapshot

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/sql/driver"
)

// Delay the old owner's response across a successful publication by a
// different process-equivalent worker with an independent destination.
func TestSnapshotLedgerTakeover(t *testing.T) {
	ctx := t.Context()
	db, err := driver.Open(filepath.Join(t.TempDir(), "control"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	a, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if err = InitLedger(ctx, a); err != nil {
		t.Fatal(err)
	}
	src, one, two := t.TempDir(), t.TempDir(), t.TempDir()
	first := snapshotTestVersion(t, src, []byte("first"))
	h := Handler(src, "key")
	var stall atomic.Bool
	started, resume := make(chan struct{}), make(chan struct{})
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/CURRENT" && stall.CompareAndSwap(true, false) {
			data, e := os.ReadFile(filepath.Join(src, "CURRENT"))
			if e != nil {
				t.Error(e)
			}
			close(started)
			select {
			case <-resume:
			case <-r.Context().Done():
				return
			}
			w.Write(data)
			return
		}
		h.ServeHTTP(w, r)
	}))
	defer server.Close()
	defer func() {
		select {
		case <-resume:
		default:
			close(resume)
		}
	}()
	leader := Source{URL: server.URL, Token: "key", Client: server.Client(), Ledger: a, Name: "test"}
	standby := leader
	standby.Ledger = b
	if id, e := leader.Save(ctx, one); e != nil || id != first {
		t.Fatal(id, e)
	}
	snapshotTestVersion(t, src, []byte("second"))
	stall.Store(true)
	done := make(chan error, 1)
	go func() { _, e := leader.Save(ctx, one); done <- e }()
	select {
	case <-started:
	case e := <-done:
		t.Fatal(e)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	latest := snapshotTestVersion(t, src, []byte("third"))
	if id, e := standby.Save(ctx, two); e != nil || id != latest {
		t.Fatal(id, e)
	}
	close(resume)
	if e := <-done; e == nil {
		t.Fatal("stale worker replaced new version")
	}
	if v, e := os.ReadFile(filepath.Join(one, "CURRENT")); e != nil || string(v) != first {
		t.Fatal("published losing version", e)
	}
	if id, e := leader.Save(ctx, one); e != nil || id != latest {
		t.Fatal(id, e)
	}
	got, e := readHead(ctx, b, "test", server.URL)
	if e != nil || got.id != latest || got.revision != 2 {
		t.Fatal(got, e)
	}
}
