package driver

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/pageio"
)

func TestSimpleInsertLiteralConcurrentAndRBAC(t *testing.T) {
	ctx := context.Background()
	prev := pageio.DefaultWALSyncMethod()
	if err := pageio.SetDefaultWALSyncMethod(pageio.WALSyncFsync); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })

	path := filepath.Join(t.TempDir(), "conc_ins.db")
	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	admin, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	exec := func(s *Session, sql string) {
		t.Helper()
		p, err := s.Prepare(ctx, sql)
		if err != nil {
			t.Fatalf("prepare %q: %v", sql, err)
		}
		defer p.Close()
		if _, err := p.Exec(ctx, nil); err != nil {
			t.Fatalf("exec %q: %v", sql, err)
		}
	}
	exec(admin, `CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, body TEXT NOT NULL)`)

	// Concurrent literal inserts across 16 sessions must preserve atomic PK
	// uniqueness even when multiple workers race on the same IDs.
	const (
		workers = 16
		keys    = 64
	)
	var inserted atomic.Int64
	var dupes atomic.Int64
	var wg sync.WaitGroup
	gate := make(chan struct{})
	for w := range workers {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			s, err := db.NewSession(ctx)
			if err != nil {
				t.Errorf("NewSession(%d): %v", w, err)
				return
			}
			defer s.Close()
			<-gate
			for k := 1; k <= keys; k++ {
				q := fmt.Sprintf("INSERT INTO items (id, grp, val, body) VALUES (%d, %d, %d, 'row_%d_%d')", k, k%8, w, w, k)
				_, handled, err := s.TryExecSimpleInsert(ctx, q)
				if !handled {
					t.Errorf("TryExecSimpleInsert(%d, %d) unexpectedly not handled", w, k)
					return
				}
				if err == nil {
					inserted.Add(1)
				} else {
					dupes.Add(1)
				}
			}
		}(w)
	}
	close(gate)
	wg.Wait()
	if got := inserted.Load(); got != keys {
		t.Fatalf("inserted = %d, want %d (dupes=%d)", got, keys, dupes.Load())
	}
	if got := dupes.Load(); got != (workers-1)*keys {
		t.Fatalf("dupes = %d, want %d", got, (workers-1)*keys)
	}

	// Verify activeRole without INSERT privilege is strictly denied even on
	// the fast literal INSERT path.
	exec(admin, `CREATE ROLE ro_user`)
	exec(admin, `GRANT SELECT ON items TO ro_user`)
	ro, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	exec(ro, `SET ROLE ro_user`)
	_, _, roErr := ro.TryExecSimpleInsert(ctx, `INSERT INTO items (id, grp, val, body) VALUES (9999, 1, 1, 'denied')`)
	if roErr == nil {
		t.Fatal("expected permission denied for ro_user on TryExecSimpleInsert")
	}
}
