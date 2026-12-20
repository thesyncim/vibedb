package snapshot

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/sql/driver"
)

func execSQL(t testing.TB, s vibedb.DB, q string) {
	t.Helper()
	if _, err := s.Exec(t.Context(), q); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

func openSource(t testing.TB, mode string) vibedb.DB {
	t.Helper()
	if mode == "local" {
		s, e := vibedb.Open(filepath.Join(t.TempDir(), "local"))
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { s.Close() })
		return s
	}
	s := vibedb.OpenMemory()
	if mode == "memory" {
		t.Cleanup(func() { s.Close() })
		return s
	}
	a, b := net.Pipe()
	done := make(chan error, 1)
	go func() { done <- vibedb.ServeRemote(context.Background(), a, s) }()
	remote, e := vibedb.OpenRemote(t.Context(), b)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		remote.Close()
		if e := <-done; e != nil {
			t.Error(e)
		}
	})
	return remote
}

func checkRows(t testing.TB, root, id string, n int) {
	t.Helper()
	dst := filepath.Join(t.TempDir(), "clone")
	if err := Restore(root, id, dst); err != nil {
		t.Fatal(err)
	}
	s, err := vibedb.Open(filepath.Join(dst, "data.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	cur, err := s.Query(t.Context(), "SELECT id FROM items WHERE kind = 'a'")
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for cur.Next() {
		count++
	}
	if err = cur.Close(); err != nil || count != n {
		t.Fatal(count, n, err)
	}
	execSQL(t, s, "INSERT INTO items (id,kind) VALUES (99999999,'clone')")
}

func seed(t testing.TB, s vibedb.DB) {
	execSQL(t, s, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL)")
	execSQL(t, s, "CREATE INDEX by_kind ON items (kind)")
	execSQL(t, s, "INSERT INTO items (id,kind) VALUES (1,'a')")
}

func TestSnapshotLive(t *testing.T) {
	for _, mode := range []string{"local", "memory", "remote"} {
		t.Run(mode, func(t *testing.T) {
			s := openSource(t, mode)
			seed(t, s)
			root, dst := t.TempDir(), t.TempDir()
			source := Source{DB: s}
			first, err := source.Save(t.Context(), root)
			if err != nil {
				t.Fatal(err)
			}
			server := httptest.NewTLSServer(Handler(root, "token"))
			defer server.Close()
			peer := Source{URL: server.URL, Token: "token", Client: server.Client()}
			if got, e := peer.Save(t.Context(), dst); e != nil || got != first {
				t.Fatal(got, e)
			}
			execSQL(t, s, "INSERT INTO items (id,kind) VALUES (2,'a')")
			next, err := source.Save(t.Context(), root)
			if err != nil || next == first {
				t.Fatal(next, err)
			}
			if got, e := peer.Save(t.Context(), dst); e != nil || got != next {
				t.Fatal(got, e)
			}
			checkRows(t, dst, first, 1)
			checkRows(t, dst, next, 2)
			if err = s.Begin(t.Context(), vibedb.TxOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err = source.Save(t.Context(), root); err == nil {
				t.Fatal("captured a session transaction")
			}
			if err = s.Rollback(t.Context()); err != nil {
				t.Fatal(err)
			}
			if got, _ := os.ReadFile(filepath.Join(root, "CURRENT")); string(got) != next {
				t.Fatal("changed CURRENT")
			}
		})
	}
}

func TestSnapshotLiveTransaction(t *testing.T) {
	ctx := t.Context()
	db, err := driver.Open(filepath.Join(t.TempDir(), "local"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	w, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	r, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	seed(t, w)
	execSQL(t, w, "CREATE TABLE other (id BIGINT PRIMARY KEY, kind TEXT NOT NULL)")
	if err = w.Begin(ctx, vibedb.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"items", "other"} {
		execSQL(t, w, fmt.Sprintf("INSERT INTO %s (id,kind) VALUES (2,'a')", name))
	}
	root := t.TempDir()
	source := Source{DB: r}
	first, err := source.Save(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	if err = w.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	next, err := source.Save(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	checkRows(t, root, first, 1)
	checkRows(t, root, next, 2)
}

func BenchmarkSnapshotLive(b *testing.B) {
	for _, mode := range []string{"local", "memory", "remote"} {
		b.Run(mode, func(b *testing.B) {
			s := openSource(b, mode)
			seed(b, s)
			root := b.TempDir()
			source := Source{DB: s}
			if _, e := source.Save(b.Context(), root); e != nil {
				b.Fatal(e)
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := source.Save(b.Context(), root); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestSnapshotLivePoll(t *testing.T) {
	db := openSource(t, "local")
	seed(t, db)
	root := t.TempDir()
	poll := liveCapture(t.Context(), db, root, true)
	prev, err := poll()
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{"UPDATE items SET kind = 'b' WHERE id = 1", "DELETE FROM items WHERE id = 1", "CREATE TABLE emptytable (id BIGINT PRIMARY KEY)", "INSERT INTO emptytable (id) VALUES (9)", "DROP TABLE emptytable"} {
		if got, e := poll(); e != nil || got != prev {
			t.Fatal("unstable idle version", e)
		}
		execSQL(t, db, q)
		next, e := poll()
		if e != nil || next == prev {
			t.Fatal("missed change", q, e)
		}
		prev = next
	}
}

func BenchmarkSnapshotIdlePoll(b *testing.B) {
	db := openSource(b, "local")
	seed(b, db)
	poll := liveCapture(b.Context(), db, b.TempDir(), true)
	id, err := poll()
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if got, e := poll(); e != nil || got != id {
			b.Fatal(got, e)
		}
	}
}

func TestSnapshotPortablePages(t *testing.T) {
	for _, mode := range []string{"memory", "remote"} {
		t.Run(mode, func(t *testing.T) {
			s := openSource(t, mode)
			seed(t, s)
			for i := 2; i <= 513; i++ {
				if _, err := s.Exec(t.Context(), "INSERT INTO items (id,kind) VALUES (?,?)", i, "a"); err != nil {
					t.Fatal(err)
				}
			}
			root := t.TempDir()
			id, e := (Source{DB: s}).Save(t.Context(), root)
			if e != nil {
				t.Fatal(e)
			}
			checkRows(t, root, id, 513)
		})
	}
}

func TestSnapshotForeignKeys(t *testing.T) {
	for _, mode := range []string{"memory", "remote", "local"} {
		t.Run(mode, func(t *testing.T) {
			s := openSource(t, mode)
			seed(t, s)
			execSQL(t, s, "CREATE TABLE refs (id BIGINT PRIMARY KEY, target BIGINT NOT NULL REFERENCES items(id))")
			execSQL(t, s, "INSERT INTO refs (id,target) VALUES (10,1)")
			root := t.TempDir()
			id, err := (Source{DB: s}).Save(t.Context(), root)
			if err != nil {
				t.Fatal(err)
			}
			dst := filepath.Join(t.TempDir(), "clone")
			if err = Restore(root, id, dst); err != nil {
				t.Fatal(err)
			}
			out, e := vibedb.Open(filepath.Join(dst, "data.vdb"))
			if e != nil {
				t.Fatal(e)
			}
			defer out.Close()
			execSQL(t, out, "INSERT INTO refs (id,target) VALUES (11,1)")
			if _, e = out.Exec(t.Context(), "INSERT INTO refs (id,target) VALUES (12,2)"); !errors.Is(e, driver.ErrForeignKeyViolation) {
				t.Fatalf("missing FK: %v", e)
			}
		})
	}
}
