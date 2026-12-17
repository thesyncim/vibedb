package snapshot

import (
	"context"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/sql/driver"
)

func TestJournalHandoff(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	ledger, e := driver.Open(filepath.Join(t.TempDir(), "control"))
	if e != nil {
		t.Fatal(e)
	}
	defer ledger.Close()
	participant := func() Handoff {
		s, e := ledger.NewSession(ctx)
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { s.Close() })
		return Handoff{"first", s}
	}
	h := participant()
	if e = InitLedger(ctx, h.Ledger); e != nil {
		t.Fatal(e)
	}
	path := filepath.Join(t.TempDir(), "source")
	db, e := vibedb.Open(path)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	seed(t, db)
	p, m, src := streamPair(t, db)
	other, e := src.OpenCursor(ctx, t.TempDir())
	if e != nil {
		t.Fatal(e)
	}
	defer other.Close()
	if e = h.Release(ctx, p); !errors.Is(e, ErrNotReady) {
		t.Fatal(e)
	}
	if e = h.Resume(ctx, path, p.Position()); e == nil {
		t.Fatal("unfenced release")
	}
	execSQL(t, db, "INSERT INTO items (id,kind) VALUES (2,'a')")
	pos := step(t, p)
	step(t, m)
	step(t, other)
	ticket, _ := h.ticket(pos)
	var done [2]chan error
	var dst [2]string
	for i, mirror := range []*Cursor{m, other} {
		client := participant()
		dst[i] = filepath.Join(t.TempDir(), "active")
		done[i] = make(chan error, 1)
		go func() { done[i] <- client.Promote(ctx, mirror.root, pos, dst[i]) }()
	}
	for {
		state, e := h.state(ctx, ticket)
		if e != nil {
			t.Fatal(e)
		}
		if state == "ready" {
			break
		}
		select {
		case e := <-done[0]:
			t.Fatal(e)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	if e = h.Release(ctx, p); e != nil {
		t.Fatal(e)
	}
	if e = h.Resume(ctx, path, pos); e != nil {
		t.Fatal(e)
	}
	if d, e := vibedb.Open(path); e == nil {
		d.Close()
		t.Fatal("source reopened")
	}
	winners := 0
	for i, ch := range done {
		if e := <-ch; errors.Is(e, ErrSuperseded) {
			if _, e = os.Stat(dst[i]); !errors.Is(e, os.ErrNotExist) {
				t.Fatal(e)
			}
			continue
		} else if e != nil {
			t.Fatal(e)
		}
		winners++
		if e = h.Promote(ctx, m.root, pos, dst[i]); e != nil {
			t.Fatal(e)
		}
		d, e := vibedb.Open(filepath.Join(dst[i], "data.vdb"))
		if e != nil {
			t.Fatal(e)
		}
		execSQL(t, d, "INSERT INTO items (id,kind) VALUES (3,'a')")
		d.Close()
	}
	if winners != 1 {
		t.Fatal(winners)
	}
}

func TestJournalFollow(t *testing.T) {
	db := openSource(t, "local")
	seed(t, db)
	p, m, _ := streamPair(t, db)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	updates := make(chan Position, 4)
	done := make(chan error, 1)
	go func() { done <- m.Follow(ctx, time.Millisecond, func(pos Position) { updates <- pos }) }()
	for _, stmt := range []string{"INSERT INTO items (id,kind) VALUES (2,'a')", "CREATE TABLE other (id BIGINT PRIMARY KEY)", "INSERT INTO items (id,kind) VALUES (3,'a')"} {
		execSQL(t, db, stmt)
		want := step(t, p)
		select {
		case got := <-updates:
			if got != want {
				t.Fatal(got, want)
			}
		case e := <-done:
			t.Fatal(e)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if e := m.Close(); e != nil {
		t.Fatal(e)
	}
	if e := <-done; !errors.Is(e, context.Canceled) && !errors.Is(e, os.ErrClosed) {
		t.Fatal(e)
	}
	checkRows(t, m.root, "", 3)
}

// Simulate losing the coordinator after the catalog rename but before the
// ledger update. No worker may claim until the durable decision is read.
func TestJournalInterruptedRelease(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "source")
	db, e := vibedb.Open(path)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	seed(t, db)
	p, m, _ := streamPair(t, db)
	h := Handoff{"interrupted", openSource(t, "local")}
	if e = InitLedger(ctx, h.Ledger); e != nil {
		t.Fatal(e)
	}
	ready := func(pos Position) string {
		ticket, e := h.ticket(pos)
		if e != nil {
			t.Fatal(e)
		}
		if _, e = h.Ledger.Exec(ctx, "INSERT INTO vibedb_handoffs (ticket,holder) VALUES (?, 'ready')", ticket); e != nil {
			t.Fatal(e)
		}
		return ticket
	}
	old := p.Position()
	ready(old)
	execSQL(t, db, "INSERT INTO items (id,kind) VALUES (2,'a')")
	if e = h.Release(ctx, p); e == nil {
		t.Fatal("released stale standby")
	}
	pos := step(t, p)
	step(t, m)
	ticket := ready(pos)
	if e = p.tail.Fence(ctx, p.local, ticket); e != nil {
		t.Fatal(e)
	}
	p.Close()
	wrong := h
	wrong.Name += "-other"
	if c, e := wrong.OpenFencedCursor(path, p.root); e == nil {
		c.Close()
		t.Fatal("wrong transfer accepted")
	}
	recovered, e := h.OpenFencedCursor(path, p.root)
	if e != nil {
		t.Fatal(e)
	}
	defer recovered.Close()
	if _, e := recovered.Next(ctx); !errors.Is(e, os.ErrClosed) {
		t.Fatal(e)
	}
	srv := httptest.NewTLSServer(recovered.Handler("token"))
	defer srv.Close()
	late, e := (Source{URL: srv.URL, Token: "token", Client: srv.Client()}).OpenCursor(ctx, t.TempDir())
	if e != nil {
		t.Fatal(e)
	}
	defer late.Close()
	if got := step(t, late); got != pos {
		t.Fatal(got, pos)
	}
	if e = h.Resume(ctx, path, old); e == nil {
		t.Fatal("released a different cut")
	}
	if state, e := h.state(ctx, ticket); e != nil || state != "ready" {
		t.Fatal(state, e)
	}
	if e = h.Resume(ctx, path, pos); e != nil {
		t.Fatal(e)
	}
	if e = h.Promote(ctx, m.root, pos, filepath.Join(t.TempDir(), "writer")); e != nil {
		t.Fatal(e)
	}
}

func BenchmarkJournalRestore(b *testing.B) {
	db := openSource(b, "local")
	seed(b, db)
	seedLarge(b, db)
	p, m, _ := streamPair(b, db)
	execSQL(b, db, "INSERT INTO items (id,kind) VALUES (10002,'a')")
	step(b, p)
	pos := step(b, m).String()
	dst := filepath.Join(b.TempDir(), "copy")
	b.ReportAllocs()
	for b.Loop() {
		if err := Restore(m.root, pos, dst); err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		if err := os.RemoveAll(dst); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
	}
}
