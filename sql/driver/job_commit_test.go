//go:build !norepl

package driver

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestCatalogJobFrame(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "catalog")
	open := func() (*Database, *Session) {
		db, err := Open(path)
		if err != nil {
			t.Fatal(err)
		}
		s, err := db.NewSession(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return db, s
	}
	db, s := open()
	for _, stmt := range []string{"CREATE TABLE accounts (id STRING PRIMARY KEY, score INTEGER)", "CREATE INDEX by_score ON accounts(score)"} {
		p := runtimePrepare(t, s, stmt)
		if _, err := p.Exec(ctx, nil); err != nil {
			t.Fatal(err)
		}
		p.Close()
	}
	jobs, err := s.Jobs(ctx)
	if err != nil || len(jobs) != 2 {
		t.Fatal(jobs, err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(path + ".jobs"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected independent journal %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	_, frame, err := splitCatalogCommit(raw)
	if err != nil || len(frame) == 0 {
		t.Fatal(len(frame), err)
	}
	frame[0] ^= 1
	if _, err := UnwrapCatalogEnvelope(raw); !errors.Is(err, ErrCatalogCorrupt) {
		t.Fatalf("corrupt job accepted: %v", err)
	}
	db, s = open()
	defer db.Close()
	defer s.Close()
	reopened, err := s.Jobs(ctx)
	if err != nil || len(reopened) != 2 || reopened[0] != jobs[0] || reopened[1] != jobs[1] || jobs[1].State != "succeeded" {
		t.Fatal(reopened, err)
	}
}

func BenchmarkCatalogJobDDL(b *testing.B) {
	ctx := b.Context()
	db, err := Open(filepath.Join(b.TempDir(), "catalog"))
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	s, err := db.NewSession(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	pair := func() {
		for _, text := range []string{"CREATE TABLE accounts (id STRING PRIMARY KEY, score INTEGER)", "DROP TABLE accounts"} {
			p, err := s.Prepare(ctx, text)
			if err != nil {
				b.Fatal(err)
			}
			if _, err = p.Exec(ctx, nil); err != nil {
				b.Fatal(err)
			}
			p.Close()
		}
	}
	for range 16 {
		pair()
	}
	b.ReportAllocs()
	for b.Loop() {
		pair()
	}
}

func TestJobSessionAdmission(t *testing.T) {
	for _, disk := range []bool{false, true} {
		s := pagedProcedureSession(t, disk, 0)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		verify := func(ctx context.Context, want error) {
			t.Helper()
			if _, err := s.Jobs(ctx); !errors.Is(err, want) {
				t.Fatal(err)
			}
			if ok, err := s.CancelJob(ctx, 1); ok || !errors.Is(err, want) {
				t.Fatal(ok, err)
			}
			if _, _, err := s.BeginImport(ctx, "cursor_input"); !errors.Is(err, want) {
				t.Fatal(err)
			}
		}
		before, err := s.Jobs(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		verify(ctx, context.Canceled)
		if jobs, err := s.Jobs(t.Context()); err != nil || len(jobs) != len(before) {
			t.Fatal(jobs, err)
		}
		if disk {
			publisher, err := (&Database{connector: s.conn.owner}).NewSession(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer publisher.Close()
			var c JournalCursor
			defer c.Close()
			if err := c.Stage(t.Context(), publisher, filepath.Join(t.TempDir(), "copy.vdb")); err != nil {
				t.Fatal(err)
			}
			if err := c.Fence(t.Context(), publisher, strings.Repeat("a", 64)); err != nil {
				t.Fatal(err)
			}
			verify(t.Context(), ErrDatabaseClosed)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		verify(t.Context(), ErrSessionClosed)
	}
}

func TestJobCancellationInvalidatesHandoff(t *testing.T) {
	ctx := t.Context()
	s := pagedProcedureSession(t, true, 0)
	ctl, err := (&Database{connector: s.conn.owner}).NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer ctl.Close()
	ctl.BindJobOwner("operator")
	var c JournalCursor
	defer c.Close()
	if err := c.Stage(ctx, s, filepath.Join(t.TempDir(), "copy.vdb")); err != nil {
		t.Fatal(err)
	}
	called := false
	err = c.Seal(ctx, s, func([]byte) (string, error) {
		called = true
		_, h, err := ctl.BeginImport(ctx, "cursor_input")
		if err != nil {
			t.Fatal(err)
		}
		defer h.Job().Complete(ctx, context.Canceled)
		if _, err := s.conn.db.imageTables("promotion"); err == nil || err.Error() != "unfinished local jobs" {
			t.Fatal(err)
		}
		if ok, err := ctl.CancelJob(ctx, h.Job().ID); !ok || err != nil {
			t.Fatal(ok, err)
		}
		return strings.Repeat("a", 64), nil
	})
	if !called || !errors.Is(err, storeio.ErrJournalGap) {
		t.Fatal(called, err)
	}
	if _, err := ctl.Jobs(ctx); err != nil {
		t.Fatal(err)
	}
}
