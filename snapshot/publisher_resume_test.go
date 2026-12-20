package snapshot

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb"
)

func TestPublisherResume(t *testing.T) {
	db := openSource(t, "local")
	seed(t, db)
	s := Source{Name: "publisher", DB: db}
	dir := t.TempDir()
	ctx := t.Context()
	open := func() *Cursor {
		c, e := s.OpenCursor(ctx, dir)
		if e != nil {
			t.Fatal(e)
		}
		return c
	}
	p := open()
	execSQL(t, db, "INSERT INTO items (id,kind) VALUES (2,'a')")
	saved := step(t, p)
	if err := p.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	// Simulate process loss without running the orderly checkpoint.
	p.fault = context.Canceled
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	execSQL(t, db, "INSERT INTO items (id,kind) VALUES (3,'a')")
	p = open()
	defer p.Close()
	if p.Position() != saved {
		t.Fatal("reseeded", p.Position(), saved)
	}
	next := step(t, p)
	if next.Base != saved.Base || next.End <= saved.End {
		t.Fatal(next)
	}
	checkRows(t, dir, next.String(), 3)
}

func BenchmarkPublisherResume(b *testing.B) {
	db := openSource(b, "local")
	seed(b, db)
	s := Source{Name: "publisher", DB: db}
	dir := b.TempDir()
	p, e := s.OpenCursor(b.Context(), dir)
	if e != nil {
		b.Fatal(e)
	}
	pos := p.Position()
	if err := p.Close(); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		c, e := s.OpenCursor(b.Context(), dir)
		if e != nil {
			b.Fatal(e)
		}
		if c.Position() != pos {
			b.Fatal("unexpected reseed")
		}
		if e = c.Close(); e != nil {
			b.Fatal(e)
		}
	}
}

func TestPublisherResumeFallback(t *testing.T) {
	for _, mode := range []string{"corrupt", "newer-wal", "new-source"} {
		t.Run(mode, func(t *testing.T) {
			db := openSource(t, "local")
			seed(t, db)
			src := Source{Name: "publisher", DB: db}
			dir := t.TempDir()
			c, err := src.OpenCursor(t.Context(), dir)
			if err != nil {
				t.Fatal(err)
			}
			before := c.Position()
			if err = c.Checkpoint(t.Context()); err != nil {
				t.Fatal(err)
			}
			execSQL(t, db, "INSERT INTO items (id,kind) VALUES (2,'a')")
			if mode == "newer-wal" {
				step(t, c)
			}
			c.fault = context.Canceled
			if err = c.Close(); err != nil {
				t.Fatal(err)
			}
			if mode == "corrupt" {
				if err = os.WriteFile(filepath.Join(dir, publisherCheckpoint), []byte("torn"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			count := 2
			if mode == "new-source" {
				src.DB = openSource(t, "local")
				seed(t, src.DB)
				count = 1
			}
			resumed, err := src.OpenCursor(t.Context(), dir)
			if err != nil {
				t.Fatal(err)
			}
			defer resumed.Close()
			if resumed.Position().Base == before.Base {
				t.Fatal("unverified cursor accepted")
			}
			checkRows(t, dir, resumed.Position().String(), count)
		})
	}
}

func TestPublisherResumeProcessLoss(t *testing.T) {
	dir := os.Getenv("VIBEDB_PUBLISHER_LOSS_TEST")
	child := dir != ""
	if !child {
		dir = t.TempDir()
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestPublisherResumeProcessLoss$")
		cmd.Env = append(os.Environ(), "VIBEDB_PUBLISHER_LOSS_TEST="+dir)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatal(err, string(out))
		}
	}
	db, err := vibedb.Open(filepath.Join(dir, "db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if child {
		seed(t, db)
	}
	src := Source{Name: "publisher", DB: db}
	root := filepath.Join(dir, "repo")
	p, err := src.OpenCursor(t.Context(), root)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if child {
		execSQL(t, db, "INSERT INTO items (id,kind) VALUES (2,'a')")
		pos := step(t, p)
		if err = p.Checkpoint(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(dir, "pos"), []byte(pos.String()), 0600); err != nil {
			t.Fatal(err)
		}
		os.Exit(0)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "pos"))
	if err != nil {
		t.Fatal(err)
	}
	if p.Position().String() != string(raw) {
		t.Fatal("reseeded after crash", string(raw), p.Position())
	}
	execSQL(t, db, "INSERT INTO items (id,kind) VALUES (3,'a')")
	base := p.Position()
	next := step(t, p)
	if next.Base != base.Base || next.End <= base.End {
		t.Fatal("append lost the recovered cursor", base, next)
	}
	checkRows(t, root, next.String(), 3)
}
