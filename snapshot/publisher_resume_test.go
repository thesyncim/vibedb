package snapshot

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/internal/storeio"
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
	for _, mode := range []string{"corrupt", "discontinuous-wal", "new-source"} {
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
			if mode == "discontinuous-wal" {
				name, off, raw, err := c.tail.Read(t.Context())
				if err != nil || name == "" {
					t.Fatal(name, err)
				}
				// Valid frame and record, wrong target position.
				if err = c.log.appendRecord(name, off+512, raw); err != nil {
					t.Fatal(err)
				}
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

func TestPublisherResumeSuffix(t *testing.T) {
	ctx := t.Context()
	db := openSource(t, "local")
	seed(t, db)
	src := Source{Name: "source", DB: db}
	dir := t.TempDir()
	c, err := src.OpenCursor(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	if err = c.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	execSQL(t, db, "INSERT INTO items (id,kind) VALUES (2,'a')")
	first := step(t, c)
	last := first
	// Cross the first journal capacity increase before the restart.
	for id := 3; id <= 17; id++ {
		if _, err := db.Exec(ctx, "INSERT INTO items (id,kind) VALUES (?,'a')", id); err != nil {
			t.Fatal(err)
		}
		last = step(t, c)
	}
	c.fault = context.Canceled
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
	execSQL(t, db, "INSERT INTO items (id,kind) VALUES (18,'a')")
	c, err = src.OpenCursor(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if c.Position() != last {
		t.Fatal("lost published prefix", c.Position(), last)
	}
	next := step(t, c)
	if next.Base != first.Base || next.End <= last.End {
		t.Fatal("unexpected next", next)
	}
	if ok, err := c.Next(ctx); ok || err != nil {
		t.Fatal("duplicate append", ok, err)
	}
	checkRows(t, dir, first.String(), 2)
	checkRows(t, dir, last.String(), 17)
	checkRows(t, dir, next.String(), 18)
}

// Reopen the same verified checkpoint without rewriting it between runs.
func BenchmarkPublisherResumeSuffix(b *testing.B) {
	ctx := b.Context()
	db := openSource(b, "local")
	seed(b, db)
	s := Source{Name: "publisher", DB: db}
	dir := b.TempDir()
	c, err := s.OpenCursor(ctx, dir)
	if err != nil {
		b.Fatal(err)
	}
	if err = c.Checkpoint(ctx); err != nil {
		b.Fatal(err)
	}
	base := c.Position()
	for i := range 16 {
		if _, err := db.Exec(ctx, "INSERT INTO items (id,kind) VALUES (?,'a')", i+2); err != nil {
			b.Fatal(err)
		}
		step(b, c)
	}
	benchmarkResumeAtTip(b, s, dir, c, base)
}

func BenchmarkPublisherResumeGroups(b *testing.B) {
	for _, test := range []struct {
		name string
		n    int
	}{{"two", 2}, {"sixteen", 16}} {
		b.Run(test.name, func(b *testing.B) {
			db := twoTableDB(b)
			s := Source{Name: "groups", DB: db}
			dir := b.TempDir()
			c, err := s.OpenCursor(b.Context(), dir)
			if err != nil {
				b.Fatal(err)
			}
			if err = c.Checkpoint(b.Context()); err != nil {
				b.Fatal(err)
			}
			base := c.Position()
			for i := range test.n {
				txPair(b, db, i+2)
				step(b, c)
			}
			benchmarkResumeAtTip(b, s, dir, c, base)
		})
	}
}

func benchmarkResumeAtTip(b *testing.B, s Source, dir string, c *Cursor, base Position) {
	ctx := b.Context()
	var err error
	want := c.Position()
	if want.Base != base.Base || want.End <= base.End {
		b.Fatal("unexpected snapshot")
	}
	c.fault = context.Canceled
	if err = c.Close(); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		c, err = s.OpenCursor(ctx, dir)
		if err != nil {
			b.Fatal(err)
		}
		if c.Position() != want {
			b.Fatal("reseeded", b.N, c.Position(), want)
		}
		c.fault = context.Canceled
		if err = c.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func TestPublisherResumeAtomicGroup(t *testing.T) {
	ctx := t.Context()
	db := twoTableDB(t)
	src := Source{Name: "pair", DB: db}
	dir := t.TempDir()
	c, err := src.OpenCursor(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if c != nil {
			c.Close()
		}
	}()
	for i := 2; i <= 5; i++ {
		if err = c.Checkpoint(ctx); err != nil {
			t.Fatal(err)
		}
		txPair(t, db, i)
		pos := step(t, c)
		c.fault = context.Canceled
		if err = c.Close(); err != nil {
			t.Fatal(err)
		}
		c, err = src.OpenCursor(ctx, dir)
		if err != nil {
			t.Fatal(err)
		}
		if c.Position() != pos {
			t.Fatal("lost grouped cut", i, pos, c.Position())
		}
		if ok, err := c.Next(ctx); ok || err != nil {
			t.Fatal("duplicate group", ok, err)
		}
	}
	checkPairCut(t, dir, c.Position(), 1, 1, 6)
}

func TestPublisherResumeGroups(t *testing.T) {
	ctx := t.Context()
	db := twoTableDB(t)
	src := Source{Name: "groups", DB: db}
	dir := t.TempDir()
	c, err := src.OpenCursor(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	if err = c.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	base := c.Position()
	var cuts []Position
	for i := 2; i <= 12; i++ {
		txPair(t, db, i)
		pos := step(t, c)
		if pos.Base != base.Base {
			t.Fatal("unexpected seed", i)
		}
		cuts = append(cuts, pos)
	}
	c.fault = context.Canceled
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
	txPair(t, db, 13)
	c, err = src.OpenCursor(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if c.Position() != cuts[len(cuts)-1] {
		t.Fatal("lost published groups", c.Position(), cuts[len(cuts)-1])
	}
	cuts = append(cuts, step(t, c))
	if ok, err := c.Next(ctx); ok || err != nil {
		t.Fatal("duplicate", ok, err)
	}
	for i, cut := range cuts {
		checkPairCut(t, dir, cut, 1, 1, int64(i+3))
	}
}

func checkPairCut(t *testing.T, dir string, pos Position, itemsStart, otherStart, end int64) {
	t.Helper()
	dst := filepath.Join(t.TempDir(), "copy")
	if err := Restore(dir, pos.String(), dst); err != nil {
		t.Fatal(err)
	}
	db, err := vibedb.Open(filepath.Join(dst, "data.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, table := range []string{"items", "other"} {
		want := itemsStart
		if table == "other" {
			want = otherStart
		}
		rows, err := db.Query(t.Context(), "SELECT id FROM "+table+" ORDER BY id")
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			if id, ok := rows.Cell(0).Int64(); !ok || id != want {
				t.Fatal(table, id, want)
			}
			want++
		}
		if err = rows.Close(); err != nil || want != end {
			t.Fatal(table, want, end, err)
		}
	}
}

func TestPublisherResumeMissingParticipant(t *testing.T) {
	ctx := t.Context()
	db := twoTableDB(t)
	execSQL(t, db, "CREATE TABLE third (id BIGINT PRIMARY KEY)")
	execSQL(t, db, "CREATE TABLE fourth (id BIGINT PRIMARY KEY)")
	execSQL(t, db, "INSERT INTO third VALUES (1)")
	execSQL(t, db, "INSERT INTO fourth VALUES (1)")
	s := Source{Name: "partial", DB: db}
	c, err := s.OpenCursor(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	saved, err := c.tail.ResumePoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	txPair(t, db, 2)
	txPair(t, db, 3)
	if err = db.Begin(ctx, vibedb.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	execSQL(t, db, "INSERT INTO third VALUES (2)")
	execSQL(t, db, "INSERT INTO fourth VALUES (2)")
	if err = db.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	_, _, raw, err := c.tail.ReadCut(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rest := storeio.ImageDelta(raw)
	var end int
	for len(rest) > 0 {
		end = len(raw) - len(rest)
		if _, _, _, _, err = rest.Take(); err != nil {
			t.Fatal(err)
		}
	}
	if end == 0 {
		t.Fatal("expected multiple entries")
	}
	if err = saved.ExtendGroup(raw[:end]); err != storeio.ErrJournalGap {
		t.Fatal("accepted incomplete group", err)
	}
	if err = saved.ExtendGroup(raw); err != nil {
		t.Fatal("rejected intact group after partial attempt", err)
	}
	if err = saved.ExtendGroup(raw); err != storeio.ErrJournalGap {
		t.Fatal("accepted duplicate group", err)
	}
}

func TestPublisherResumeMetadataScratch(t *testing.T) {
	db := openSource(t, "local")
	seed(t, db)
	dir := t.TempDir()
	c, err := (Source{Name: "publisher", DB: db}).OpenCursor(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err = c.Checkpoint(t.Context()); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, publisherCheckpoint)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// Valid JSON whitespace spans the normal read block. The saved checksum
	// must remain independent of the manifest and blob path workspace.
	var old publisherState
	if !old.decode(raw[:len(raw)-sha256.Size]) {
		t.Fatal("binary checkpoint")
	}
	legacy, err := json.Marshal(old)
	if err != nil {
		t.Fatal(err)
	}
	data := append(bytes.Repeat([]byte(" "), 70<<10), legacy...)
	key := sha256.Sum256(data)
	if err = os.WriteFile(path, append(data, key[:]...), 0600); err != nil {
		t.Fatal(err)
	}
	var saved publisherState
	if got, ok := c.readPublisherState(&saved); !ok || got != key || saved.Position != c.Position() {
		t.Fatal("oversized checkpoint", ok)
	}
	manifest, err := os.ReadFile(filepath.Join(dir, saved.Position.Base+".manifest"))
	if err != nil {
		t.Fatal(err)
	}
	m, err := parseSnapshot(saved.Position.Base, manifest)
	if err != nil {
		t.Fatal(err)
	}
	blob := filepath.Join(dir, blobName(m.Files.Hash("data.vdb")))
	if err = os.Rename(blob, blob+".moved"); err != nil {
		t.Fatal(err)
	}
	if _, ok := c.readPublisherState(new(publisherState)); ok {
		t.Fatal("accepted missing blob")
	}
	if err = os.Symlink(blob+".moved", blob); err != nil {
		t.Skip(err)
	}
	if _, ok := c.readPublisherState(new(publisherState)); ok {
		t.Fatal("accepted symlink blob")
	}
}

func BenchmarkPublisherExplicitCheckpoint(b *testing.B) {
	db := openSource(b, "local")
	seed(b, db)
	c, err := (Source{Name: "publisher", DB: db}).OpenCursor(b.Context(), b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()
	b.ReportAllocs()
	for i := 2; b.Loop(); i++ {
		b.StopTimer()
		if _, err := db.Exec(b.Context(), "INSERT INTO items (id,kind) VALUES (?,'a')", i); err != nil {
			b.Fatal(err)
		}
		step(b, c)
		b.StartTimer()
		if err = c.Checkpoint(b.Context()); err != nil {
			b.Fatal(err)
		}
	}
	raw, err := os.ReadFile(filepath.Join(c.root, publisherCheckpoint))
	if err != nil {
		b.Fatal(err)
	}
	var saved publisherState
	if !saved.decode(raw[:len(raw)-sha256.Size]) {
		b.Fatal("invalid checkpoint")
	}
	legacy, err := json.Marshal(saved)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportMetric(float64(len(raw)), "bytes/checkpoint")
	b.ReportMetric(float64(len(legacy)+sha256.Size), "bytes/legacy")
}
