package snapshot

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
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
	if !child && os.Getenv("VIBEDB_REPEAT_OPEN") != "" {
		for i := range 2 {
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestPublisherResumeProcessLoss$")
			cmd.Env = append(os.Environ(), "VIBEDB_PUBLISHER_LOSS_TEST="+dir, "VIBEDB_OPEN_ONLY="+string(rune('1'+i)))
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatal(err, string(out))
			}
		}
	}
	torn := !child && os.Getenv("VIBEDB_PUBLISHER_TORN_HINT") != ""
	if torn {
		hint := filepath.Join(dir, "db.tables", ".publisher-retention-v1")
		raw, err := os.ReadFile(hint)
		if err != nil {
			t.Fatal(err)
		}
		raw[len(raw)-1] ^= 1
		if err = os.WriteFile(hint, raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	db, err := vibedb.Open(filepath.Join(dir, "db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if child && os.Getenv("VIBEDB_OPEN_ONLY") != "" {
		if os.Getenv("VIBEDB_REPEAT_WRITES") != "" {
			first := 16
			if os.Getenv("VIBEDB_OPEN_ONLY") == "1" {
				execSQL(t, db, "UPDATE items SET kind='b' WHERE id=5")
				execSQL(t, db, "DELETE FROM items WHERE id=6")
			} else {
				first = 24
				execSQL(t, db, "UPDATE items SET kind='a' WHERE id=5")
				execSQL(t, db, "INSERT INTO items (id,kind) VALUES (6,'a')")
			}
			for i := first; i < first+8; i++ {
				if _, err := db.Exec(t.Context(), "INSERT INTO items (id,kind) VALUES (?,'a')", i); err != nil {
					t.Fatal(err)
				}
			}
		}
		os.Exit(0)
	}
	if child {
		if os.Getenv("VIBEDB_PUBLISHER_COLUMNAR") != "" {
			execSQL(t, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
			execSQL(t, db, "INSERT INTO items (id,kind) VALUES (1,'a')")
		} else {
			seed(t, db)
		}
	}
	src := Source{Name: "publisher", DB: db}
	root := filepath.Join(dir, "repo")
	early := !child && os.Getenv("VIBEDB_PUBLISHER_EARLY") != ""
	if early {
		execSQL(t, db, "INSERT INTO items (id,kind) VALUES (7,'a')")
		if os.Getenv("VIBEDB_PUBLISHER_OVERWRITE") != "" {
			for i := 8; i <= 15; i++ {
				if _, err := db.Exec(t.Context(), "INSERT INTO items (id,kind) VALUES (?,'a')", i); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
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
		if os.Getenv("VIBEDB_PUBLISHER_SUFFIX") != "" {
			execSQL(t, db, "INSERT INTO items (id,kind) VALUES (4,'a')")
			pos = step(t, p)
			if os.Getenv("VIBEDB_PUBLISHER_RECHECKPOINT") != "" {
				path := filepath.Join(dir, "db.tables", ".publisher-retention-v1")
				before, err := os.Stat(path)
				if err != nil {
					t.Fatal(err)
				}
				if err = p.Checkpoint(t.Context()); err != nil {
					t.Fatal(err)
				}
				after, err := os.Stat(path)
				if err != nil || !os.SameFile(before, after) {
					t.Fatal("rewrote unchanged source index", err)
				}
			}
		}
		if os.Getenv("VIBEDB_PUBLISHER_PENDING") != "" {
			execSQL(t, db, "INSERT INTO items (id,kind) VALUES (5,'a')")
			execSQL(t, db, "INSERT INTO items (id,kind) VALUES (6,'a')")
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
	if torn {
		if p.Position().String() == string(raw) {
			t.Fatal("unverified hint used")
		}
		checkRows(t, root, p.Position().String(), 14)
		return
	}
	if p.Position().String() != string(raw) {
		t.Fatal("reseeded after crash", string(raw), p.Position())
	}
	if os.Getenv("VIBEDB_PUBLISHER_PENDING") != "" {
		base := p.Position()
		checkRows(t, root, base.String(), 3)
		next := step(t, p)
		if next.Base != base.Base || next.End <= base.End {
			t.Fatal("lost recovered suffix", base, next)
		}
		count := 5
		if os.Getenv("VIBEDB_REPEAT_WRITES") != "" {
			count += 16
		}
		if early {
			count++
			if os.Getenv("VIBEDB_PUBLISHER_OVERWRITE") != "" {
				count += 8
			}
		}
		// The original journal stays live. Publish exactly one frame for
		// each standalone commit, including writes across source restarts.
		checkRows(t, root, next.String(), 4)
		frames := count - 3
		if os.Getenv("VIBEDB_REPEAT_WRITES") != "" {
			frames += 4
		}
		for frame := 2; frame <= frames; frame++ {
			prev := next
			next = step(t, p)
			if next.Base != base.Base || next.End <= prev.End {
				t.Fatal("lost journal continuity", prev, next)
			}
			if frame == 4 && os.Getenv("VIBEDB_REPEAT_WRITES") != "" {
				checkRows(t, root, next.String(), 3)
			}
		}
		checkRows(t, root, next.String(), count)
		if ok, err := p.Next(t.Context()); ok || err != nil {
			t.Fatal("duplicate append", ok, err)
		}
		execSQL(t, db, "INSERT INTO items (id,kind) VALUES (3,'a')")
		last := step(t, p)
		if last.Base != base.Base || last.End <= next.End {
			t.Fatal("lost post-recovery write", last)
		}
		checkRows(t, root, last.String(), count+1)
		return
	}
	if !early {
		execSQL(t, db, "INSERT INTO items (id,kind) VALUES (3,'a')")
	}
	base := p.Position()
	next := step(t, p)
	if next.Base != base.Base || next.End <= base.End {
		t.Fatal("append lost the recovered cursor", base, next)
	}
	want := 3
	if os.Getenv("VIBEDB_PUBLISHER_SUFFIX") != "" {
		want++
	}
	checkRows(t, root, next.String(), want)
}

func TestPublisherResumeProcessLossAfterCheckpoint(t *testing.T) {
	t.Setenv("VIBEDB_PUBLISHER_SUFFIX", "1")
	TestPublisherResumeProcessLoss(t)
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

func splitPublisher(tb testing.TB) (Source, string, *Cursor, Position) {
	tb.Helper()
	db := openSource(tb, "local")
	execSQL(tb, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
	execSQL(tb, db, "CREATE TABLE other (id BIGINT PRIMARY KEY)")
	s := Source{Name: "split", DB: db}
	dir := tb.TempDir()
	c, err := s.OpenCursor(tb.Context(), dir)
	if err != nil {
		tb.Fatal(err)
	}
	base := c.Position()
	execSQL(tb, db, columnarValues(0, 4096))
	step(tb, c)
	execSQL(tb, db, columnarValues(4096, 1))
	at := step(tb, c)
	if at.Base != base.Base {
		tb.Fatal("unexpected seed")
	}
	if err = c.Checkpoint(tb.Context()); err != nil {
		tb.Fatal(err)
	}
	cut, err := c.tail.ResumePoint(tb.Context())
	if err != nil {
		tb.Fatal(err)
	}
	for _, table := range cut.Tables {
		if table.Source.Generation != table.Replica.Generation {
			return s, dir, c, at
		}
	}
	tb.Fatal("fixture did not translate generations")
	return s, dir, c, at
}

func TestPublisherResumeTranslated(t *testing.T) {
	s, dir, c, base := splitPublisher(t)
	ctx := t.Context()
	execSQL(t, s.DB, columnarValues(4097, 1))
	first := step(t, c)
	for i := 4098; i <= 4100; i++ {
		txPair(t, s.DB, i)
		step(t, c)
	}
	last := c.Position()
	if last.Base != base.Base {
		t.Fatal("seed before restart")
	}
	c.fault = context.Canceled
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	txPair(t, s.DB, 4101)
	c, err := s.OpenCursor(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if c.Position() != last {
		t.Fatal("lost translated cuts", last, c.Position())
	}
	next := step(t, c)
	if next.Base != base.Base || next.End <= last.End {
		t.Fatal("lost base", next)
	}
	if ok, err := c.Next(ctx); ok || err != nil {
		t.Fatal("duplicate", ok, err)
	}
	for _, cut := range []struct {
		pos Position
		end int64
	}{{first, 4098}, {last, 4101}, {next, 4102}} {
		checkPairCut(t, dir, cut.pos, 0, 4098, cut.end)
	}
}

func BenchmarkPublisherResumeTranslated(b *testing.B) {
	s, dir, c, base := splitPublisher(b)
	for i := range 16 {
		txPair(b, s.DB, 4097+i)
		step(b, c)
	}
	benchmarkResumeAtTip(b, s, dir, c, base)
}

func overwrittenPublisher(t testing.TB) (Source, string, *Cursor, Position, Position) {
	ctx := t.Context()
	db := openSource(t, "local")
	execSQL(t, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
	s := Source{Name: "rotate", DB: db}
	dir := t.TempDir()
	c, err := s.OpenCursor(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	execSQL(t, db, columnarValues(0, 4096))
	before := step(t, c)
	if err = c.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	execSQL(t, db, columnarValues(4096, 1))
	after := step(t, c)
	if after.Base != before.Base {
		t.Fatal("lost seed during split")
	}
	return s, dir, c, before, after
}

func BenchmarkPublisherResumeOverwritten(b *testing.B) {
	s, dir, c, base, _ := overwrittenPublisher(b)
	benchmarkResumeAtTip(b, s, dir, c, base)
}

func TestPublisherResumeOverwrittenSplit(t *testing.T) {
	s, dir, c, before, after := overwrittenPublisher(t)
	ctx := t.Context()
	db := s.DB
	c.fault = context.Canceled
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	execSQL(t, db, columnarValues(4097, 1))
	c, err := s.OpenCursor(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if c.Position() != after {
		t.Fatal("lost split", c.Position(), after)
	}
	last := step(t, c)
	if last.Base != before.Base || last.End <= after.End {
		t.Fatal("lost tail", last)
	}
	if ok, err := c.Next(ctx); ok || err != nil {
		t.Fatal("duplicate", ok, err)
	}
	checkRows(t, dir, before.String(), 4096)
	checkRows(t, dir, after.String(), 4097)
	checkRows(t, dir, last.String(), 4098)
}

func rotatedPublisher(t testing.TB, mode string) (Source, string, *Cursor, Position) {
	t.Helper()
	ctx := t.Context()
	db := openSource(t, "local")
	execSQL(t, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
	s := Source{Name: "rotations", DB: db}
	dir := t.TempDir()
	c, err := s.OpenCursor(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	execSQL(t, db, columnarValues(0, 512))
	base := step(t, c)
	if err = c.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	for i := 512; i < 8704; i += 512 {
		execSQL(t, db, columnarValues(i, 512))
		if mode != "backlog" || i == 8192 {
			if pos := step(t, c); pos.Base != base.Base {
				t.Fatal("lost seed before restart", i)
			}
		}
		if mode == "early" && i == 2048 {
			pos := c.Position()
			c.fault = context.Canceled
			if err = c.Close(); err != nil {
				t.Fatal(err)
			}
			c, err = s.OpenCursor(ctx, dir)
			if err != nil {
				t.Fatal(err)
			}
			if c.Position() != pos {
				t.Fatal("lost early cursor")
			}
		}
	}
	return s, dir, c, base
}

func TestPublisherResumeMultipleRotations(t *testing.T) {
	for _, name := range []string{"stream", "backlog", "early"} {
		t.Run(name, func(t *testing.T) {
			s, dir, c, base := rotatedPublisher(t, name)
			pos := c.Position()
			c.fault = context.Canceled
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
			execSQL(t, s.DB, columnarValues(8704, 1))
			c, err := s.OpenCursor(t.Context(), dir)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			if c.Position() != pos {
				t.Fatal("lost rotations", c.Position(), pos)
			}
			last := step(t, c)
			if last.Base != base.Base || last.End <= pos.End {
				t.Fatal("lost suffix", last)
			}
			if ok, err := c.Next(t.Context()); ok || err != nil {
				t.Fatal("duplicate append", ok, err)
			}
			checkRows(t, dir, base.String(), 512)
			checkRows(t, dir, pos.String(), 8704)
			checkRows(t, dir, last.String(), 8705)
			// No new publisher checkpoint. Cross another split and reopen again.
			for i := 8705; i < 12801; i += 512 {
				execSQL(t, s.DB, columnarValues(i, 512))
				last = step(t, c)
			}
			if last.Base != base.Base {
				t.Fatal("lost seed before second restart")
			}
			c.fault = context.Canceled
			if err = c.Close(); err != nil {
				t.Fatal(err)
			}
			again, err := s.OpenCursor(t.Context(), dir)
			if err != nil {
				t.Fatal(err)
			}
			defer again.Close()
			if again.Position() != last {
				t.Fatal("lost second restart", again.Position(), last)
			}
			checkRows(t, dir, last.String(), 12801)
		})
	}
}

func BenchmarkPublisherResumeMultipleRotations(b *testing.B) {
	s, dir, c, base := rotatedPublisher(b, "stream")
	benchmarkResumeAtTip(b, s, dir, c, base)
}

func offlinePublisher(t testing.TB, count int) (Source, string, Position) {
	t.Helper()
	ctx := t.Context()
	db := openSource(t, "local")
	execSQL(t, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
	s := Source{Name: "offline", DB: db}
	dir := t.TempDir()
	c, err := s.OpenCursor(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	execSQL(t, db, columnarValues(0, 512))
	base := step(t, c)
	if err = c.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
	for i := 512; i < count; i += 512 {
		execSQL(t, db, columnarValues(i, min(count-i, 512)))
	}
	return s, dir, base
}

func TestPublisherResumeOfflineSplits(t *testing.T) {
	s, dir, base := offlinePublisher(t, 8704)
	ctx := t.Context()
	idle, err := s.OpenCursor(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	if idle.Position() != base {
		t.Fatal("lost offline cut", idle.Position(), base)
	}
	if err = idle.Close(); err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		c, err := s.OpenCursor(ctx, dir)
		if err != nil {
			t.Fatal(err)
		}
		if c.Position() != base {
			t.Fatal("reseeded offline history", i, base, c.Position())
		}
		last := step(t, c)
		if last.Base != base.Base || last.End <= base.End {
			t.Fatal("lost seed", last)
		}
		if ok, err := c.Next(ctx); ok || err != nil {
			t.Fatal("duplicate append", ok, err)
		}
		if err = c.Close(); err != nil {
			t.Fatal(err)
		}
		checkRows(t, dir, last.String(), 8704+i*4096)
		base = last
		if i == 0 {
			for at := 8704; at < 12800; at += 512 {
				execSQL(t, s.DB, columnarValues(at, 512))
			}
		}
	}
}

func TestPublisherResumeOfflineStaleCheckpoint(t *testing.T) {
	ctx := t.Context()
	db := openSource(t, "local")
	execSQL(t, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
	s := Source{Name: "stale", DB: db}
	dir := t.TempDir()
	c, err := s.OpenCursor(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	execSQL(t, db, columnarValues(0, 512))
	base := step(t, c)
	if err = c.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, publisherCheckpoint)
	stale, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	execSQL(t, db, columnarValues(512, 512))
	step(t, c)
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
	for i := 1024; i < 4608; i += 512 {
		execSQL(t, db, columnarValues(i, 512))
	}
	if err = os.WriteFile(path, stale, 0600); err != nil {
		t.Fatal(err)
	}
	c, err = s.OpenCursor(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if c.Position().Base == base.Base {
		t.Fatal("stale checkpoint claimed newer retention")
	}
	checkRows(t, dir, c.Position().String(), 4608)
}

// Repeatedly reclaim the same offline history. Publishing it would
// acknowledge the split and change the workload for the next iteration.
func BenchmarkPublisherResumeOffline(b *testing.B) {
	s, dir, base := offlinePublisher(b, 8704)
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		c, err := s.OpenCursor(ctx, dir)
		if err != nil {
			b.Fatal(err)
		}
		if c.Position() != base {
			b.Fatal("reseeded", c.Position())
		}
		if err = c.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func TestPublisherResumeProcessLossPending(t *testing.T) {
	t.Setenv("VIBEDB_PUBLISHER_SUFFIX", "1")
	t.Setenv("VIBEDB_PUBLISHER_PENDING", "1")
	TestPublisherResumeProcessLoss(t)
}

func TestPublisherResumeProcessLossPendingColumnar(t *testing.T) {
	t.Setenv("VIBEDB_PUBLISHER_COLUMNAR", "1")
	TestPublisherResumeProcessLossPending(t)
}

func TestPublisherResumeProcessLossEarlyWrite(t *testing.T) {
	t.Setenv("VIBEDB_PUBLISHER_EARLY", "1")
	TestPublisherResumeProcessLossPending(t)
}

func TestPublisherResumeProcessLossEarlyWriteCaughtUp(t *testing.T) {
	t.Setenv("VIBEDB_PUBLISHER_EARLY", "1")
	TestPublisherResumeProcessLossAfterCheckpoint(t)
}

func TestPublisherResumeProcessLossEarlyWriteColumnar(t *testing.T) {
	t.Setenv("VIBEDB_PUBLISHER_COLUMNAR", "1")
	TestPublisherResumeProcessLossEarlyWrite(t)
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

func TestPublisherResumeProcessLossOverwriteUnread(t *testing.T) {
	t.Setenv("VIBEDB_PUBLISHER_OVERWRITE", "1")
	TestPublisherResumeProcessLossEarlyWrite(t)
}

func TestPublisherResumeProcessLossOverwriteUnreadColumnar(t *testing.T) {
	t.Setenv("VIBEDB_PUBLISHER_COLUMNAR", "1")
	TestPublisherResumeProcessLossOverwriteUnread(t)
}

func TestPublisherResumeProcessLossTornHint(t *testing.T) {
	t.Setenv("VIBEDB_PUBLISHER_TORN_HINT", "1")
	TestPublisherResumeProcessLossOverwriteUnread(t)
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

func TestPublisherResumeProcessLossRepeatedCheckpoint(t *testing.T) {
	t.Setenv("VIBEDB_PUBLISHER_RECHECKPOINT", "1")
	TestPublisherResumeProcessLossOverwriteUnread(t)
}

func TestPublisherResumeRepeatedCrash(t *testing.T) {
	t.Setenv("VIBEDB_REPEAT_OPEN", "1")
	t.Run("row", TestPublisherResumeProcessLossOverwriteUnread)
	t.Run("columnar", TestPublisherResumeProcessLossOverwriteUnreadColumnar)
}

func TestPublisherResumeRepeatedCrashWithWrites(t *testing.T) {
	t.Setenv("VIBEDB_REPEAT_WRITES", "1")
	TestPublisherResumeRepeatedCrash(t)
}

// Lose both publisher and source, then lose the source again after a
// new transaction. No graceful close may fold the prepare windows.
func TestPublisherResumeTransactionCrashes(t *testing.T) {
	dir := os.Getenv("VIBEDB_PAIR_CRASH_DIR")
	phase := os.Getenv("VIBEDB_PAIR_CRASH_PHASE")
	if dir == "" {
		dir = t.TempDir()
		for _, stage := range []string{"seed", "write"} {
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestPublisherResumeTransactionCrashes$")
			cmd.Env = append(os.Environ(), "VIBEDB_PAIR_CRASH_DIR="+dir, "VIBEDB_PAIR_CRASH_PHASE="+stage)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatal(stage, err, string(out))
			}
		}
	}
	db, err := vibedb.Open(filepath.Join(dir, "db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if phase == "seed" {
		seed(t, db)
		execSQL(t, db, "CREATE TABLE other (id BIGINT PRIMARY KEY)")
		execSQL(t, db, "INSERT INTO other (id) VALUES (1)")
		txPair(t, db, 2)
	}
	if phase == "write" {
		txPair(t, db, 5)
		os.Exit(0)
	}
	root := filepath.Join(dir, "repo")
	p, err := (Source{Name: "pair", DB: db}).OpenCursor(t.Context(), root)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if phase == "seed" {
		txPair(t, db, 3)
		cut := step(t, p)
		if err = p.Checkpoint(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(dir, "pos"), []byte(cut.String()), 0600); err != nil {
			t.Fatal(err)
		}
		txPair(t, db, 4)
		os.Exit(0)
	}
	saved, err := os.ReadFile(filepath.Join(dir, "pos"))
	if err != nil || p.Position().String() != string(saved) {
		t.Fatal("lost published group", err, string(saved), p.Position())
	}
	base := p.Position().Base
	// Both outstanding decisions changed both tables. Next publishes
	// the pending group as one atomic cut.
	checkPairCut(t, root, p.Position(), 1, 1, 4)
	for i := 5; i <= 6; i++ {
		if i == 6 {
			txPair(t, db, i)
		}
		cut := step(t, p)
		if cut.Base != base {
			t.Fatal("reseeded", i)
		}
		checkPairCut(t, root, cut, 1, 1, int64(i+1))
	}
	if ok, err := p.Next(t.Context()); ok || err != nil {
		t.Fatal("duplicate group", ok, err)
	}
}

const restartBacklog = 26624

func TestPublisherResumeCrashAcrossColumnarSplit(t *testing.T) {
	if os.Getenv("VIBEDB_CRASH_SPLIT_DIR") != "" {
		resumeAcrossColumnarSplit(t, 0, false)
		return
	}
	t.Run("immediate", func(t *testing.T) { resumeAcrossColumnarSplit(t, 0, false) })
	t.Run("writers-first", func(t *testing.T) { resumeAcrossColumnarSplit(t, 7808, false) })
	// Random padding keeps its size in the packed journal, so the backlog
	// spills the archive, and passes storeio.MaxImageDelta when it is wide.
	t.Run("second-crash", func(t *testing.T) {
		t.Setenv("VIBEDB_SPLIT_PAD", "64")
		resumeAcrossColumnarSplit(t, restartBacklog, true)
	})
	t.Run("large-archive", func(t *testing.T) {
		t.Setenv("VIBEDB_SPLIT_PAD", "1408")
		resumeAcrossColumnarSplit(t, restartBacklog, true)
	})
}

func resumeAcrossColumnarSplit(t *testing.T, ahead int, twice bool) {
	dir := os.Getenv("VIBEDB_CRASH_SPLIT_DIR")
	child := dir != ""
	if !child {
		dir = t.TempDir()
		for phase := 0; phase <= 1; phase++ {
			if phase == 1 && !twice {
				break
			}
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestPublisherResumeCrashAcrossColumnarSplit$")
			cmd.Env = append(os.Environ(), "VIBEDB_CRASH_SPLIT_DIR="+dir)
			if phase == 1 {
				cmd.Env = append(cmd.Env, "VIBEDB_SPLIT_WRITER=1")
			}
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatal(err, string(out))
			}
		}
	}
	db, err := vibedb.Open(filepath.Join(dir, "db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	writer := os.Getenv("VIBEDB_SPLIT_WRITER") == "1"
	if writer {
		ahead = restartBacklog
	}
	pad, _ := strconv.Atoi(os.Getenv("VIBEDB_SPLIT_PAD"))
	if child && !writer {
		if pad != 0 {
			execSQL(t, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL, pad TEXT) USING columnar")
		} else {
			execSQL(t, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
		}
	}

	// Let ordinary writers reuse the previous window before reattachment.
	if writer || (!child && !twice) {
		for i := 0; i < ahead; i += 512 {
			if pad != 0 {
				execSQL(t, db, randomPadInsert(4097+i, pad))
			} else {
				execSQL(t, db, columnarValues(4097+i, min(512, ahead-i)))
			}
		}
	}
	if writer {
		os.Exit(0)
	}
	root := filepath.Join(dir, "repo")
	p, err := (Source{Name: "split", DB: db}).OpenCursor(t.Context(), root)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if child {
		execSQL(t, db, columnarValues(0, 3584))
		saved := step(t, p)
		if err = p.Checkpoint(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(dir, "pos"), []byte(saved.String()), 0600); err != nil {
			t.Fatal(err)
		}
		execSQL(t, db, columnarValues(3584, 512))
		execSQL(t, db, columnarValues(4096, 1))
		os.Exit(0)
	}
	saved, err := os.ReadFile(filepath.Join(dir, "pos"))
	if err != nil || p.Position().String() != string(saved) {
		t.Fatal("lost split checkpoint", err, string(saved), p.Position())
	}
	before := p.Position()
	after := step(t, p)
	if after.Base != before.Base {
		t.Fatal("new seed")
	}
	checkRows(t, root, after.String(), 4097+ahead)
	if ok, err := p.Next(t.Context()); ok || err != nil {
		t.Fatal("duplicate", ok, err)
	}
	execSQL(t, db, columnarValues(4097+ahead, 1))
	last := step(t, p)
	if last.Base != before.Base {
		t.Fatal("lost continuity")
	}
	if twice {
		files, err := filepath.Glob(filepath.Join(dir, "db.tables", "*.vjc.vsplit"))
		if err != nil || len(files) != 1 {
			t.Fatal("missing recovery file", files, err)
		}
		if info, err := os.Stat(files[0]); err != nil || info.Size() <= storeio.SplitArchiveLimit || pad == 1408 && info.Size() <= int64(storeio.MaxImageDelta) {
			t.Fatal("expected spilled restart", info, err)
		}
		if err = p.Checkpoint(t.Context()); err != nil {
			t.Fatal(err)
		}
		if _, err = os.Stat(files[0]); !os.IsNotExist(err) {
			t.Fatal("recovery file still present", err)
		}
	}
	checkRows(t, root, last.String(), 4098+ahead)
}
