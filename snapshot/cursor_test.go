package snapshot

import (
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func streamPair(t testing.TB, s vibedb.DB) (*Cursor, *Cursor, Source) {
	t.Helper()
	producer, e := (Source{DB: s, Name: "test"}).OpenCursor(t.Context(), t.TempDir())
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { producer.Close() })
	server := httptest.NewTLSServer(producer.Handler("key"))
	t.Cleanup(server.Close)
	source := Source{URL: server.URL, Token: "key", Client: server.Client()}
	mirror, e := source.OpenCursor(t.Context(), t.TempDir())
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { mirror.Close() })
	if mirror.Position() != producer.Position() {
		t.Fatal("different bases")
	}
	return producer, mirror, source
}

func step(t testing.TB, c *Cursor) Position {
	t.Helper()
	ok, e := c.Next(t.Context())
	if !ok || e != nil {
		t.Fatal("advance", ok, e)
	}
	return c.Position()
}

func TestJournalCursor(t *testing.T) {
	db := openSource(t, "local")
	seed(t, db)
	p, m, source := streamPair(t, db)
	base := p.Position()
	if ok, e := p.Next(t.Context()); ok || e != nil {
		t.Fatal(ok, e)
	}
	for i := 2; i <= 4; i++ {
		execSQL(t, db, fmt.Sprintf("INSERT INTO items (id,kind) VALUES (%d,'a')", i))
	}
	for i := 2; i <= 4; i++ {
		pos := step(t, p)
		if pos.Base != base.Base || pos.End <= 0 {
			t.Fatal("unexpected reset", pos)
		}
		if got := step(t, m); got != pos {
			t.Fatal(got, pos)
		}
		checkRows(t, m.root, pos.String(), i)
	}
	checkRows(t, m.root, base.String(), 1)
	checkRows(t, m.root, "", 4)
	last := m.Position()
	if e := m.Close(); e != nil {
		t.Fatal(e)
	}
	path := filepath.Join(m.root, last.Base+".wal")
	file, e := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = file.Write([]byte{1, 2}); e != nil {
		t.Fatal(e)
	}
	file.Close()
	recovered, e := source.OpenCursor(t.Context(), m.root)
	if e != nil {
		t.Fatal(e)
	}
	defer recovered.Close()
	if recovered.Position() != last {
		t.Fatal("lost synced position")
	}
	execSQL(t, db, "CREATE TABLE additional (id BIGINT PRIMARY KEY)")
	if next := step(t, p); next.Base == last.Base || step(t, recovered) != next {
		t.Fatal("DDL rebase")
	}
}

func BenchmarkJournalCursor(b *testing.B) {
	db := openSource(b, "local")
	seed(b, db)
	seedLarge(b, db)
	p, _, _ := streamPair(b, db)
	b.Run("idle", func(b *testing.B) {
		for b.Loop() {
			if ok, e := p.Next(b.Context()); ok || e != nil {
				b.Fatal(e)
			}
		}
	})
	for _, test := range []string{"local", "https", "stream"} {
		b.Run(test, func(b *testing.B) {
			db := openSource(b, "local")
			seed(b, db)
			seedLarge(b, db)
			p, m, _ := streamPair(b, db)
			execSQL(b, db, "UPDATE items SET kind = 'warm' WHERE id = 1")
			step(b, p)
			if test != "local" {
				if ok, e := m.next(b.Context(), test == "stream"); !ok || e != nil {
					b.Fatal(e)
				}
			}
			var bytes, rebases, seq int64
			for b.Loop() {
				b.StopTimer()
				seq++
				execSQL(b, db, fmt.Sprintf("UPDATE items SET kind = 'change-%d' WHERE id = 1", seq))
				prev := p.Position()
				b.StartTimer()
				if ok, e := p.Next(b.Context()); !ok || e != nil {
					b.Fatal(e)
				}
				pos := p.Position()
				if test != "local" {
					if ok, e := m.next(b.Context(), test == "stream"); !ok || e != nil || m.Position() != pos {
						b.Fatal(e)
					}
				}
				if prev.Base == pos.Base {
					bytes += pos.End - prev.End
				} else {
					rebases++
				}
			}
			b.ReportMetric(float64(bytes)/float64(b.N), "WAL-B/op")
			b.ReportMetric(float64(rebases), "rebases")
		})
	}
}

func TestJournalCorruption(t *testing.T) {
	db := openSource(t, "local")
	seed(t, db)
	p, m, src := streamPair(t, db)
	execSQL(t, db, "INSERT INTO items (id,kind) VALUES (2,'a')")
	step(t, p)
	pos := step(t, m)
	if e := m.Close(); e != nil {
		t.Fatal(e)
	}
	path := filepath.Join(m.root, pos.Base+".wal")
	raw, e := os.ReadFile(path)
	if e != nil {
		t.Fatal(e)
	}
	for _, off := range []int{1, 8, walHeader + 1, len(raw) - 1} {
		raw[off] ^= 1
		if e = os.WriteFile(path, raw, 0600); e != nil {
			t.Fatal(e)
		}
		if c, e := src.OpenCursor(t.Context(), m.root); e == nil {
			c.Close()
			t.Fatal("accepted corrupt frame", off)
		}
		if e = Restore(m.root, pos.String(), filepath.Join(t.TempDir(), "bad")); e == nil {
			t.Fatal("restored corrupt frame", off)
		}
		raw[off] ^= 1
	}
}

func TestJournalMultipleTables(t *testing.T) {
	db := openSource(t, "local")
	seed(t, db)
	execSQL(t, db, "CREATE TABLE other (id BIGINT PRIMARY KEY)")
	execSQL(t, db, "INSERT INTO other (id) VALUES (1)")
	p, m, _ := streamPair(t, db)
	base := p.Position()
	execSQL(t, db, "INSERT INTO other (id) VALUES (2)")
	execSQL(t, db, "INSERT INTO items (id,kind) VALUES (2,'a')")
	if pos := step(t, p); pos.Base != base.Base || pos.End == 0 || step(t, m) != pos {
		t.Fatal("expected atomic delta")
	}
	checkRows(t, m.root, "", 2)
}

func twoTableDB(t testing.TB) vibedb.DB {
	db := openSource(t, "local")
	seed(t, db)
	execSQL(t, db, "CREATE TABLE other (id BIGINT PRIMARY KEY)")
	execSQL(t, db, "INSERT INTO other (id) VALUES (1)")
	return db
}
func txPair(t testing.TB, db vibedb.DB, i int) {
	if e := db.Begin(t.Context(), vibedb.TxOptions{}); e != nil {
		t.Fatal(e)
	}
	execSQL(t, db, fmt.Sprintf("INSERT INTO items (id,kind) VALUES (%d,'a')", i))
	execSQL(t, db, fmt.Sprintf("INSERT INTO other (id) VALUES (%d)", i))
	if e := db.Commit(t.Context()); e != nil {
		t.Fatal(e)
	}
}
func TestJournalTransaction(t *testing.T) {
	db := twoTableDB(t)
	p, m, _ := streamPair(t, db)
	base := p.Position()
	for i := 2; i <= 12; i++ {
		txPair(t, db, i)
		pos := step(t, p)
		if pos.Base != base.Base || pos.End == 0 || step(t, m) != pos {
			t.Fatalf("unexpected rebase %d %v", i, pos)
		}
		dst := filepath.Join(t.TempDir(), "copy")
		if e := Restore(m.root, pos.String(), dst); e != nil {
			t.Fatal(e)
		}
		s, e := vibedb.Open(filepath.Join(dst, "data.vdb"))
		if e != nil {
			t.Fatal(e)
		}
		for _, name := range []string{"items", "other"} {
			rows, e := s.Query(t.Context(), "SELECT id FROM "+name)
			if e != nil {
				t.Fatal(e)
			}
			n := 0
			for rows.Next() {
				n++
			}
			if e = rows.Close(); e != nil || n != i {
				t.Fatal(name, n, i, e)
			}
		}
		s.Close()
	}
}
func BenchmarkJournalTransaction(b *testing.B) {
	b.Run("local", func(b *testing.B) { benchmarkJournalPair(b, 12, false) })
	b.Run("growth", func(b *testing.B) { benchmarkJournalPair(b, 2, true) })
	b.Run("steady", func(b *testing.B) { benchmarkJournalPair(b, 12, true) })
}

func benchmarkJournalPair(b *testing.B, warm int, stream bool) {
	db := twoTableDB(b)
	p, m, _ := streamPair(b, db)
	for i := 2; i <= warm; i++ {
		txPair(b, db, i)
		step(b, p)
		if stream {
			if ok, e := m.next(b.Context(), true); !ok || e != nil {
				b.Fatal(e)
			}
		}
	}
	start := p.Position()
	i := warm
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		i++
		txPair(b, db, i)
		b.StartTimer()
		if ok, e := p.Next(b.Context()); !ok || e != nil {
			b.Fatal(e)
		}
		if stream {
			if ok, e := m.next(b.Context(), true); !ok || e != nil || m.Position() != p.Position() {
				b.Fatal(e)
			}
		}
	}
	if end := p.Position(); end.Base == start.Base {
		b.ReportMetric(float64(end.End-start.End)/float64(b.N), "WAL-B/op")
	} else {
		b.ReportMetric(1, "rebased")
	}
}

func TestColumnarSplitTransactionMirror(t *testing.T) {
	t.Run("new-marker", func(t *testing.T) { checkSplitTransaction(t, false) })
	t.Run("both-split", func(t *testing.T) { checkSplitTransaction(t, true) })
}

func checkSplitTransaction(t *testing.T, both bool) {
	db := openSource(t, "local")
	execSQL(t, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
	if both {
		execSQL(t, db, "CREATE TABLE other (id BIGINT PRIMARY KEY) USING columnar")
		txPair(t, db, -1)
	} else {
		execSQL(t, db, "CREATE TABLE other (id BIGINT PRIMARY KEY)")
	}
	p, m, _ := streamPair(t, db)
	base := p.Position()
	for i := 0; i < 4608; i += 512 {
		execSQL(t, db, columnarValues(i, 512))
	}
	if both {
		for i := 0; i < 4608; i += 512 {
			q := strings.Replace(columnarValues(i, 512), "items (id,kind)", "other (id)", 1)
			execSQL(t, db, strings.ReplaceAll(q, ",'a')", ")"))
		}
	}
	for pass := range 2 {
		txPair(t, db, 5000+pass*2)
		txPair(t, db, 5001+pass*2)
		pos := step(t, p)
		if pos.Base != base.Base || pos.End == 0 || step(t, m) != pos {
			t.Fatalf("pass %d lost seed %v -> %v", pass, base, pos)
		}
		dst := filepath.Join(t.TempDir(), "copy")
		if err := Restore(m.root, pos.String(), dst); err != nil {
			t.Fatal(err)
		}
		s, err := vibedb.Open(filepath.Join(dst, "data.vdb"))
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		for _, table := range []string{"items", "other"} {
			rows, err := s.Query(t.Context(), "SELECT id FROM "+table+" WHERE id >= 5000")
			if err != nil {
				t.Fatal(err)
			}
			count := 0
			for rows.Next() {
				count++
			}
			if err = rows.Close(); err != nil || count != 2*(pass+1) {
				t.Fatal(table, count, err)
			}
		}
	}
}

func TestFirstRowInsertKeepsSeed(t *testing.T) {
	db := openSource(t, "local")
	execSQL(t, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL)")
	execSQL(t, db, "CREATE INDEX by_kind ON items (kind)")
	p, m, _ := streamPair(t, db)
	base := p.Position()
	execSQL(t, db, "INSERT INTO items (id,kind) VALUES (1,'a')")
	pos := step(t, p)
	if pos.Base != base.Base || pos.End <= base.End || step(t, m) != pos {
		t.Fatalf("first insert changed seed or lost mirror: %v -> %v", base, pos)
	}
	checkRows(t, m.root, base.String(), 0)
	checkRows(t, m.root, pos.String(), 1)
}

// Grow the journal while the publisher is idle. Both the first standalone
// commit and its successor must remain independently restorable.
func TestJournalGrowthKeepsCommitPositions(t *testing.T) {
	db := openSource(t, "local")
	seed(t, db)
	p, m, _ := streamPair(t, db)
	base := p.Position()
	const count = 140
	for i := range count {
		kind := "a"
		if i%2 == 0 {
			kind = "b"
		}
		execSQL(t, db, "UPDATE items SET kind = '"+kind+"' WHERE id = 1")
	}
	first := step(t, p)
	if first.Base != base.Base || first.End-base.End < 1024 {
		t.Fatal("expected journal growth", first)
	}
	second := step(t, p)
	last := second
	for i := 2; i < count; i++ {
		last = step(t, p)
	}
	if ok, err := p.Next(t.Context()); ok || err != nil || last.Base != base.Base {
		t.Fatal(ok, err, last)
	}
	if ok, err := m.CatchUp(t.Context()); !ok || err != nil || m.Position() != last {
		t.Fatal(ok, err, m.Position())
	}
	checkRows(t, m.root, first.String(), 0)
	checkRows(t, m.root, second.String(), 1)
	checkRows(t, m.root, last.String(), 1)
}

func TestOversizedTransactionWhilePublishing(t *testing.T) {
	for _, both := range []bool{false, true} {
		t.Run(fmt.Sprintf("two-spills=%t", both), func(t *testing.T) {
			db := openSource(t, "local")
			execSQL(t, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL, pad TEXT) USING columnar")
			if both {
				execSQL(t, db, "CREATE TABLE other (id BIGINT PRIMARY KEY, kind TEXT, pad TEXT) USING columnar")
			} else {
				execSQL(t, db, "CREATE TABLE other (id BIGINT PRIMARY KEY)")
			}
			p, m, _ := streamPair(t, db)
			seed := p.Position()
			for i := range 52 {
				execSQL(t, db, wideColumnarInsert(i*512))
				if both && i < 10 {
					execSQL(t, db, strings.Replace(wideColumnarInsert(i*512), "items", "other", 1))
				}
			}
			txPair(t, db, 50000)
			called := false
			p.tail.SetOverflowWriter(&stalledGroup{&p.log, func() error {
				called = true
				done := make(chan error, 1)
				go func() {
					ctx := t.Context()
					err := db.Begin(ctx, vibedb.TxOptions{})
					if err == nil {
						_, err = db.Exec(ctx, "INSERT INTO items (id,kind) VALUES (50001,'a')")
					}
					if err == nil {
						_, err = db.Exec(ctx, "INSERT INTO other (id) VALUES (50001)")
					}
					if err == nil {
						err = db.Commit(ctx)
					}
					done <- err
				}()
				select {
				case err := <-done:
					return err
				case <-time.After(15 * time.Second):
					return fmt.Errorf("transaction blocked by publisher")
				}
			}})
			for pass := range 2 {
				pos := step(t, p)
				p.tail.SetOverflowWriter(&p.log)
				if !called || pos.Base != seed.Base || step(t, m) != pos {
					t.Fatal("expected pinned transaction on original seed", pos)
				}
				dst := filepath.Join(t.TempDir(), "copy")
				if err := Restore(m.root, pos.String(), dst); err != nil {
					t.Fatal(err)
				}
				restored, err := vibedb.Open(filepath.Join(dst, "data.vdb"))
				if err != nil {
					t.Fatal(err)
				}
				defer restored.Close()
				for _, table := range []string{"items", "other"} {
					rows, err := restored.Query(t.Context(), "SELECT id FROM "+table+" WHERE id >= 50000")
					if err != nil {
						t.Fatal(err)
					}
					count := 0
					for rows.Next() {
						count++
					}
					if err = rows.Close(); err != nil || count != pass+1 {
						t.Fatal(table, count, err)
					}
				}
			}
		})
	}
}

func TestBorrowedJournalRotationWhilePublishing(t *testing.T) {
	db := openSource(t, "local")
	for _, table := range []string{"items", "other", "third"} {
		execSQL(t, db, "CREATE TABLE "+table+" (id BIGINT PRIMARY KEY, kind TEXT, pad TEXT) USING columnar")
	}
	p, m, _ := streamPair(t, db)
	seed := p.Position()
	for i := range 52 {
		execSQL(t, db, wideColumnarInsert(i*512))
	}
	txPair(t, db, 50000)
	execSQL(t, db, "INSERT INTO third (id) VALUES (50000)")
	pos := publishWithRotations(t, db, p, "other", "third")
	if pos.Base != seed.Base || step(t, m) != pos {
		t.Fatal("expected two retries on original seed", pos, seed)
	}
	var changes JournalChanges
	defer changes.Close()
	count := 0
	if err := changes.Visit(m.root, seed, pos, func(_ string, rows []storeio.RecoveryBatchEntry) error { count += len(rows); return nil }); err != nil || count != 72*512+3 {
		t.Fatal("unexpected replay", count, err)
	}
	if ok, err := p.Next(t.Context()); err != nil || ok {
		t.Fatal("duplicate cut", ok, err)
	}
	txPair(t, db, 50001)
	next := step(t, p)
	if next.Base != seed.Base || step(t, m) != next {
		t.Fatal("resume", next)
	}
	dst := filepath.Join(t.TempDir(), "copy")
	if err := Restore(m.root, next.String(), dst); err != nil {
		t.Fatal(err)
	}
	clone, err := vibedb.Open(filepath.Join(dst, "data.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer clone.Close()
	for _, tc := range []struct {
		name string
		rows int
	}{{"items", 52*512 + 2}, {"other", 10*512 + 2}, {"third", 10*512 + 1}} {
		rows, err := clone.Query(t.Context(), "SELECT id FROM "+tc.name)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for rows.Next() {
			n++
		}
		if err := rows.Close(); err != nil || n != tc.rows {
			t.Fatal(tc.name, n, tc.rows, err)
		}
	}
}

// Rotate a different borrowed journal on each attempt after the WAL
// header is staged. Only the complete retry may become visible.
func publishWithRotations(t *testing.T, db vibedb.DB, p *Cursor, tables ...string) Position {
	t.Helper()
	attempts := 0
	p.tail.SetOverflowWriter(&stalledGroup{&p.log, func() error {
		attempts++
		if attempts <= len(tables) {
			table := tables[attempts-1]
			for i := range 10 {
				execSQL(t, db, strings.Replace(wideColumnarInsert(i*512), "items", table, 1))
			}
		}
		return nil
	}})
	defer p.tail.SetOverflowWriter(&p.log)
	pos := step(t, p)

	if attempts != len(tables)+1 {
		t.Fatalf("got %d publication attempts, want %d", attempts, len(tables)+1)
	}
	return pos
}
