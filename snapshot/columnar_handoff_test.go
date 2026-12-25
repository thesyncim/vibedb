package snapshot

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/sql/driver"
)

// Force a rewrite during both readiness waits. The second rewrite lands
// after the final live pass, so Seal itself must detect the stale image.
func TestCutoverColumnarRewriteBeforeFence(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	sessions := func(name string) (*driver.Session, *driver.Session) {
		owner, e := driver.Open(filepath.Join(t.TempDir(), name))
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { owner.Close() })
		session := func() *driver.Session {
			s, e := owner.NewSession(ctx)
			if e != nil {
				t.Fatal(e)
			}
			t.Cleanup(func() { s.Close() })
			return s
		}
		return session(), session()
	}
	publisher, writer := sessions("source")
	control, client := sessions("ledger")
	if err := InitLedger(ctx, control); err != nil {
		t.Fatal(err)
	}
	h := Handoff{"columnar", control}
	candidate := Handoff{"columnar", client}
	owner := strings.Repeat("a", 64)
	execSQL(t, writer, "CREATE TABLE items (id TEXT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
	pub, mirror, _ := streamPair(t, publisher)
	prev := pub.Position()
	execSQL(t, writer, "INSERT INTO items (id,kind) VALUES ('a','initial')")
	done := make(chan error, 1)
	go func() { done <- h.Cutover(ctx, pub, time.Millisecond) }()
	var positions [3]Position
	for i := range positions {
		for pub.Position() == mirror.Position() {
			select {
			case e := <-done:
				t.Fatalf("premature cutover at pass %d: %v", i, e)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(time.Millisecond):
			}
		}
		pos := step(t, mirror)
		if pos != pub.Position() || pos.Base != prev.Base || pos.End <= prev.End {
			t.Fatal("expected incremental WAL from the empty seed", pos)
		}
		positions[i] = pos
		prev = pos
		switch i {
		case 0:
			execSQL(t, writer, "UPDATE items SET kind = 'changed' WHERE id = 'a'")
		case 1:
			execSQL(t, writer, "DELETE FROM items WHERE id = 'a'")
		}
		if e := candidate.TryClaim(ctx, pos, owner); e != ErrNotReady && !(i == 2 && e == nil) {
			t.Fatal(e)
		}
	}
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	for _, pos := range positions[:2] {
		if e := candidate.TryClaim(ctx, pos, owner); e != ErrNotReady {
			t.Fatalf("stale claim: %v", e)
		}
	}
	if e := candidate.TryClaim(ctx, positions[2], owner); e != nil {
		t.Fatal(e)
	}
}

// A second, short-lived reader must not disable redo for the primary
// cursor. Keep writing for many consecutive cuts and reopen both ends.
func TestColumnarIncrementalMirror(t *testing.T) {
	db := openSource(t, "local")
	execSQL(t, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
	p, m, _ := streamPair(t, db)
	base := p.Position()
	extra, e := (Source{DB: db, Name: "extra"}).OpenCursor(t.Context(), t.TempDir())
	if e != nil {
		t.Fatal(e)
	}
	if e = extra.Close(); e != nil {
		t.Fatal(e)
	}
	prev := base
	for i := range 32 {
		execSQL(t, db, fmt.Sprintf("INSERT INTO items (id,kind) VALUES (%d,'a')", i+1))
		pos := step(t, p)
		if pos.Base != base.Base || pos.End <= prev.End || step(t, m) != pos {
			t.Fatalf("cut %d lost base %v -> %v", i, prev, pos)
		}
		prev = pos
	}
	checkRows(t, m.root, base.String(), 0)
	checkRows(t, m.root, prev.String(), 32)
}

func BenchmarkColumnarIncrementalMirror(b *testing.B) {
	db := openSource(b, "local")
	execSQL(b, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
	execSQL(b, db, "INSERT INTO items (id,kind) VALUES (1,'a')")
	p, m, _ := streamPair(b, db)
	base := p.Position()
	queries := [2]string{"UPDATE items SET kind = 'b' WHERE id = 1", "UPDATE items SET kind = 'a' WHERE id = 1"}
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		execSQL(b, db, queries[i%2])
		pos := step(b, p)
		if pos.Base != base.Base || step(b, m) != pos {
			b.Fatalf("lost base %v", pos)
		}
		i++
	}
	b.ReportMetric(float64(p.Position().End)/float64(b.N), "WAL-B/op")
}

// Release the database, TLS server and temporary directories per iteration.
type mirrorIteration struct {
	testing.TB
	cleanups []func()
}

func (m *mirrorIteration) Cleanup(f func()) { m.cleanups = append(m.cleanups, f) }

func (m *mirrorIteration) TempDir() string {
	dir, err := os.MkdirTemp("", "vibedb-mirror-")
	if err != nil {
		m.Fatal(err)
	}
	m.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			m.Error(err)
		}
	})
	return dir
}

func (m *mirrorIteration) close() {
	for i := len(m.cleanups) - 1; i >= 0; i-- {
		m.cleanups[i]()
	}
}

func BenchmarkColumnarFirstInsertMirror(b *testing.B) {
	b.Run("tail", func(b *testing.B) { benchmarkFirstMirror(b, false, " USING columnar") })
	b.Run("with-seed", func(b *testing.B) { benchmarkFirstMirror(b, true, " USING columnar") })
}

func BenchmarkRowFirstInsertMirror(b *testing.B) {
	b.Run("tail", func(b *testing.B) { benchmarkFirstMirror(b, false, "") })
	b.Run("with-seed", func(b *testing.B) { benchmarkFirstMirror(b, true, "") })
}

func benchmarkFirstMirror(b *testing.B, includeSeed bool, storage string) {
	b.ReportAllocs()
	reseeds := 0
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		func() {
			t := &mirrorIteration{TB: b}
			defer t.close()
			db := openSource(t, "local")
			execSQL(t, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL)"+storage)
			if includeSeed {
				b.StartTimer()
			}
			p, m, _ := streamPair(t, db)
			base := p.Position()
			if !includeSeed {
				b.StartTimer()
			}
			execSQL(t, db, "INSERT INTO items (id,kind) VALUES (1,'a')")
			pos := step(t, p)
			if step(t, m) != pos {
				b.Fatal("mirror behind")
			}
			b.StopTimer()
			if pos.Base != base.Base {
				reseeds++
			}
		}()
	}
	b.ReportMetric(float64(reseeds)/float64(b.N), "reseeds/op")
}

func columnarValues(first, count int) string {
	var s strings.Builder
	s.WriteString("INSERT INTO items (id,kind) VALUES ")
	for i := range count {
		if i != 0 {
			s.WriteByte(',')
		}
		fmt.Fprintf(&s, "(%d,'a')", first+i)
	}
	return s.String()
}

func TestColumnarMultiBatchMirror(t *testing.T) {
	db := openSource(t, "local")
	execSQL(t, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
	p, m, _ := streamPair(t, db)
	prev := p.Position()
	rows := 0
	for _, count := range []int{129, 257, 129} {
		execSQL(t, db, columnarValues(rows, count))
		pos := step(t, p)
		if pos.Base != prev.Base || pos.End <= prev.End || step(t, m) != pos {
			t.Fatalf("lost seed %v -> %v", prev, pos)
		}
		checkRows(t, m.root, prev.String(), rows)
		rows += count
		prev = pos
	}
	checkRows(t, m.root, prev.String(), rows)
}

// Highly compressible rows can fill the typed row array before filling
// the leaf's byte budget. Cross that boundary, restore both cuts and
// verify that the next ordinary insert streams from the resulting cut.
func TestColumnarMirrorAcrossFullLeaf(t *testing.T) {
	db := openSource(t, "local")
	execSQL(t, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
	p, m, _ := streamPair(t, db)
	base := p.Position()
	execSQL(t, db, columnarValues(0, 4097))
	pos := step(t, p)
	if step(t, m) != pos || pos.Base != base.Base {
		t.Fatal("mirror behind or reseeded after split")
	}
	checkRows(t, m.root, base.String(), 0)
	checkRows(t, m.root, pos.String(), 4097)
	execSQL(t, db, columnarValues(4097, 1))
	next := step(t, p)
	if next.Base != pos.Base || next.End <= pos.End || step(t, m) != next {
		t.Fatal("stream did not resume after split")
	}
	checkRows(t, m.root, next.String(), 4098)
}

func BenchmarkColumnarMultiBatchMirror(b *testing.B) {
	db := openSource(b, "local")
	execSQL(b, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
	p, m, _ := streamPair(b, db)
	prev := p.Position()
	reseeds := 0
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		b.StopTimer()
		q := columnarValues(i*129, 129)
		b.StartTimer()
		execSQL(b, db, q)
		pos := step(b, p)
		if step(b, m) != pos {
			b.Fatal("mirror behind")
		}
		if pos.Base != prev.Base {
			reseeds++
		}
		prev = pos
	}
	b.ReportMetric(float64(reseeds)/float64(b.N), "reseeds/op")
}

// Include prepared SQL execution, source sync and the mirror sync on an
// established TLS stream. The separate polling benchmark opens a request
// for every cut and compiles its SQL each time.
func BenchmarkColumnarPreparedStream(b *testing.B) {
	benchmarkColumnarPreparedMirror(b, true)
}

// Use identical SQL and durability barriers to isolate per-request HTTP costs.
func BenchmarkColumnarPreparedPoll(b *testing.B) {
	benchmarkColumnarPreparedMirror(b, false)
}

func benchmarkColumnarPreparedMirror(b *testing.B, follow bool) {
	db := openSource(b, "local")
	execSQL(b, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
	execSQL(b, db, "INSERT INTO items (id,kind) VALUES (1,'a')")
	p, m, _ := streamPair(b, db)
	base := p.Position()
	ctx := b.Context()
	update, err := db.Prepare(ctx, "UPDATE items SET kind = ? WHERE id = 1")
	if err != nil {
		b.Fatal(err)
	}
	defer update.Close()
	args := [2][]any{{"b"}, {"a"}}
	advance := func(i int) {
		if _, err := update.Exec(ctx, args[i%2]); err != nil {
			b.Fatal(err)
		}
		pos := step(b, p)
		if ok, err := m.next(ctx, follow); err != nil || !ok || pos.Base != base.Base || pos != m.Position() {
			b.Fatalf("stream %v %v %v", pos, ok, err)
		}
	}
	advance(0)
	start := p.Position().End
	b.ReportAllocs()
	for i := 1; b.Loop(); i++ {
		advance(i)
	}
	b.ReportMetric(float64(p.Position().End-start)/float64(b.N), "WAL-B/op")
}

func TestColumnarPreparedStreamPreimage(t *testing.T) {
	db := openSource(t, "local")
	execSQL(t, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL, note TEXT) USING columnar")
	execSQL(t, db, "INSERT INTO items (id,kind) VALUES (1,'b'),(2,'b')")
	p, m, _ := streamPair(t, db)
	base := p.Position().Base
	ctx := t.Context()
	update, err := db.Prepare(ctx, "UPDATE items SET kind = ? WHERE id = ?")
	if err != nil {
		t.Fatal(err)
	}
	defer update.Close()
	for _, id := range []int64{1, 100, 2} {
		if _, err := update.Exec(ctx, []any{"a", id}); err != nil {
			t.Fatal(err)
		}
	}
	// A stale preimage would revert the first row's kind.
	execSQL(t, db, "UPDATE items SET note = 'changed' WHERE id = 1")
	if ok, err := p.CatchUp(ctx); !ok || err != nil {
		t.Fatal(ok, err)
	}
	pos := p.Position()
	if pos.Base != base || step(t, m) != pos {
		t.Fatal("mirror behind")
	}
	checkRows(t, m.root, pos.String(), 2)
}

func BenchmarkColumnarSplitMirror(b *testing.B) {
	b.StopTimer()
	first := columnarValues(0, 4096)
	last := columnarValues(4096, 1)
	reseeds := 0
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		db := openSource(b, "local")
		execSQL(b, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
		p, m, _ := streamPair(b, db)
		execSQL(b, db, first)
		prev := step(b, p)
		if step(b, m) != prev {
			b.Fatal("mirror behind before split")
		}
		b.StartTimer()
		execSQL(b, db, last)
		pos := step(b, p)
		if step(b, m) != pos {
			b.Fatal("mirror behind after split")
		}
		if pos.Base != prev.Base {
			reseeds++
		}
		b.StopTimer()
		m.Close()
		p.Close()
		db.Close()
	}
	b.ReportMetric(float64(reseeds)/float64(b.N), "reseeds/op")
}

func TestColumnarSustainedSplitMirror(t *testing.T) {
	db := openSource(t, "local")
	execSQL(t, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
	p, m, _ := streamPair(t, db)
	base := p.Position()
	const total = 8193
	for i := 0; i < total; i += 512 {
		execSQL(t, db, columnarValues(i, min(512, total-i)))
		pos := step(t, p)
		if pos.Base != base.Base || step(t, m) != pos {
			t.Fatalf("lost continuous cut at row %d", i)
		}
	}
	checkRows(t, m.root, m.Position().String(), total)
}

// Let multiple leaf splits pass before observing the publisher again.
func TestColumnarSplitBacklog(t *testing.T) {
	db := openSource(t, "local")
	execSQL(t, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
	p, m, _ := streamPair(t, db)
	execSQL(t, db, columnarValues(0, 512))
	base := step(t, p)
	if step(t, m) != base {
		t.Fatal("initial sync")
	}
	for i := 512; i < 8704; i += 512 {
		execSQL(t, db, columnarValues(i, 512))
	}
	pos := step(t, p)
	if pos.Base != base.Base || step(t, m) != pos {
		t.Fatal("split backlog lost base")
	}
	checkRows(t, m.root, base.String(), 512)
	checkRows(t, m.root, pos.String(), 8704)
	execSQL(t, db, "UPDATE items SET kind = 'b' WHERE id = 100")
	execSQL(t, db, "UPDATE items SET kind = 'b' WHERE id = 101")
	for _, want := range []int{8703, 8702} {
		next := step(t, p)
		if next.Base != base.Base || step(t, m) != next {
			t.Fatal("update lost base")
		}
		checkRows(t, m.root, next.String(), want)
	}
}

func BenchmarkColumnarSplitBacklog(b *testing.B) {
	b.StopTimer()
	queries := make([]string, 17)
	for i := range queries {
		queries[i] = columnarValues(i*512, 512)
	}
	reseeds := 0
	b.ReportAllocs()
	for range b.N {
		db := openSource(b, "local")
		execSQL(b, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
		p, m, _ := streamPair(b, db)
		execSQL(b, db, queries[0])
		prev := step(b, p)
		if step(b, m) != prev {
			b.Fatal("initial sync")
		}
		for _, q := range queries[1:] {
			execSQL(b, db, q)
		}
		b.StartTimer()
		pos := step(b, p)
		if step(b, m) != pos {
			b.Fatal("mirror behind")
		}
		b.StopTimer()
		if pos.Base != prev.Base {
			reseeds++
		}
		m.Close()
		p.Close()
		db.Close()
	}
	b.ReportMetric(float64(reseeds)/float64(b.N), "reseeds/op")
}

func wideColumnarBacklog() []string {
	queries := make([]string, 17)
	for i := range queries {
		queries[i] = randomPadInsert(i*512, 240)
	}
	return queries
}

func TestColumnarSplitSpillRestore(t *testing.T) {
	db := openSource(t, "local")
	execSQL(t, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL, pad TEXT) USING columnar")
	p, m, _ := streamPair(t, db)
	prev := p.Position()
	for _, q := range wideColumnarBacklog() {
		execSQL(t, db, q)
	}
	pos := step(t, p)
	if pos.Base != prev.Base || pos.End < 1<<20 || step(t, m) != pos {
		t.Fatal("wide backlog did not stream", prev, pos)
	}
	checkRows(t, m.root, pos.String(), 8704)
}

func BenchmarkColumnarSplitSpill(b *testing.B) {
	b.StopTimer()
	queries := wideColumnarBacklog()
	reseeds := 0
	b.ReportAllocs()
	for range b.N {
		db := openSource(b, "local")
		execSQL(b, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL, pad TEXT) USING columnar")
		p, m, _ := streamPair(b, db)
		prev := p.Position()
		b.StartTimer()
		for _, q := range queries {
			execSQL(b, db, q)
		}
		pos := step(b, p)
		if step(b, m) != pos {
			b.Fatal("mirror behind")
		}
		b.StopTimer()
		if pos.Base != prev.Base {
			reseeds++
		}
		m.Close()
		p.Close()
		db.Close()
	}
	b.ReportMetric(float64(reseeds)/float64(b.N), "reseeds/op")
}

func TestColumnarCommitPositionsAfterStaging(t *testing.T) {
	db := openSource(t, "local")
	execSQL(t, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
	p, m, _ := streamPair(t, db)
	base := p.Position()
	execSQL(t, db, columnarValues(1, 257))
	staged := step(t, p)
	if ok, err := p.Next(t.Context()); ok || err != nil {
		t.Fatal("staged statement leaked a chunk", ok, err)
	}
	execSQL(t, db, "INSERT INTO items (id,kind) VALUES (258,'a')")
	execSQL(t, db, "DELETE FROM items WHERE id=1")
	first := step(t, p)
	second := step(t, p)
	if ok, err := m.CatchUp(t.Context()); !ok || err != nil || m.Position() != second || second.Base != base.Base {
		t.Fatal(ok, err, m.Position())
	}
	checkRows(t, m.root, staged.String(), 257)
	checkRows(t, m.root, first.String(), 258)
	checkRows(t, m.root, second.String(), 257)
}

// Time publisher reads and WAL sync after a split, excluding SQL writes.
func BenchmarkColumnarPostSplitNext(b *testing.B) {
	db := openSource(b, "local")
	execSQL(b, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
	p, err := (Source{DB: db, Name: "postsplit"}).OpenCursor(b.Context(), b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	seed := p.Position()
	for i := 0; i < 8704; i += 512 {
		execSQL(b, db, columnarValues(i, 512))
	}
	base := step(b, p)
	if base.Base != seed.Base {
		b.Fatal("lost seed")
	}
	q := [2]string{"UPDATE items SET kind = 'b' WHERE id = 100", "UPDATE items SET kind = 'a' WHERE id = 100"}
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		b.StopTimer()
		execSQL(b, db, q[i%2])
		b.StartTimer()
		if step(b, p).Base != base.Base {
			b.Fatal("lost seed")
		}
		i++
	}
	b.ReportMetric(float64(p.Position().End-base.End)/float64(b.N), "WAL-B/op")
}

// wideColumnarInsert is about 1056 B of entropy a row, so 512 rows exceed the
// WAL window and frame budgets used by rotation and mirror tests.
func wideColumnarInsert(first int) string { return randomPadInsert(first, 1408) }

// randomPadInsert inserts 512 rows whose padLen symbols are pseudorandom and
// carry 6 bits each, which columnar and rANS compression cannot remove.
func randomPadInsert(first, padLen int) string {
	const alphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-_"
	var s strings.Builder
	s.Grow(64 + 512*(padLen+24))
	s.WriteString("INSERT INTO items (id,kind,pad) VALUES ")
	pad := make([]byte, padLen)
	for i := range 512 {
		if i != 0 {
			s.WriteByte(',')
		}
		id := uint64(first + i)
		for j := 0; j < padLen; j += 10 {
			z := (id*0x94d049bb133111eb + 0xbf58476d1ce4e5b9) ^ (uint64(j) * 0x9e3779b97f4a7c15)
			z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
			z = (z ^ (z >> 27)) * 0x94d049bb133111eb
			z ^= z >> 31
			for k := 0; k < 10 && j+k < padLen; k++ {
				pad[j+k] = alphabet[z&63]
				z >>= 6
			}
		}
		fmt.Fprintf(&s, "(%d,'a','", first+i)
		s.Write(pad)
		s.WriteString("')")
	}
	return s.String()
}

func TestColumnarMirrorBeyondJournalWindow(t *testing.T) {
	db := openSource(t, "local")
	execSQL(t, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL, pad TEXT) USING columnar")
	p, m, _ := streamPair(t, db)
	base := p.Position().Base
	var pos Position
	var changes JournalChanges
	defer changes.Close()
	from := p.Position()
	for i := range 24 {
		for batch := range 2 {
			execSQL(t, db, wideColumnarInsert(i*1024+batch*512))
		}
		pos = step(t, p)
		if pos.Base != base || step(t, m) != pos {
			t.Fatalf("lost original seed after %d rows (offset %d)", (i+1)*1024, pos.End)
		}
		count := 0
		err := changes.Visit(m.root, from, pos, func(_ string, rows []storeio.RecoveryBatchEntry) error { count += len(rows); return nil })
		if err != nil || count != 1024 {
			t.Fatal(i, count, err)
		}
		from = pos
	}
	if pos.End <= 23<<20 {
		t.Fatal("fixture too small", pos)
	}
	checkRows(t, m.root, pos.String(), 24*1024)

	root := p.root
	if err := p.Checkpoint(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	resumed, err := (Source{Name: "test", DB: db}).OpenCursor(t.Context(), root)
	if err != nil {
		t.Fatal(err)
	}
	defer resumed.Close()
	if resumed.Position() != pos {
		t.Fatal("resume changed position", resumed.Position(), pos)
	}
	execSQL(t, db, columnarValues(24576, 1))
	after := step(t, resumed)
	if after.Base != base {
		t.Fatal("lost original seed on resume")
	}
	checkRows(t, root, after.String(), 24577)
}

func TestColumnarUnpublishedBeyondJournalWindow(t *testing.T) {
	t.Run("direct", func(t *testing.T) { checkLargeColumnarCut(t, false) })
	t.Run("spool", func(t *testing.T) { checkLargeColumnarCut(t, true) })
}

type stalledGroup struct {
	*walLog
	write func() error
}

func (g *stalledGroup) BeginGroup(size int, decisions []byte) error {
	if err := g.walLog.BeginGroup(size, decisions); err != nil {
		return err
	}
	return g.write()
}

func checkLargeColumnarCut(t *testing.T, spool bool) {
	db := openSource(t, "local")
	execSQL(t, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL, pad TEXT) USING columnar")
	p, m, _ := streamPair(t, db)
	if spool {
		p.tail.SetOverflowWriter(nil)
	}
	seed := p.Position()
	const batches = 52
	for i := range batches {
		execSQL(t, db, wideColumnarInsert(i*512))
	}
	const more = 8
	extraRows := 1
	if !spool {
		extraRows = more * 512
		// Commit on the same table while the publisher cannot write a
		// single body byte. The commit belongs only to the next frame.
		p.tail.SetOverflowWriter(&stalledGroup{&p.log, func() error {
			done := make(chan error, 1)
			go func() {
				for i := range more {
					if _, err := db.Exec(t.Context(), wideColumnarInsert((batches+i)*512)); err != nil {
						done <- err
						return
					}
				}
				done <- nil
			}()
			select {
			case err := <-done:
				return err
			case <-time.After(30 * time.Second):
				return fmt.Errorf("writer blocked by oversized frame")
			}
		}})
	}
	pos := step(t, p)
	p.tail.SetOverflowWriter(&p.log)
	if pos.Base != seed.Base || pos.End-seed.End <= int64(storeio.MaxImageDelta) {
		t.Fatalf("expected one oversized frame on original seed, got %v after %v", pos, seed)
	}
	if got := step(t, m); got != pos {
		t.Fatal("mirror behind", got, pos)
	}
	var changes JournalChanges
	defer changes.Close()
	count := 0
	if err := changes.Visit(m.root, seed, pos, func(_ string, rows []storeio.RecoveryBatchEntry) error { count += len(rows); return nil }); err != nil || count != batches*512 {
		t.Fatal(count, err)
	}
	checkRows(t, m.root, pos.String(), batches*512)
	if spool {
		execSQL(t, db, columnarValues(batches*512, 1))
	}
	next := step(t, p)
	if next.Base != seed.Base || step(t, m) != next {
		t.Fatal("failed to resume after spill", next)
	}
	checkRows(t, m.root, next.String(), batches*512+extraRows)
}
