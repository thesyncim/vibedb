package snapshot

import (
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestJournalChangesMultiTableResume(t *testing.T) {
	db := twoTableDB(t)
	p, m, _ := streamPair(t, db)
	from := p.Position()
	var changes JournalChanges
	defer changes.Close()
	for round := 0; round < 3; round++ {
		for i := 2; i <= 5; i++ {
			txPair(t, db, i+4*round)
		}
		execSQL(t, db, "UPDATE items SET kind='b' WHERE id=2")
		execSQL(t, db, "DELETE FROM other WHERE id=2")
		if ok, e := p.advance(t.Context(), false, captureHandoff); !ok || e != nil {
			t.Fatal(ok, e)
		}
		to := step(t, m)
		if round == 2 {
			if err := changes.Close(); err != nil {
				t.Fatal(err)
			}
		}
		puts, deletes := 0, 0
		e := changes.Visit(m.root, from, to, func(_ string, rows []storeio.RecoveryBatchEntry) error {
			for _, row := range rows {
				switch row.Kind {
				case storeio.RecoveryRecordKindPut:
					puts++
				case storeio.RecoveryRecordKindDelete:
					deletes++
				default:
					t.Fatal(row.Kind)
				}
			}
			return nil
		})
		if e != nil || round == 0 && (puts != 7 || deletes != 1) || round > 0 && puts < 8 {
			t.Fatal(round, puts, deletes, e)
		}
		if round == 0 {
			for _, end := range []int64{-1, 0} {
				invalid := from
				invalid.End = end
				invalid.Digest[0] ^= 1
				if e := changes.Visit(m.root, invalid, to, func(_ string, _ []storeio.RecoveryBatchEntry) error {
					t.Fatal("delivered changes after an invalid starting position")
					return nil
				}); e == nil {
					t.Fatal("accepted invalid starting position", end)
				}
			}
		}
		bad := to
		bad.Digest[0] ^= 1
		if e := changes.Visit(m.root, from, bad, func(_ string, _ []storeio.RecoveryBatchEntry) error { return nil }); e == nil {
			t.Fatal("accepted incorrect cut")
		}
		if e := changes.Visit(m.root, bad, to, func(_ string, _ []storeio.RecoveryBatchEntry) error { return nil }); e == nil {
			t.Fatal("accepted inconsistent digests for an empty interval")
		}
		from = to
	}
}

func BenchmarkJournalChanges(b *testing.B) {
	db := twoTableDB(b)
	p, m, _ := streamPair(b, db)
	var changes JournalChanges
	defer changes.Close()
	var rebases int64
	nextID := 2
	read := func() {
		var from, to Position
		for range 2 {
			id := nextID
			nextID++
			from = p.Position()
			txPair(b, db, id)
			step(b, p)
			to = step(b, m)
			if from.Base == to.Base {
				break
			}
			rebases++
		}
		if from.Base != to.Base {
			b.Fatalf("repeated rebase: from=%s to=%s", from, to)
		}
		b.StartTimer()
		count := 0
		err := changes.Visit(m.root, from, to, func(_ string, rows []storeio.RecoveryBatchEntry) error { count += len(rows); return nil })
		if err != nil || count != 2 {
			b.Fatal(count, err)
		}
		b.StopTimer()
	}
	b.StopTimer()
	read()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		read()
	}
	b.ReportMetric(float64(rebases), "rebases")
}

func TestColumnarSplitResumeChanges(t *testing.T) {
	for _, consumed := range []int{2048, 4096} {
		t.Run(fmt.Sprint(consumed), func(t *testing.T) {
			db := openSource(t, "local")
			execSQL(t, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
			p, m, src := streamPair(t, db)
			execSQL(t, db, columnarValues(0, consumed))
			from := step(t, p)
			if step(t, m) != from {
				t.Fatal("initial sync")
			}
			if err := m.Close(); err != nil {
				t.Fatal(err)
			}
			execSQL(t, db, columnarValues(consumed, 4097-consumed))
			to := step(t, p)
			if to.Base != from.Base || to.End <= from.End {
				t.Fatal("split lost journal continuity")
			}
			resumed, err := src.OpenCursor(t.Context(), m.root)
			if err != nil {
				t.Fatal(err)
			}
			defer resumed.Close()
			if resumed.Position() != from || step(t, resumed) != to {
				t.Fatal("failed to resume across split")
			}
			var changes JournalChanges
			defer changes.Close()
			count := 0
			err = changes.Visit(m.root, from, to, func(_ string, rows []storeio.RecoveryBatchEntry) error {
				for _, row := range rows {
					if row.Kind != storeio.RecoveryRecordKindPut {
						t.Fatal("unexpected operation")
					}
					count++
				}
				return nil
			})
			if err != nil || count != 4097-consumed {
				t.Fatal(count, err)
			}
			checkRows(t, m.root, from.String(), consumed)
			checkRows(t, m.root, to.String(), 4097)
		})
	}
}

// A cold reader must verify the old chain, but has no reason to deliver
// the earlier cuts. Use synthetically framed entries without decoding rows.
func historyFixture(t testing.TB, size int) (*walLog, Position) {
	t.Helper()
	w := new(walLog)
	if err := w.open(t.TempDir(), strings.Repeat("a", 64)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { w.f.Close() })
	base := w.pos
	var frame []byte
	for _, name := range []string{"a.vjc.rjournal", "b.vjc.rjournal"} {
		frame = append(frame, byte(len(name)))
		frame = binary.LittleEndian.AppendUint64(frame, 1024)
		frame = binary.LittleEndian.AppendUint64(frame, 0)
		frame = binary.LittleEndian.AppendUint32(frame, uint32(size))
		frame = append(frame, name...)
		frame = append(frame, make([]byte, size)...)
	}
	if err := w.appendRecord("", 0, frame); err != nil {
		t.Fatal(err)
	}
	return w, base
}

func BenchmarkJournalHistoryCold(b *testing.B) {
	for _, size := range []int{1 << 20, 13 << 20} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			w, base := historyFixture(b, size)
			b.SetBytes(w.pos.End)
			b.ReportAllocs()
			for b.Loop() {
				c := JournalChanges{log: walLog{f: w.f, pos: base}}
				if err := c.visit(w.pos, w.pos, func(string, []storeio.RecoveryBatchEntry) error { return errWAL }); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestJournalHistoryVerifiesSkippedBodies(t *testing.T) {
	w, base := historyFixture(t, 1<<20)
	if _, err := w.f.WriteAt([]byte{9}, 3*walBlockSize); err != nil {
		t.Fatal(err)
	}
	c := JournalChanges{log: walLog{f: w.f, pos: base}}
	if err := c.visit(w.pos, w.pos, func(string, []storeio.RecoveryBatchEntry) error {
		t.Fatal("delivered history")
		return nil
	}); err != errWAL {
		t.Fatalf("corrupt historical frame: %v", err)
	}
}

func TestJournalCheckpointResume(t *testing.T) {
	db := twoTableDB(t)
	p, m, _ := streamPair(t, db)
	base := p.Position()
	advance := func(i int) Position {
		txPair(t, db, i)
		step(t, p)
		return step(t, m)
	}
	first := advance(2)
	last := advance(3)
	var saved dbimage.JournalCheckpoint
	count := 0
	visit := func(_ string, rows []storeio.RecoveryBatchEntry) error { count += len(rows); return nil }
	var c JournalChanges
	defer c.Close()
	if err := c.VisitCheckpoint(m.root, base, first, &saved, visit); err != nil || count != 2 || saved[0] != dbimage.JournalCheckpointVersion {
		t.Fatal(count, err)
	}
	if c.marker.MarkerID == ([16]byte{}) {
		t.Fatal("missing transaction marker")
	}
	stale := saved
	stale[1] ^= 1
	for _, ck := range []dbimage.JournalCheckpoint{saved, stale, {}} {
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		count = 0
		if err := c.VisitCheckpoint(m.root, first, last, &ck, visit); err != nil || count != 2 || ck != journalCheckpoint(last, c.marker) {
			t.Fatal(count, err)
		}
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	retry := saved
	failure := errors.New("visitor failed")
	if err := c.VisitCheckpoint(m.root, first, last, &retry, func(string, []storeio.RecoveryBatchEntry) error { return failure }); !errors.Is(err, failure) || retry != saved {
		t.Fatal("advanced failed cut", err)
	}
	if c.log.pos != first || journalCheckpoint(first, c.marker) != saved {
		t.Fatal("failed visitor advanced the reader")
	}
	file := c.log.f
	count = 0
	if err := c.VisitCheckpoint(m.root, first, last, &retry, visit); err != nil || count != 2 || c.log.f != file || retry != journalCheckpoint(last, c.marker) {
		t.Fatal("failed to retry on the existing descriptor", count, err)
	}
	retry = saved
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	// A persisted checkpoint never authorizes a different local trailer.
	if _, err := m.log.f.WriteAt([]byte{first.Digest[31] ^ 1}, first.End-1); err != nil {
		t.Fatal(err)
	}
	count = 0
	if err := c.VisitCheckpoint(m.root, first, last, &retry, visit); err == nil || count != 0 || retry != saved {
		t.Fatal("accepted damaged trailer", count, err)
	}
}

func BenchmarkJournalCheckpoint(b *testing.B) {
	for _, size := range []int{1 << 20, 13 << 20} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			w, base := historyFixture(b, size)
			ck := journalCheckpoint(w.pos, storeio.TxnMarkerHeader{})
			b.ReportAllocs()
			for b.Loop() {
				c := JournalChanges{log: walLog{f: w.f, pos: base}}
				if err := c.restoreCheckpoint(w.pos, &ck); err != nil || c.log.pos != w.pos {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkJournalVisitorRetry(b *testing.B) {
	db := twoTableDB(b)
	p, m, _ := streamPair(b, db)
	base := p.Position()
	txPair(b, db, 2)
	step(b, p)
	first := step(b, m)
	txPair(b, db, 3)
	step(b, p)
	last := step(b, m)
	var c JournalChanges
	defer c.Close()
	var checkpoint dbimage.JournalCheckpoint
	if err := c.VisitCheckpoint(m.root, base, first, &checkpoint, func(string, []storeio.RecoveryBatchEntry) error { return nil }); err != nil {
		b.Fatal(err)
	}
	failure := errors.New("visitor retry")
	reject := func(string, []storeio.RecoveryBatchEntry) error { return failure }
	b.ReportAllocs()
	for b.Loop() {
		if err := c.VisitCheckpoint(m.root, first, last, &checkpoint, reject); err != failure {
			b.Fatal(err)
		}
	}
}
