package tableaccess

import (
	"context"
	"fmt"
	"math/rand"
	"slices"
	"testing"
	"unsafe"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

// stagedAt is a write set as it was when the log had upTo versions.
type stagedAt struct {
	ws   *WriteSet
	upTo int
}

func (s *stagedAt) Lookup(key []byte) ([]byte, bool, bool) {
	v, ok := s.ws.at(key, s.upTo)
	if !ok || v.deleted {
		return nil, false, ok
	}
	return s.ws.doc(v), true, true
}

func (s *stagedAt) RangePresent(visit func(key, doc []byte) error) error {
	// Apply may add keys while visit runs; those are later than upTo.
	for i := 0; i < s.ws.order.Len(); i++ {
		key := s.ws.order.Get(i)
		if v, ok := s.ws.at(key, s.upTo); ok && !v.deleted {
			if err := visit(key, s.ws.doc(v)); err != nil {
				return err
			}
		}
	}
	return nil
}

// lentReader overwrites every owned batch once the sink has returned, so a
// sink that kept a row without copying or taking it reads garbage.
type lentReader struct{ Reader }

func (r lentReader) lends() bool {
	l, ok := r.Reader.(interface{ lends() bool })
	return ok && l.lends()
}

func (r lentReader) Scan(ctx context.Context, span Span, push *Pushdown, batchRows int, sink Sink) error {
	return r.Reader.Scan(ctx, span, push, batchRows, func(b *RowBatch) error {
		var lent RowBatch
		for i := range b.Len() {
			lent.Append(b.Key(i), b.Doc(i))
		}
		data := lent.data
		err := sink(&lent)
		if unsafe.SliceData(lent.data) != unsafe.SliceData(data) {
			return err // the sink took the buffer: it is no longer ours
		}
		for i := range data {
			data[i] = '#'
		}
		return err
	})
}

// partialReader returns only some rows, as a candidate list does.
type partialReader struct {
	Reader
	keep map[string]bool
}

func (r partialReader) Scan(ctx context.Context, span Span, push *Pushdown, batchRows int, sink Sink) error {
	return r.Reader.Scan(ctx, span, push, batchRows, func(b *RowBatch) error {
		n := 0
		for i := range b.Len() {
			if r.keep[string(b.Key(i))] {
				b.moveRow(n, i)
				n++
			}
		}
		b.truncate(n)
		if n == 0 {
			return nil
		}
		return sink(b)
	})
}

func newMergeReader(base Reader, staged Staged) *MergeReader {
	r := new(MergeReader)
	r.Reset(lentReader{base}, staged)
	return r
}

// A merged scan returns what a model of the table returns: with every span,
// batch size and filter, over whole and partial base scans, with rows that
// were replaced, deleted, inserted and stored again after a delete.
func TestMergeReaderAgainstModel(t *testing.T) {
	const rows = 60
	push, err := NewPushdown([]string{"n"}, []Term{{Column: 0, Op: OpGE, Kind: LitNumber, Lit: []byte("30")}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, be := range backends() {
		t.Run(be.name, func(t *testing.T) {
			rng := rand.New(rand.NewSource(1))
			open, _, closeFn := be.open(t, seedRows(rows))
			defer closeFn()
			base := open()
			for range 200 {
				ws := &WriteSet{log: &writeLog{}}
				model := map[string]int{}
				for i := range rows {
					model[fmt.Sprintf("k%04d", i)] = i
				}
				write := func(into map[string]int) {
					key, n := fmt.Sprintf("k%04d", rng.Intn(rows+20)), rng.Intn(60)
					if rng.Intn(3) == 0 {
						ws.stage([]byte(key), nil, true)
						delete(into, key)
						return
					}
					ws.stage([]byte(key), fmt.Appendf(nil, `{"id":"new","n":%d}`, n), false)
					into[key] = n
				}
				for range rng.Intn(40) {
					write(model)
				}
				staged := &stagedAt{ws, len(ws.log.versions)}
				later := maps(model)
				for range rng.Intn(10) {
					write(later) // the statement's own writes stay invisible
				}
				var span Span
				if rng.Intn(2) == 0 {
					span = Span{Lower: fmt.Appendf(nil, "k%04d", rng.Intn(40)), Upper: fmt.Appendf(nil, "k%04d", 20+rng.Intn(60))}
				}
				filter := push
				if rng.Intn(2) == 0 {
					filter = nil
				}
				var from Reader = base
				seen := map[string]bool{}
				if rng.Intn(2) == 0 {
					// Candidates: rows a stale index would name, right and wrong.
					for i := range rows {
						if key := fmt.Sprintf("k%04d", i); rng.Intn(2) == 0 {
							seen[key] = true
						} else if _, _, written := staged.Lookup([]byte(key)); !written {
							delete(model, key)
						}
					}
					from = partialReader{base, seen}
				}
				var want, got []string
				for key, n := range model {
					if span.Contains([]byte(key)) && (filter == nil || n >= 30) {
						want = append(want, fmt.Sprint(key, "=", n))
					}
				}
				batchRows := 1 + rng.Intn(20)
				r := newMergeReader(from, staged)
				kept := new(RowBatch)
				if err := r.Scan(t.Context(), span, filter, batchRows, func(b *RowBatch) error {
					if b.Len() == 0 || b.Len() > batchRows {
						t.Fatalf("batch of %d rows, limit %d", b.Len(), batchRows)
					}
					b.Take(kept)
					if b.Len() != 0 {
						t.Fatal("a taken batch kept rows")
					}
					for i := range kept.Len() {
						var n int
						doc := string(kept.Doc(i))
						if _, err := fmt.Sscanf(doc[len(doc)-3:], "%d}", &n); err != nil {
							if _, err = fmt.Sscanf(doc[len(doc)-2:], "%d}", &n); err != nil {
								t.Fatalf("%s: %v", doc, err)
							}
						}
						got = append(got, fmt.Sprint(string(kept.Key(i)), "=", n))
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				slices.Sort(want)
				slices.Sort(got)
				if !slices.Equal(got, want) {
					t.Fatalf("got  %v\nwant %v", got, want)
				}
			}
		})
	}
}

// A statement that moves the rows it scans sees each of them once, and none of
// the rows it stores.
func TestMergeReaderMovesEveryRowOnce(t *testing.T) {
	for _, be := range backends() {
		t.Run(be.name, func(t *testing.T) {
			open, _, closeFn := be.open(t, seedRows(500))
			defer closeFn()
			ws := &WriteSet{log: &writeLog{}}
			for i := range 200 {
				ws.stage(fmt.Appendf(nil, "k%04dx", i), []byte(`{}`), false)
			}
			visited := map[string]int{}
			r := newMergeReader(open(), &stagedAt{ws, len(ws.log.versions)})
			if err := r.Scan(t.Context(), Span{}, nil, 16, func(b *RowBatch) error {
				for i := range b.Len() {
					visited[string(b.Key(i))]++
					ws.stage(b.Key(i), nil, true)
					ws.stage(append([]byte("z"), b.Key(i)...), b.Doc(i), false)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if len(visited) != 700 {
				t.Fatalf("visited %d rows, want 700", len(visited))
			}
			for key, n := range visited {
				if n != 1 || key[0] != 'k' {
					t.Fatalf("visited %s %d times", key, n)
				}
			}
		})
	}
}

// ErrStop ends the scan in either half: no later row arrives.
func TestMergeReaderStops(t *testing.T) {
	open, _, closeFn := openDurable(t, seedRows(10))
	defer closeFn()
	ws := &WriteSet{log: &writeLog{}}
	for i := range 10 {
		ws.stage(fmt.Appendf(nil, "z%d", i), []byte(`{}`), false)
	}
	for stopAt := 1; stopAt <= 20; stopAt++ {
		rows := 0
		r := newMergeReader(open(), &stagedAt{ws, len(ws.log.versions)})
		if err := r.Scan(t.Context(), Span{}, nil, 1, func(b *RowBatch) error {
			if rows++; rows == stopAt {
				return ErrStop
			}
			return nil
		}); err != nil || rows != stopAt {
			t.Fatalf("stop at %d: %d rows, %v", stopAt, rows, err)
		}
	}
}

func TestMergeReaderGet(t *testing.T) {
	for _, be := range backends() {
		t.Run(be.name, func(t *testing.T) {
			open, _, closeFn := be.open(t, seedRows(5))
			defer closeFn()
			ws := &WriteSet{log: &writeLog{}}
			ws.stage([]byte("k0001"), []byte(`{"n":10}`), false)
			ws.stage([]byte("k0002"), nil, true)
			ws.stage([]byte("k0003"), nil, true)
			ws.stage([]byte("k0003"), []byte(`{"n":30}`), false)
			ws.stage([]byte("new"), []byte(`{"n":40}`), false)
			r := new(MergeReader)
			r.Reset(open(), &stagedAt{ws, len(ws.log.versions)})
			var dst RowBatch
			found := make([]bool, 6)
			if err := r.Get(t.Context(), [][]byte{
				[]byte("k0000"), []byte("k0001"), []byte("k0002"), []byte("k0003"), []byte("new"), []byte("none"),
			}, &dst, found); err != nil {
				t.Fatal(err)
			}
			got := ""
			for i := range dst.Len() {
				got += string(dst.Key(i)) + string(dst.Doc(i))
			}
			if got != `k0000{"id":"k0000","n":0}k0001{"n":10}k0003{"n":30}new{"n":40}` ||
				!slices.Equal(found, []bool{true, true, false, true, true, false}) {
				t.Fatalf("%v %s", found, got)
			}
		})
	}
}

// Take gives rows away: neither the reader's next batch nor a reused source
// buffer changes them.
func TestTakeOwnsRows(t *testing.T) {
	open, _, closeFn := openDurable(t, seedRows(100))
	defer closeFn()
	var batches []*RowBatch
	if err := (lentReader{open()}).Scan(t.Context(), Span{}, nil, 7, func(b *RowBatch) error {
		kept := new(RowBatch)
		b.Take(kept)
		batches = append(batches, kept)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	row := 0
	for _, b := range batches {
		for i := range b.Len() {
			if want := fmt.Sprintf(`{"id":"k%04d","n":%d}`, row, row); string(b.Doc(i)) != want {
				t.Fatalf("row %d is %s", row, b.Doc(i))
			}
			row++
		}
	}
	if row != 100 {
		t.Fatalf("%d rows", row)
	}

	source := []byte(`{"n":1}`)
	var lent, kept RowBatch
	kept.Append([]byte("old"), []byte("old"))
	lent.appendBorrowed([]byte("k"), source)
	lent.Take(&kept)
	clear(source)
	if kept.Len() != 1 || string(kept.Key(0)) != "k" || string(kept.Doc(0)) != `{"n":1}` {
		t.Fatalf("took %s=%s", kept.Key(0), kept.Doc(0))
	}
}

// Narrowed scans read the candidates only, inside the span, and a byte bound
// ends batches early.
func TestDurableReaderNarrow(t *testing.T) {
	open, _, closeFn := openDurable(t, seedRows(200))
	defer closeFn()
	r := open().(*DurableReader)
	all := scanAll(t, r, Span{}, 0)
	r.Narrow = Narrow{Masks: []store.Mask{}}
	if got := scanAll(t, r, Span{}, 0); len(got) != 0 {
		t.Fatalf("no candidates returned %d rows", len(got))
	}
	r.Narrow = Narrow{Skip: (*durable.DataSkippingFilter)(nil)}
	r.MaxBytes = 100
	batches := 0
	var got []string
	if err := r.Scan(t.Context(), Span{}, nil, 0, func(b *RowBatch) error {
		batches++
		if b.Bytes() > 200 {
			t.Fatalf("batch of %d bytes", b.Bytes())
		}
		for i := range b.Len() {
			got = append(got, string(b.Key(i))+"="+string(b.Doc(i)))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, all) || batches < 40 {
		t.Fatalf("%d rows in %d batches", len(got), batches)
	}
}

func TestMergeReaderAllocs(t *testing.T) {
	for _, rows := range []int{1, 32, 4096} {
		open, _, closeFn := openDurable(t, seedRows(rows))
		ws := &WriteSet{log: &writeLog{}}
		for i := range rows {
			ws.stage(fmt.Appendf(nil, "k%04dx", i), []byte(`{"n":1}`), false)
		}
		r, staged, base := new(MergeReader), &stagedAt{ws, len(ws.log.versions)}, open()
		r.Reset(base, staged)
		var kept RowBatch
		total := 0
		sink := func(b *RowBatch) error { b.Take(&kept); total += kept.Len(); return nil }
		ctx := context.Background()
		run := func() {
			total = 0
			if err := r.Scan(ctx, Span{}, nil, 0, sink); err != nil || total != 2*rows {
				t.Fatalf("%d rows, %v", total, err)
			}
		}
		for range 4 { // every buffer in the exchange reaches its size
			run()
		}
		if allocs := testing.AllocsPerRun(20, run); allocs != 0 {
			t.Errorf("%d rows: %.1f allocs per warmed scan, want 0", rows, allocs)
		}
		closeFn()
	}
}

type lendingBaseReader struct{ Reader }

func (lendingBaseReader) lends() bool { return true }

func TestMergeReaderGetBorrowedAllocsAndBound(t *testing.T) {
	open, _, closeFn := openDurable(t, seedRows(4))
	defer closeFn()
	ws := &WriteSet{log: &writeLog{}}
	keys := [][]byte{[]byte("k0000"), []byte("k0001"), []byte("k0002")}
	ws.stage(keys[0], []byte(`{"n":10}`), false)
	ws.stage(keys[2], []byte(`{"n":20}`), false)
	r := new(MergeReader)
	r.Reset(lendingBaseReader{open()}, &stagedAt{ws, len(ws.log.versions)})
	if !r.lends() {
		t.Fatal("expected base reader to lend batches")
	}
	var dst RowBatch
	found := make([]bool, len(keys))
	ctx := context.Background()
	run := func() {
		dst.Reset()
		clear(found)
		if err := r.Get(ctx, keys, &dst, found); err != nil {
			t.Fatal(err)
		}
		if dst.Len() != 3 || !found[0] || !found[1] || !found[2] {
			t.Fatalf("len=%d found=%v", dst.Len(), found)
		}
	}
	for range 3 {
		run()
	}
	if allocs := testing.AllocsPerRun(50, run); allocs != 0 {
		t.Fatalf("MergeReader.Get warm allocs = %.1f, want 0", allocs)
	}
	// Verify oversized outlier arena is dropped on next Get entry.
	bigKey := []byte("k0003")
	bigDoc := make([]byte, maxMergeGetArenaBytes+1024)
	ws.stage(bigKey, bigDoc, false)
	r.Reset(lendingBaseReader{open()}, &stagedAt{ws, len(ws.log.versions)})
	dst.Reset()
	if err := r.Get(ctx, [][]byte{bigKey}, &dst, found[:1]); err != nil {
		t.Fatal(err)
	}
	if cap(r.getArena) <= maxMergeGetArenaBytes {
		t.Fatalf("expected arena growth past %d, got %d", maxMergeGetArenaBytes, cap(r.getArena))
	}
	dst.Reset()
	if err := r.Get(ctx, keys[:1], &dst, found[:1]); err != nil {
		t.Fatal(err)
	}
	if cap(r.getArena) > maxMergeGetArenaBytes {
		t.Fatalf("oversized getArena was retained: cap=%d", cap(r.getArena))
	}
}
