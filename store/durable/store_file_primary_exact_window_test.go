package durable

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

// exactTestWindow is the number of term records after which the windows of a
// test with lowerExactWindow fold.
const exactTestWindow = 8192

func lowerExactWindow(t *testing.T) {
	t.Helper()
	before := exactWindowMost
	exactWindowMost = exactTestWindow
	t.Cleanup(func() { exactWindowMost = before })
}

// TestExactWindowTables fills a window whose terms collide, also at the last
// slot of its tables, and finds everything after each table has grown.
func TestExactWindowTables(t *testing.T) {
	const terms = 5000
	e := newPrimaryExactEpoch(2)
	e.recordLimit = terms
	term := func(i int) []byte { return []byte{byte(i), byte(i >> 8)} }
	hash := func(i int) uint64 { return uint64(2*(i/2) + exactFirstSlots - 1) }
	for i := range terms {
		if id, ok := e.reserveTermEntry(hash(i), 0, term(i)); !ok || id != uint32(i+1) {
			t.Fatal(i, id, ok)
		}
		if id, ok := e.reserveTileEntry(uint32(i)); !ok || id != uint32(i+1) {
			t.Fatal(i, id, ok)
		}
	}
	if _, ok := e.reserveTermEntry(1, 1, term(0)); ok {
		t.Fatal("a term beyond the limit")
	}
	if _, ok := e.reserveTileEntry(terms); ok {
		t.Fatal("a tile beyond the limit")
	}
	for i := range terms {
		if id := e.lookupTermEntry(hash(i), 0, term(i)); id != uint32(i+1) {
			t.Fatal(i, id)
		}
		if id := e.lookupTermEntry(hash(i), 1, term(i)); id != 0 {
			t.Fatal("wrong index", i, id)
		}
		if id := e.lookupTileEntry(uint32(i)); id != uint32(i+1) {
			t.Fatal(i, id)
		}
	}
	e.reset()
	if e.lookupTileEntry(0) != 0 || e.lookupTermEntry(hash(0), 0, term(0)) != 0 {
		t.Fatal("stale slots after reset")
	}
}

// TestExactWindowPostings gives terms few and many tiles.
func TestExactWindowPostings(t *testing.T) {
	e := newPrimaryExactEpoch(1)
	want := make(map[[2]uint32]uint32)
	for i, tiles := range []uint32{1, exactListedPostings, exactListedPostings + 1, 3000} {
		entry, ok := e.reserveTermEntry(uint64(i), 0, []byte{byte(i)})
		if !ok {
			t.Fatal(i)
		}
		for tile := range tiles {
			id, ok := e.reservePosting(entry, 3*tile)
			if !ok || want[[2]uint32{entry, 3 * tile}] != 0 {
				t.Fatal(i, tile, ok)
			}
			want[[2]uint32{entry, 3 * tile}] = id
		}
	}
	for at, id := range want {
		if got, ok := e.reservePosting(at[0], at[1]); !ok || got != id {
			t.Fatal(at, got, id)
		}
		if got := e.lookupPosting(at[0], at[1]+1); got != 0 {
			t.Fatal(at, got)
		}
	}
	if e.postingN != len(want) {
		t.Fatal(e.postingN, len(want))
	}
	for entry := uint32(1); entry <= 4; entry++ {
		listed := 0
		for id := e.termEntries.at(entry).newest.Load(); id != 0; id = e.postings.at(id).next {
			listed++
		}
		if listed != int(e.termEntries.at(entry).postings) {
			t.Fatal(entry, listed)
		}
	}
}

// TestExactWindowGrowth takes records up to the limit, and a warm window of an
// ordinary size allocates nothing.
func TestExactWindowGrowth(t *testing.T) {
	e := newPrimaryExactEpoch(1)
	e.recordLimit = 1 << 15
	e.ensureOverlayLocked()
	fill := func(n int) {
		e.reset()
		for i := range n {
			id, ok := e.allocTermRecord()
			if !ok || id != uint32(i+1) {
				t.Fatal(i, id, ok)
			}
			*e.termRecords.at(id) = primaryExactTermRecord{gen: uint64(id)}
		}
	}
	fill(e.recordLimit)
	if _, ok := e.allocTermRecord(); ok {
		t.Fatal("a record beyond the limit")
	}
	if e.tileRecords.more[0] != nil {
		t.Fatal("term records grew the tile records")
	}
	for i := range e.recordLimit {
		if e.termRecords.at(uint32(i+1)).gen != uint64(i+1) {
			t.Fatal(i)
		}
	}
	warm := exactFirstChunk << (exactKeptChunks - 1)
	if n := alloctest.PerRun(10, func() { fill(warm) }); n != 0 {
		t.Fatal("a warm window allocated", n)
	}
	e.reset()
	if e.termRecords.more[exactKeptChunks-1] != nil {
		t.Fatal("a recycled window kept its largest chunks")
	}
	e.dropOverlaySlabs()
	if e.termRecords.first != nil || e.termRecords.more[0] != nil {
		t.Fatal("kept dropped storage")
	}
}

// TestExactWindowOrder inserts terms in several orders and walks them.
func TestExactWindowOrder(t *testing.T) {
	r := rand.New(rand.NewSource(3))
	orders := map[string]func(i int) uint64{
		"ascending":  func(i int) uint64 { return uint64(i) * 2 },
		"descending": func(i int) uint64 { return uint64(1<<20 - 2*i) },
		"random":     func(int) uint64 { return uint64(r.Intn(1<<20)) * 2 },
		"two runs":   func(i int) uint64 { return uint64(i%2)<<30 + uint64(i)*2 },
	}
	for name, at := range orders {
		e := newPrimaryExactEpoch(2)
		have := [2]map[string]bool{{}, {}}
		for i := range 6000 {
			term := binary.BigEndian.AppendUint64(nil, at(i))
			index := uint32(i & 1)
			if _, ok := e.reserveTermEntry(r.Uint64(), index, term); !ok {
				t.Fatal(name, i)
			}
			have[index][string(term)] = true
		}
		for index := range uint32(2) {
			want := slices.Sorted(maps.Keys(have[index]))
			walk := func(lower []byte) (terms []string) {
				for id := e.firstTerm(index, lower); id != 0; id = e.nextTerm(id) {
					terms = append(terms, string(e.termBytesFor(e.termEntries.at(id))))
				}
				return slices.Compact(terms)
			}
			if got := walk(nil); !slices.Equal(got, want) {
				t.Fatalf("%s: %d terms, want %d", name, len(got), len(want))
			}
			for range 50 {
				lower := binary.BigEndian.AppendUint64(nil, uint64(r.Intn(1<<21)))
				from, _ := slices.BinarySearch(want, string(lower))
				if got := walk(lower); !slices.Equal(got, want[from:]) {
					t.Fatalf("%s: from %x: %d terms, want %d", name, lower, len(got), len(want)-from)
				}
			}
		}
	}
}

// TestExactWindowGrowsUnderReaders publishes terms while others look up and
// walk what was there before they began.
func TestExactWindowGrowsUnderReaders(t *testing.T) {
	const terms = 40000
	e := newPrimaryExactEpoch(1)
	e.ensureOverlayLocked()
	name := func(i int) []byte { return fmt.Appendf(nil, "%08d", i*7919%terms) }
	var published atomic.Int64
	var readers sync.WaitGroup
	for reader := range 3 {
		readers.Go(func() {
			r := rand.New(rand.NewSource(int64(reader)))
			for {
				n := int(published.Load())
				if n == terms || t.Failed() {
					return
				}
				if n == 0 {
					continue
				}
				i := r.Intn(n)
				id := e.lookupTermEntry(uint64(i), 0, name(i))
				if id != uint32(i+1) {
					t.Errorf("term %d of %d is entry %d", i, n, id)
					return
				}
				record := e.recordAt(e.postings.at(e.termEntries.at(id).newest.Load()).head.Load(), uint64(n))
				if record == nil || record.bits != uint64(i) {
					t.Errorf("term %d of %d has no record", i, n)
					return
				}
				last := name(i)
				if got := e.termBytesFor(e.termEntries.at(e.firstTerm(0, last))); !bytes.Equal(got, last) {
					t.Errorf("the walk begins at %s, not %s", got, last)
					return
				}
				for id = e.nextTerm(id); id != 0 && r.Intn(50) != 0; id = e.nextTerm(id) {
					next := e.termBytesFor(e.termEntries.at(id))
					if bytes.Compare(last, next) >= 0 {
						t.Errorf("%s comes before %s", last, next)
						return
					}
					last = next
				}
			}
		})
	}
	for i := range terms {
		entry, ok := e.reserveTermEntry(uint64(i), 0, name(i))
		if !ok {
			t.Fatal(i)
		}
		posting, _ := e.reservePosting(entry, uint32(i))
		record, ok := e.allocTermRecord()
		if !ok {
			t.Fatal(i)
		}
		*e.termRecords.at(record) = primaryExactTermRecord{gen: uint64(i + 1), bits: uint64(i)}
		e.postings.at(posting).head.Store(record)
		published.Store(int64(i + 1))
	}
	readers.Wait()
}

// Readers that walk an index in order bring in what arrived, while the writer
// adds terms. Each walk is in order and has every term from before it began.
func TestExactWindowOrdersForReaders(t *testing.T) {
	e := newPrimaryExactEpoch(2)
	const terms = 20000
	term := func(i int) []byte {
		// Half of the terms differ only behind their first eight bytes.
		if i%2 == 0 {
			return fmt.Appendf(nil, "the same start %08x", uint32(i)*0x9E3779B1)
		}
		return fmt.Appendf(nil, "%08x", uint32(i)*0x9E3779B1)
	}
	var added atomic.Int64
	var readers sync.WaitGroup
	e.ensureOverlayLocked()
	for r := range 3 {
		readers.Go(func() {
			for index := uint32(r % 2); ; {
				least := added.Load()
				seen, last := int64(0), []byte(nil)
				for id := e.firstTerm(index, nil); id != primaryExactNilIdx; id = e.nextTerm(id) {
					key := e.termBytesFor(e.termEntries.at(id))
					if bytes.Compare(last, key) >= 0 {
						t.Errorf("index %d has %q behind %q", index, key, last)
						return
					}
					last = key
					seen++
				}
				if seen < least {
					t.Errorf("index %d has %d terms, want %d", index, seen, least)
					return
				}
				if least == terms {
					return
				}
			}
		})
	}
	for i := range terms {
		for index := range uint32(2) {
			key := term(i)
			if _, ok := e.reserveTermEntry(uint64(i), index, key); !ok {
				t.Fatalf("no room for term %d", i)
			}
		}
		added.Store(int64(i + 1))
	}
	readers.Wait()
}
