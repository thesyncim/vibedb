package durable

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	vibejson "github.com/thesyncim/vibejson"
)

func liveSnapshotKey(at int) string { return fmt.Sprintf("k%02d-%06d", at%7, at) }

func liveSnapshotDoc(at, group, version int) string {
	pad := ""
	if at%97 == 0 {
		pad = strings.Repeat("x", 6000) // out of line
	}
	return fmt.Sprintf(`{"group":%d,"id":%d,"pad":"%s","version":%d}`, group, at, pad, version)
}

func liveSnapshotTable(t testing.TB, mode DurabilityMode, rows map[string]string) *Table {
	t.Helper()
	docs := make(map[string][]byte, len(rows))
	for key, doc := range rows {
		if len(doc) < 4000 {
			docs[key] = []byte(doc)
		}
	}
	options := primaryExactOverlayTestOptions("/group")
	options.Durability = mode
	table := buildIndexedPrimaryFile(t, t.TempDir(), "live-*", docs, options)
	for key, doc := range rows { // the builder takes no value stored out of line
		if len(doc) >= 4000 {
			if _, err := table.Put([]byte(key), []byte(doc)); err != nil {
				t.Fatal(err)
			}
		}
	}
	return table
}

// liveSnapshotCase is one snapshot and the rows it must show.
type liveSnapshotCase struct {
	snapshot Snapshot
	rows     map[string]string
	keys     []string
}

func (l *liveSnapshotCase) check(t *testing.T, rng *rand.Rand) {
	t.Helper()
	s := &l.snapshot
	if got := s.Len(); got != uint64(len(l.rows)) {
		t.Fatalf("Len = %d, want %d", got, len(l.rows))
	}
	for range 40 {
		key := liveSnapshotKey(rng.IntN(6400))
		want, exists := l.rows[key]
		got, found, err := s.AppendRaw([]byte("#"), []byte(key))
		if err != nil || found != exists || string(got) != "#"+want {
			t.Fatalf("AppendRaw(%s) = %.60q, %t, %v; want %.60q, %t", key, got, found, err, want, exists)
		}
		if found, err := s.ContainsKey([]byte(key)); err != nil || found != exists {
			t.Fatalf("ContainsKey(%s) = %t, %v; want %t", key, found, err, exists)
		}
	}
	expect := func(what string, keysOnly bool, in func(key string) bool, run func(fn func(key, value []byte) error) error) {
		t.Helper()
		var want []string
		for _, key := range l.keys {
			if in(key) {
				want = append(want, key)
			}
		}
		at := 0
		if err := run(func(key, value []byte) error {
			if at >= len(want) || string(key) != want[at] {
				return fmt.Errorf("row %d is %q, want %q", at, key, want[min(at, len(want)-1):])
			}
			if doc := l.rows[want[at]]; keysOnly && value != nil || !keysOnly && string(value) != doc {
				return fmt.Errorf("row %q is %.80q, want %.80q", key, value, doc)
			}
			at++
			return nil
		}); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if at != len(want) {
			t.Fatalf("%s: %d rows, want %d", what, at, len(want))
		}
	}
	expect("RangeRaw", false, func(string) bool { return true }, s.RangeRaw)
	lower, upper := liveSnapshotKey(rng.IntN(2600)), liveSnapshotKey(rng.IntN(2600))
	if lower > upper {
		lower, upper = upper, lower
	}
	for _, exclusive := range []bool{false, true} {
		between := func(key string) bool {
			return key >= lower && key < upper && !(exclusive && key == lower)
		}
		expect("RangeBoundsRawBuffer", false, between, func(fn func(key, value []byte) error) error {
			_, err := s.RangeBoundsRawBuffer([]byte(lower), []byte(upper), nil, exclusive, fn)
			return err
		})
	}
	between := func(key string) bool { return key >= lower && key < upper }
	expect("RangeBoundsRawInto", false, between, func(fn func(key, value []byte) error) error {
		var rows []byte
		_, err := s.RangeBoundsRawInto([]byte(lower), []byte(upper), &rows, nil, func(key, value []byte) error {
			if !bytes.HasSuffix(rows, append(bytes.Clone(key), value...)) && len(value) < 4000 {
				return errors.New("row is not at the end of the buffer")
			}
			return fn(key, value)
		})
		return err
	})
	if lower < upper {
		expect("RangeBoundsKeysBuffer", true, between, func(fn func(key, value []byte) error) error {
			return s.RangeBoundsKeysBuffer([]byte(lower), []byte(upper), fn)
		})
	}
	expect("RangeAfterRaw", false, func(key string) bool { return key > lower }, func(fn func(key, value []byte) error) error {
		return s.RangeAfterRaw([]byte(lower), fn)
	})
	prefix := fmt.Sprintf("k%02d-0%02d", rng.IntN(8), rng.IntN(30))
	expect("RangePrefixRaw", false, func(key string) bool { return strings.HasPrefix(key, prefix) }, func(fn func(key, value []byte) error) error {
		return s.RangePrefixRaw([]byte(prefix), fn)
	})

	group := rng.IntN(20)
	value, err := vibejson.BuildIndex(fmt.Append(nil, group), make([]vibejson.IndexEntry, 4))
	if err != nil {
		t.Fatal(err)
	}
	var workspace IndexWorkspace
	masks, err := s.AppendIndexMasksInto(nil, &workspace, "group", value)
	if err != nil {
		t.Fatal(err)
	}
	held := fmt.Sprintf(`"group":%d,`, group)
	expect("RangeMasksRaw", false, func(key string) bool { return strings.Contains(l.rows[key], held) }, func(fn func(key, value []byte) error) error {
		return s.RangeMasksRaw(masks, fn)
	})
	expect("RangeMasksBoundsRawBuffer", false, func(key string) bool { return between(key) && strings.Contains(l.rows[key], held) }, func(fn func(key, value []byte) error) error {
		_, err := s.RangeMasksBoundsRawBuffer(masks, []byte(lower), []byte(upper), nil, false, fn)
		return err
	})

	stop := errors.New("stop")
	seen := 0
	if err := s.RangeRaw(func(_, _ []byte) error {
		if seen++; seen == 3 {
			return stop
		}
		return nil
	}); err != stop || seen != 3 {
		t.Fatalf("stopped scan: %v after %d rows", err, seen)
	}
}

// A live snapshot shows exactly the rows of its cut, through every read it
// serves, before and after the table folds, replaces and deletes them.
func TestLiveSnapshotMatchesItsCut(t *testing.T) {
	for _, mode := range []struct {
		name   string
		mode   DurabilityMode
		rounds int
		live   int // snapshots that must not have folded
		split  int // and of those, the ones with leaves split in memory
	}{
		{"synchronous", DurabilitySync, 120, 60, 0},
		{"splitting", DurabilitySync, 90, 60, 6},
		{"buffered", DurabilityBufferedVisible, 30, 0, 0},
	} {
		t.Run(mode.name, func(t *testing.T) {
			rng := rand.New(rand.NewPCG(7, uint64(mode.mode)))
			doc := liveSnapshotDoc
			if mode.split != 0 { // a leaf with a row out of line is not split in memory
				doc = func(at, group, version int) string { return liveSnapshotDoc(97*at+1, group, version) }
			}
			rows := make(map[string]string)
			for at := range 2000 {
				rows[liveSnapshotKey(at)] = doc(at, at%20, 0)
			}
			table := liveSnapshotTable(t, mode.mode, rows)
			held := make([]*liveSnapshotCase, 3)
			live, split := 0, 0
			for round := range mode.rounds {
				step := 50
				if mode.split != 0 {
					step = 1 + rng.IntN(4)
				}
				if round%10 == 9 || mode.split != 0 {
					for base := 2600 + round*30; base < 2900+round*30; base += step {
						if err := table.Update(func(batch *WriteBatch) error {
							for at := base; at < base+step; at++ {
								key := liveSnapshotKey(at)
								if mode.split != 0 && at%4 == 0 { // a row of any leaf
									key = liveSnapshotKey(rng.IntN(2600))
								}
								rows[key] = doc(at, rng.IntN(20), round)
								if err := batch.Put([]byte(key), []byte(rows[key])); err != nil {
									return err
								}
							}
							return nil
						}); err != nil {
							t.Fatal(err)
						}
					}
				}
				changes := 1 + rng.IntN(60)
				if mode.split != 0 && round%4 != 0 {
					changes = 0
				}
				for change := range changes {
					at := rng.IntN(2600)
					key := liveSnapshotKey(at)
					var err error
					if rng.IntN(4) == 0 {
						delete(rows, key)
						_, err = table.Delete([]byte(key))
					} else {
						rows[key] = doc(at, rng.IntN(20), round*100+change)
						_, err = table.Put([]byte(key), []byte(rows[key]))
					}
					if err != nil {
						t.Fatal(err)
					}
				}
				if mode.split != 0 && round%8 == 0 { // the overlay is reused once no reader is left
					for at, l := range held {
						if l != nil {
							if err := l.snapshot.Close(); err != nil {
								t.Fatal(err)
							}
							held[at] = nil
						}
					}
				}
				slot := &held[round%len(held)]
				if *slot == nil {
					*slot = new(liveSnapshotCase)
				}
				next := *slot
				if err := table.SnapshotLiveInto(&next.snapshot); err != nil {
					t.Fatal(err)
				}
				if next.snapshot.live != nil {
					live++
					if len(next.snapshot.live.splits) != 0 {
						split++
					}
				}
				next.rows = maps.Clone(rows)
				next.keys = slices.Sorted(maps.Keys(rows))
				switch rng.IntN(6) {
				case 0:
					folded, err := table.Snapshot()
					if err != nil {
						t.Fatal(err)
					}
					if err := folded.Close(); err != nil {
						t.Fatal(err)
					}
				case 1:
					if err := table.Flush(); err != nil {
						t.Fatal(err)
					}
				}
				for _, l := range held {
					if l != nil {
						l.check(t, rng)
					}
				}
			}
			for _, l := range held {
				if l == nil {
					continue
				}
				if err := l.snapshot.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if live < mode.live || split < mode.split {
				t.Fatalf("%d of %d snapshots read rows in memory, %d with split leaves", live, mode.rounds, split)
			}
		})
	}
}

// Reads that need folded leaves must refuse a live snapshot, or decline so
// that their caller reads rows, and never miss the rows in memory.
func TestLiveSnapshotRefusesLeafReads(t *testing.T) {
	table := liveSnapshotTable(t, DurabilityBufferedVisible, map[string]string{"a": liveSnapshotDoc(1, 1, 0)})
	if _, err := table.Put([]byte("b"), []byte(liveSnapshotDoc(2, 1, 0))); err != nil {
		t.Fatal(err)
	}
	var s Snapshot
	if err := table.SnapshotLiveInto(&s); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.live == nil {
		t.Fatal("the snapshot folded")
	}
	if s.HasDocumentLeaves() || s.AutoSidecarBundle() != nil {
		t.Fatal("the snapshot offers its leaves")
	}
	filter, err := NewProjectionFilter([]string{"/id"})
	if err != nil {
		t.Fatal(err)
	}
	visit := func(int, []storeio.ColumnBlock) error { return nil }
	if _, err := s.VisitColumnBlocks(filter, nil, nil, false, -1, 0, nil, new(ColumnBlockScratch), visit, func([]byte) error { return nil }); !errors.Is(err, ErrLiveSnapshot) {
		t.Fatalf("VisitColumnBlocks: %v", err)
	}
	if err := s.Spans(new(SpanCursor), nil, nil, 1, 1); !errors.Is(err, ErrLiveSnapshot) {
		t.Fatalf("Spans: %v", err)
	}
	result, _, err := s.FilterProjectedRangeWithScratch(filter, nil, nil, false, nil, nil, nil, nil, nil, -1,
		func(uint64, []storeio.UnifiedProjectionField) error { return nil })
	if err != nil || result.Supported {
		t.Fatalf("FilterProjectedRange: %+v, %v", result, err)
	}
	if result, err := s.ExecuteLateMat(new(storeio.LeafQuery), -1, new(DurableLateMatScratch), nil); err != nil || result.Handled {
		t.Fatalf("ExecuteLateMat: %+v, %v", result, err)
	}
	if _, err := s.TinBuildForPath("/pad"); err == nil {
		t.Fatal("full-text search served a live snapshot")
	}
}

// A writer that looks rows up first pays for its lookups, not for a fold.
func TestLiveSnapshotDoesNotFoldOrAllocate(t *testing.T) {
	rows := make(map[string]string)
	for at := range 2000 {
		rows[liveSnapshotKey(at)] = liveSnapshotDoc(at+1, at%20, 0)
	}
	table := liveSnapshotTable(t, DurabilitySync, rows)
	folded, err := table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if err := folded.Close(); err != nil {
		t.Fatal(err)
	}
	key := []byte(liveSnapshotKey(11))
	if _, err := table.Put(key, []byte(liveSnapshotDoc(11, 3, 1))); err != nil {
		t.Fatal(err)
	}
	root := table.state.Load().root.PrimaryRoot
	value, err := vibejson.BuildIndex([]byte("3"), make([]vibejson.IndexEntry, 4))
	if err != nil {
		t.Fatal(err)
	}
	var (
		s         Snapshot
		workspace IndexWorkspace
		masks     []store.Mask
		raw       []byte
		scratch   []byte
		count     int
	)
	upper := []byte(liveSnapshotKey(11 + 7*30))
	visit := func(_, _ []byte) error { count++; return nil }
	run := func() {
		if err := table.SnapshotLiveInto(&s); err != nil {
			t.Fatal(err)
		}
		var err error
		if raw, _, err = s.AppendRaw(raw[:0], key); err != nil {
			t.Fatal(err)
		}
		if masks, err = s.AppendIndexMasksInto(masks[:0], &workspace, "group", value); err != nil {
			t.Fatal(err)
		}
		if scratch, err = s.RangeMasksRawBuffer(masks, scratch, visit); err != nil {
			t.Fatal(err)
		}
		if scratch, err = s.RangeBoundsRawBuffer(key, upper, scratch, false, visit); err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
	run()
	if allocs := alloctest.PerRun(200, run); allocs != 0 {
		t.Fatalf("lookups allocate %v times", allocs)
	}
	if count == 0 || table.state.Load().root.PrimaryRoot != root {
		t.Fatal("the lookups folded the table")
	}
}

// Every read of a live snapshot agrees with every other while writers publish
// and fold.
func TestLiveSnapshotUnderConcurrentWrites(t *testing.T) {
	rows := make(map[string]string)
	for at := range 700 {
		rows[liveSnapshotKey(at+1)] = liveSnapshotDoc(1, at%20, 0)
	}
	table := liveSnapshotTable(t, DurabilitySync, rows)
	done := make(chan struct{})
	var writers sync.WaitGroup
	for w := range 3 {
		writers.Add(1)
		go func() {
			defer writers.Done()
			rng := rand.New(rand.NewPCG(9, uint64(w)))
			for i := 0; ; i++ {
				select {
				case <-done:
					return
				default:
				}
				key := []byte(liveSnapshotKey(1 + rng.IntN(900)))
				var err error
				switch {
				case rng.IntN(4) == 0:
					_, err = table.Delete(key)
				case i%50 == 0:
					var folded *Snapshot
					if folded, err = table.Snapshot(); err == nil {
						err = folded.Close()
					}
				default:
					_, err = table.Put(key, []byte(liveSnapshotDoc(1, rng.IntN(20), i)))
				}
				if err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	defer writers.Wait()
	defer close(done)
	var (
		s         Snapshot
		workspace IndexWorkspace
	)
	for round := range 150 {
		if err := table.SnapshotLiveInto(&s); err != nil {
			t.Fatal(err)
		}
		held := make(map[string]string)
		if err := s.RangeRaw(func(key, value []byte) error {
			held[string(key)] = string(value)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if uint64(len(held)) != s.Len() {
			t.Fatalf("scan of %d rows, Len %d", len(held), s.Len())
		}
		for at := round % 9; at < 900; at += 9 {
			key := liveSnapshotKey(1 + at)
			got, found, err := s.AppendRaw(nil, []byte(key))
			if want, exists := held[key]; err != nil || found != exists || string(got) != want {
				t.Fatalf("AppendRaw(%s) = %q, %t, %v; the scan saw %q", key, got, found, err, want)
			}
		}
		group := round % 20
		value, err := vibejson.BuildIndex(fmt.Append(nil, group), make([]vibejson.IndexEntry, 4))
		if err != nil {
			t.Fatal(err)
		}
		masks, err := s.AppendIndexMasksInto(nil, &workspace, "group", value)
		if err != nil {
			t.Fatal(err)
		}
		seen := 0
		if err := s.RangeMasksRaw(masks, func(key, value []byte) error {
			if seen++; held[string(key)] != string(value) {
				return fmt.Errorf("masked row %s is %q, the scan saw %q", key, value, held[string(key)])
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		want := 0
		for _, doc := range held {
			if strings.HasPrefix(doc, fmt.Sprintf(`{"group":%d,`, group)) {
				want++
			}
		}
		if seen != want {
			t.Fatalf("index probe found %d rows, the scan %d", seen, want)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

// A leaf split publishes a new root while other leaves' rows still wait in
// memory. Scans of the current table must go on showing those rows.
func TestRangeRawCurrentAfterLeafSplits(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 0))
	rows := make(map[string]string)
	for at := range 2000 {
		rows[liveSnapshotKey(at)] = liveSnapshotDoc(at+1, at%20, 0)
	}
	table := liveSnapshotTable(t, DurabilitySync, rows)
	put := func(batch *WriteBatch, at, version int) error {
		key := liveSnapshotKey(at)
		rows[key] = liveSnapshotDoc(1, rng.IntN(20), version)
		if batch != nil {
			return batch.Put([]byte(key), []byte(rows[key]))
		}
		_, err := table.Put([]byte(key), []byte(rows[key]))
		return err
	}
	for round := range 100 {
		if round%10 == 9 {
			for base := 2600 + round*30; base < 2900+round*30; base += 50 {
				if err := table.Update(func(batch *WriteBatch) error {
					for at := base; at < base+50; at++ {
						if err := put(batch, at, round); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
		}
		for change := range 1 + rng.IntN(60) {
			if err := put(nil, rng.IntN(2600), round*100+change); err != nil {
				t.Fatal(err)
			}
		}
		stale := 0
		if err := table.RangeRawCurrent(func(key, value []byte) error {
			if rows[string(key)] != string(value) {
				stale++
			}
			return nil
		}); err != nil || stale != 0 {
			t.Fatalf("round %d: the scan showed %d old rows, %v", round, stale, err)
		}
	}
}

// A fold with no write between it and the snapshot publishes at the snapshot's
// own generation. The snapshot still reads the leaves from before it, whose
// rows have other slots.
func TestLiveSnapshotBeforeAFoldOfItsGeneration(t *testing.T) {
	rows := make(map[string]string)
	docs := make(map[string][]byte)
	for at := range 40 {
		key := liveSnapshotKey(at)
		rows[key] = liveSnapshotDoc(at+1000, 0, 0)
		docs[key] = []byte(rows[key])
	}
	options := primaryExactOverlayTestOptions("/group")
	options.Durability, options.Indexes = DurabilitySync, nil
	table := buildIndexedPrimaryFile(t, t.TempDir(), "live-*", docs, options)
	defer table.Close()
	for round := range 5 {
		gone, changed := liveSnapshotKey(round), liveSnapshotKey(20+round)
		if _, err := table.Delete([]byte(gone)); err != nil {
			t.Fatal(err)
		}
		delete(rows, gone)
		rows[changed] = liveSnapshotDoc(1020, 1, round+1)
		if _, err := table.Put([]byte(changed), []byte(rows[changed])); err != nil {
			t.Fatal(err)
		}
		var live Snapshot
		if err := table.SnapshotLiveInto(&live); err != nil {
			t.Fatal(err)
		}
		folded, err := table.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		if !live.Live() || live.Generation() != folded.Generation() {
			t.Fatalf("live %v at %d, folded at %d", live.Live(), live.Generation(), folded.Generation())
		}
		got := make(map[string]string)
		if err := live.RangeRaw(func(key, value []byte) error {
			got[string(key)] = string(value)
			return nil
		}); err != nil || !maps.Equal(got, rows) {
			t.Fatalf("round %d: %d rows, %v; want %d", round, len(got), err, len(rows))
		}
		if err := errors.Join(folded.Close(), live.Close()); err != nil {
			t.Fatal(err)
		}
	}
}

// A write to an indexed buffered table publishes a new state over the leaves of
// the last checkpoint. A snapshot of that state keeps those leaves after the
// snapshots from before the write are gone.
func TestLiveSnapshotKeepsItsLeaves(t *testing.T) {
	rows := map[string]string{}
	for i := range 2000 {
		rows[liveSnapshotKey(i)] = liveSnapshotDoc(i, i%5, 0)
	}
	table := liveSnapshotTable(t, DurabilityBufferedVisible, rows)
	random := rand.New(rand.NewPCG(3, 9))
	held := make([]struct {
		snapshot Snapshot
		rows     map[string]string
	}, 4)
	for round := range 200 {
		next := &held[round%len(held)]
		if err := table.SnapshotLiveInto(&next.snapshot); err != nil {
			t.Fatal(err)
		}
		next.rows = maps.Clone(rows)
		if err := table.Update(func(b *WriteBatch) error {
			for range 1 + random.IntN(12) {
				i := random.IntN(2000)
				key, doc := liveSnapshotKey(i), liveSnapshotDoc(i, random.IntN(5), round)
				rows[key] = doc
				if err := b.Put([]byte(key), []byte(doc)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if round%3 == 0 {
			if err := table.Flush(); err != nil {
				t.Fatal(err)
			}
		}
		for i := range held {
			if held[i].rows == nil {
				continue
			}
			seen := 0
			if _, err := held[i].snapshot.RangeRawBuffer(nil, func(key, value []byte) error {
				if held[i].rows[string(key)] != string(value) {
					return fmt.Errorf("%s holds %s", key, value)
				}
				seen++
				return nil
			}); err != nil || seen != len(held[i].rows) {
				t.Fatalf("round %d, snapshot %d: %d of %d rows, %v", round, i, seen, len(held[i].rows), err)
			}
		}
	}
	for i := range held {
		held[i].snapshot.Close()
	}
}
