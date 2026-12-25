package durable

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
)

// foldPlacementWorkload builds the arena shape of an unindexed bulk load in a
// small cache. Rows arrive in short ascending runs at scattered starting points,
// so leaves grow to most of a MaxPageSize zone, and a final sweep touches one
// row in each of many leaves. The sweep leaves a buffered window of large
// volatile leaves, and a checkpoint must copy every one of them while the
// originals stay dirty: about two zones per leaf. Byte admission counts the
// window's bytes and lets it outgrow what the fold can place.
type foldPlacementWorkload struct {
	rows  int
	sweep int
	rng   *rand.Rand
	// written holds every row, in write order, for verification.
	written []foldPlacementRow
}

type foldPlacementRow struct{ key, value []byte }

const foldPlacementKeySpace = 1 << 30

func foldPlacementKey(first uint64, second uint32) []byte {
	return fmt.Appendf(nil, "%010d\x00%08x", first, second)
}

// foldPlacementValue draws a ~500-byte document: inline, but large and random
// enough that about a hundred rows fill a compressed leaf.
func foldPlacementValue(rng *rand.Rand, key []byte) []byte {
	first, second, _ := bytes.Cut(key, []byte{0})
	pad := make([]byte, 470)
	for i := range pad {
		pad[i] = byte('a' + rng.UintN(26))
	}
	return fmt.Appendf(nil, `{"a":"%s","b":"%s","p":"%s"}`, first, second, pad)
}

func foldPlacementOptions() Options {
	return Options{
		ResidentBytes:     7 << 20,
		MaxBatchDocuments: 33,
		MaxDocumentBytes:  64 << 10,
		MaxKeyBytes:       128,
		InlineValueBytes:  512,
	}
}

func (w *foldPlacementWorkload) row(first uint64, second uint32) foldPlacementRow {
	key := foldPlacementKey(first, second)
	return foldPlacementRow{key: key, value: foldPlacementValue(w.rng, key)}
}

func (w *foldPlacementWorkload) put(t *testing.T, coll *Table, rows []foldPlacementRow) {
	t.Helper()
	for start := 0; start < len(rows); start += coll.options.MaxBatchDocuments {
		end := min(start+coll.options.MaxBatchDocuments, len(rows))
		if err := coll.Update(func(batch *WriteBatch) error {
			for _, row := range rows[start:end] {
				if err := batch.Put(row.key, row.value); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("insert batch at row %d of %d: %v", start, len(rows), err)
		}
		w.written = append(w.written, rows[start:end]...)
	}
}

// load writes the scattered ascending runs, makes them durable, then sweeps one
// new key into each of w.sweep evenly spaced leaves without a checkpoint.
func (w *foldPlacementWorkload) load(t *testing.T, coll *Table) {
	t.Helper()
	w.rng = rand.New(rand.NewPCG(1, 2))
	const runLength = 200
	rows := make([]foldPlacementRow, 0, w.rows)
	first, left := uint64(0), 0
	for range w.rows {
		if left == 0 {
			first, left = w.rng.Uint64N(foldPlacementKeySpace), runLength
		}
		left--
		first = (first + w.rng.Uint64N(foldPlacementKeySpace/runLength/2)) % foldPlacementKeySpace
		rows = append(rows, w.row(first, w.rng.Uint32()))
	}
	w.put(t, coll, rows)
	if err := coll.Flush(); err != nil {
		t.Fatalf("Flush after load: %v", err)
	}
	step := uint64(foldPlacementKeySpace) / uint64(w.sweep)
	rows = rows[:0]
	for i := range w.sweep {
		rows = append(rows, w.row(uint64(i)*step+step/2, 0xffffffff))
	}
	w.put(t, coll, rows)
}

// split inserts runs into one leaf until it splits. A structural split folds
// the buffered window before it rebuilds the tablet, which is where the
// reported bulk load failed.
func (w *foldPlacementWorkload) split(t *testing.T, coll *Table) {
	t.Helper()
	before := coll.Stats().PrimaryLeafSplits
	// Rows for a full leaf wait in memory, so it splits when the window fills.
	const batch, most = 330, 330 * 32
	rows := make([]foldPlacementRow, 0, batch)
	for next := uint32(0); next < most; {
		rows = rows[:0]
		for range batch {
			rows = append(rows, w.row(foldPlacementKeySpace/2, next))
			next++
		}
		w.put(t, coll, rows)
		if coll.Stats().PrimaryLeafSplits != before {
			return
		}
	}
	t.Fatal("the split trigger did not split a leaf")
}

func (w *foldPlacementWorkload) verify(t *testing.T, coll *Table) {
	t.Helper()
	if got := coll.Len(); got != uint64(len(w.written)) {
		t.Fatalf("Len = %d, want %d", got, len(w.written))
	}
	var value []byte
	for i := 0; i < len(w.written); i += 37 {
		row := w.written[i]
		var found bool
		var err error
		value, found, err = coll.AppendRaw(value[:0], row.key)
		if err != nil || !found || !bytes.Equal(value, row.value) {
			t.Fatalf("row %d: found=%v err=%v value matches=%v",
				i, found, err, bytes.Equal(value, row.value))
		}
	}
}

// TestBufferedWindowFoldFitsCachePlacement covers every way the buffered window
// reaches its fold: an explicit Flush, the fold a structural split runs first,
// and Close. Each runs with and without deferred syncs, which change barriers
// and nothing in the cache. Before admission counted placement, each trigger
// failed with "no clean unpinned Store page-cache extent is available" while a
// sixth of the cache was free by bytes.
func TestBufferedWindowFoldFitsCachePlacement(t *testing.T) {
	for _, deferred := range []bool{false, true} {
		for _, trigger := range []string{"flush", "split", "close"} {
			name := trigger
			if deferred {
				name = "deferred/" + trigger
			}
			t.Run(name, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "window.vibe")
				file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
				if err != nil {
					t.Fatal(err)
				}
				coll, err := Create(file, foldPlacementOptions())
				if err != nil {
					t.Fatal(err)
				}
				closed := false
				defer func() {
					if !closed {
						_ = coll.Close()
					}
				}()
				if deferred {
					if err := coll.DeferSyncs(); err != nil {
						t.Fatal(err)
					}
				}
				workload := &foldPlacementWorkload{rows: 7000, sweep: 90}
				workload.load(t, coll)
				switch trigger {
				case "flush":
					if err := coll.Flush(); err != nil {
						t.Fatalf("Flush of the swept window: %v", err)
					}
				case "split":
					workload.split(t, coll)
				case "close":
					closed = true
					if err := coll.Close(); err != nil {
						t.Fatalf("Close with the swept window buffered: %v", err)
					}
					file, err := os.OpenFile(path, os.O_RDWR, 0o600)
					if err != nil {
						t.Fatal(err)
					}
					coll, err = Open(file, foldPlacementOptions())
					if err != nil {
						t.Fatalf("reopen: %v", err)
					}
					closed = false
				}
				workload.verify(t, coll)
			})
		}
	}
}
