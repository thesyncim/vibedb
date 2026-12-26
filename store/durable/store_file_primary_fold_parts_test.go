package durable

import (
	"fmt"
	"maps"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// foldPartsTable is a table whose checkpoints take several commits, next to a
// map with the rows it must hold.
type foldPartsTable struct {
	*Table
	path    string
	options Options
	model   map[string]string
	r       *rand.Rand
}

const foldPartsKeys = 16000

func (f *foldPartsTable) key(i int) string { return fmt.Sprintf("%08d", i) }

func (f *foldPartsTable) value(i int) string {
	text := make([]byte, 300)
	for at := range text {
		text[at] = byte('a' + f.r.Intn(26))
	}
	return fmt.Sprintf(`{"n":%d,"s":"%s"}`, i, text)
}

func newFoldPartsTable(t *testing.T) *foldPartsTable {
	t.Helper()
	f := &foldPartsTable{
		path: filepath.Join(t.TempDir(), "x"), model: make(map[string]string), r: rand.New(rand.NewSource(1)),
		options: Options{Backend: BackendPortable, Durability: DurabilitySync, RecoveryJournal: true,
			MaxDocumentBytes: 64 << 10, MaxBatchDocuments: 700, MaxBatchBytes: 1 << 20, ResidentBytes: 64 << 20},
	}
	file, err := os.Create(f.path)
	if err != nil {
		t.Fatal(err)
	}
	if f.Table, err = Create(file, f.options); err != nil {
		t.Fatal(err)
	}
	for at := 0; at < foldPartsKeys; at += 500 {
		batch := make(map[string]string)
		for i := at; i < at+500; i += 2 {
			batch[f.key(i)] = f.value(i)
		}
		f.write(t, batch)
	}
	if err := f.Flush(); err != nil {
		t.Fatal(err)
	}
	if leaves := f.primaryRouter.Load().Len(); leaves < 12 {
		t.Fatalf("%d leaves", leaves)
	}
	f.lowerLimit()
	return f
}

// lowerLimit lets one commit write four leaves, and a part two.
func (f *foldPartsTable) lowerLimit() {
	overlay := f.overlay()
	overlay.dirtyByteLimit = 4 * uint64(overlay.maxLeafBytes+overlay.parentBytes)
}

// write puts the rows of batch and deletes those with no value.
func (f *foldPartsTable) write(t *testing.T, batch map[string]string) {
	t.Helper()
	if err := f.apply(batch); err != nil {
		t.Fatal(err)
	}
}

func (f *foldPartsTable) apply(batch map[string]string) error {
	var err error
	if len(batch) == 1 {
		for k, v := range batch {
			if v == "" {
				_, err = f.Delete([]byte(k))
			} else {
				_, err = f.Put([]byte(k), []byte(v))
			}
		}
	} else {
		err = f.Update(func(w *WriteBatch) error {
			for _, k := range slices.Sorted(maps.Keys(batch)) {
				if batch[k] == "" {
					if err := w.Delete([]byte(k)); err != nil {
						return err
					}
				} else if err := w.Put([]byte(k), []byte(batch[k])); err != nil {
					return err
				}
			}
			return nil
		})
	}
	if err != nil {
		return err
	}
	for k, v := range batch {
		if f.model[k] = v; v == "" {
			delete(f.model, k)
		}
	}
	return nil
}

// change writes rows random changes of rows anywhere in the table. It leaves
// the rows with a key that divides by 10 alone.
func (f *foldPartsTable) change(rows int) map[string]string {
	batch := make(map[string]string)
	for len(batch) < rows {
		i := f.r.Intn(foldPartsKeys)
		k := f.key(i)
		if i%10 == 0 {
			continue
		}
		if _, live := f.model[k]; live && f.r.Intn(3) == 0 {
			batch[k] = ""
		} else {
			batch[k] = f.value(i)
		}
	}
	return batch
}

func checkFoldPartsRows(c *Table, model map[string]string) error {
	want := slices.Sorted(maps.Keys(model))
	at := 0
	if err := c.RangeRawCurrent(func(k, v []byte) error {
		if at == len(want) || string(k) != want[at] || string(v) != model[want[at]] {
			return fmt.Errorf("row %d is %s %s", at, k, v)
		}
		at++
		return nil
	}); err != nil {
		return err
	}
	if at != len(want) || c.Len() != uint64(at) {
		return fmt.Errorf("%d rows and a count of %d, want %d", at, c.Len(), len(want))
	}
	for i := 0; i < len(want); i += 97 {
		if got, found, err := c.AppendRaw(nil, []byte(want[i])); err != nil || !found || string(got) != model[want[i]] {
			return fmt.Errorf("%s reads %s, %v, %v", want[i], got, found, err)
		}
	}
	return nil
}

// checkCrash opens a copy of the files as they are and compares its rows.
func (f *foldPartsTable) checkCrash(t *testing.T, when string) (partial bool) {
	t.Helper()
	copied := filepath.Join(t.TempDir(), "x")
	copyFileForCrash(t, f.path, copied)
	copyFileForCrash(t, f.path+".rjournal", copied+".rjournal")
	return checkFoldPartsFile(t, copied, f.options, when, f.model)
}

func checkFoldPartsFile(t *testing.T, path string, options Options, when string, models ...map[string]string) (partial bool) {
	t.Helper()
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if report, err := Verify(file); err != nil || !report.OK() {
		t.Fatalf("%s: verify: %v %v", when, err, report.Findings)
	}
	var slots [2][storeio.InlineSuperblockSize]byte
	for i := range slots {
		if _, err := file.ReadAt(slots[i][:], int64(i)*4096); err != nil {
			t.Fatal(err)
		}
	}
	root, _, err := storeio.SelectInlineSuperblock(slots[0][:], slots[1][:])
	if err != nil {
		t.Fatal(err)
	}
	partial = root.State.Options&storeio.StateOptionPartialFold != 0
	c, err := Open(file, options)
	if err != nil {
		t.Fatalf("%s: %v", when, err)
	}
	defer c.Close()
	for _, model := range models {
		if err = checkFoldPartsRows(c, model); err == nil {
			return partial
		}
	}
	t.Fatalf("%s: %v", when, err)
	return
}

// TestFoldPartsMatchModel changes rows all over a table that holds many more
// leaves than one commit can write. The table must have the rows of a map
// after each checkpoint, and so must a copy of its files taken between two of
// the checkpoint's commits, while other goroutines read.
func TestFoldPartsMatchModel(t *testing.T) {
	f := newFoldPartsTable(t)
	defer func() { f.Close() }()
	stable := make(map[string]string)
	for i := 0; i < foldPartsKeys; i += 10 {
		stable[f.key(i)] = f.model[f.key(i)]
	}
	var stop atomic.Bool
	var readers sync.WaitGroup
	for range 2 {
		readers.Go(func() {
			keys := slices.Collect(maps.Keys(stable))
			for i := 0; !stop.Load(); i++ {
				k := keys[i%len(keys)]
				if got, found, err := f.AppendRaw(nil, []byte(k)); err != nil || !found || string(got) != stable[k] {
					t.Errorf("reader: %s reads %s, %v, %v", k, got, found, err)
					return
				}
				if i%200 == 0 {
					seen := 0
					if err := f.RangeRawCurrent(func(k, v []byte) error {
						if want, ok := stable[string(k)]; ok {
							seen++
							if want != string(v) {
								return fmt.Errorf("%s is %s", k, v)
							}
						}
						return nil
					}); err != nil || seen != len(stable) {
						t.Errorf("reader: %d of %d rows: %v", seen, len(stable), err)
						return
					}
				}
			}
		})
	}
	defer readers.Wait()
	defer stop.Store(true)

	parts, partial := 0, 0
	foldPartHook = func() {
		if parts++; parts%5 == 0 {
			if f.checkCrash(t, fmt.Sprint("crash after part ", parts)) {
				partial++
			}
		}
	}
	defer func() { foldPartHook = nil }()
	for step := range 12 {
		for range 60 {
			rows := 1
			if f.r.Intn(4) == 0 {
				rows = 1 + f.r.Intn(40)
			}
			f.write(t, f.change(rows))
		}
		if step%3 == 0 {
			// One batch, and so one generation, for a whole checkpoint.
			if err := f.Flush(); err != nil {
				t.Fatal(err)
			}
			f.write(t, f.change(200))
		}
		f.checkCrash(t, fmt.Sprint("crash with waiting rows at step ", step))
		if err := f.Flush(); err != nil {
			t.Fatal(err)
		}
		if err := checkFoldPartsRows(f.Table, f.model); err != nil {
			t.Fatalf("step %d: %v", step, err)
		}
	}
	if parts < 20 || partial == 0 {
		t.Fatalf("%d parts, %d crashes between two of them", parts, partial)
	}
	stop.Store(true)
	readers.Wait()
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	checkFoldPartsFile(t, f.path, f.options, "reopened", f.model)
}

// TestFoldPartsCrashSweep stops a checkpoint of several commits at every write
// phase of each of them. Every image must recover to all accepted rows, and so
// must an image of that recovery stopped again.
func TestFoldPartsCrashSweep(t *testing.T) {
	run := func(plan storeio.FaultPlan) (f *foldPartsTable, commits [2]int, faulted bool) {
		fc := &faultController{plan: plan}
		prev := storeCommitterFactory
		storeCommitterFactory = fc.factory()
		defer func() { storeCommitterFactory = prev }()
		f = newFoldPartsTable(t)
		defer f.Close()
		for range 40 {
			f.write(t, f.change(1))
		}
		f.write(t, f.change(30))
		commits[0] = fc.device.Commits()
		err := f.Flush()
		commits[1] = fc.device.Commits()
		if err != nil && !fc.device.Faulted() {
			t.Fatal(err)
		}
		copied := filepath.Join(t.TempDir(), "x")
		copyFileForCrash(t, f.path, copied)
		copyFileForCrash(t, f.path+".rjournal", copied+".rjournal")
		f.path = copied
		return f, commits, fc.device.Faulted()
	}
	_, commits, _ := run(storeio.FaultPlan{Phase: storeio.FaultNone})
	if commits[1]-commits[0] < 4 {
		t.Fatalf("the checkpoint took %d commits", commits[1]-commits[0])
	}
	partial := 0
	for commit := commits[0]; commit < commits[1]; commit++ {
		for _, phase := range []storeio.FaultPhase{
			storeio.FaultAfterDataWrite, storeio.FaultAfterBarrier, storeio.FaultAfterRootWrite,
			storeio.FaultAfterFinalSync, storeio.FaultTornRoot,
		} {
			f, _, faulted := run(storeio.FaultPlan{Commit: commit, Phase: phase})
			if !faulted {
				continue
			}
			if checkFoldPartsFile(t, f.path, f.options, fmt.Sprintf("commit %d phase %d", commit, phase), f.model) {
				partial++
			}
		}
	}
	if partial == 0 {
		t.Fatal("no crash left a root between two parts")
	}
}

// TestFoldPartsByLeafCount has more waiting leaves than one commit writes,
// while their bytes would fit in it.
func TestFoldPartsByLeafCount(t *testing.T) {
	f := newFoldPartsTable(t)
	defer func() { f.Close() }()
	overlay := f.overlay()
	overlay.dirtyByteLimit = 1 << 40
	overlay.bucketLimit, f.primaryParentBudget = 5, 5
	parts := 0
	foldPartHook = func() { parts++ }
	defer func() { foldPartHook = nil }()
	for step := range 10 {
		most := uint32(0)
		for range 40 {
			f.write(t, f.change(1))
			most = max(most, f.overlay().bucketCount.Load())
		}
		f.write(t, f.change(12))
		if most <= 5 {
			t.Fatalf("%d leaves waited", most)
		}
		if err := f.Flush(); err != nil {
			t.Fatal(err)
		}
		if err := checkFoldPartsRows(f.Table, f.model); err != nil {
			t.Fatalf("step %d: %v", step, err)
		}
	}
	if parts < 10 {
		t.Fatalf("%d parts", parts)
	}
	f.checkCrash(t, "after the checkpoints")
}

// TestFoldPartSkipsGeneration stops a checkpoint after a part that moved the
// rows to a generation without a journal record. The table must take more
// writes and recover them.
func TestFoldPartSkipsGeneration(t *testing.T) {
	f := newFoldPartsTable(t)
	defer func() { f.Close() }()
	f.overlay().bucketLimit = 1
	f.write(t, map[string]string{f.key(0): "", f.key(foldPartsKeys / 2): "", f.key(foldPartsKeys - 2): ""})
	f.writer.Lock()
	err := f.foldPartLocked()
	if err != nil || !f.journal.WindowEnded() || !f.overlay().hasPending() {
		f.writer.Unlock()
		t.Fatalf("the part: %v, window ended %v, rows wait %v", err, f.journal.WindowEnded(), f.overlay().hasPending())
	}
	f.writer.Unlock()
	f.checkCrash(t, "after the part")
	for step := range 30 {
		f.write(t, f.change(1+step%2*3))
		f.checkCrash(t, fmt.Sprint("write ", step))
	}
	if err := checkFoldPartsRows(f.Table, f.model); err != nil {
		t.Fatal(err)
	}
}
