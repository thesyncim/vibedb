package durable

import (
	"fmt"
	"maps"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	vibejson "github.com/thesyncim/vibejson"
)

// foldPartsTable is a table whose checkpoints take several commits, next to a
// map with the rows it must hold.
type foldPartsTable struct {
	*Table
	path    string
	options Options
	model   map[string]string
	r       *rand.Rand
	// The unique values that no row has, the last freed one at the end, and
	// the lowest one never used.
	free []int
	next int
	// counted is how many rows count changed.
	counted int
}

const (
	foldPartsKeys   = 16000
	foldPartsGroups = 40
)

// foldPartsIndexes are an index with many rows for each term and one with a
// term for each row.
func foldPartsIndexes() []store.IndexDefinition {
	return []store.IndexDefinition{
		{Name: "g", Paths: []string{"/g"}}, {Name: "s", Paths: []string{"/s"}},
		{Name: "u", Paths: []string{"/u"}, Unique: true},
	}
}

func (f *foldPartsTable) key(i int) string { return fmt.Sprintf("%08d", i) }

func (f *foldPartsTable) value(i int) string {
	text := make([]byte, 300)
	for at := range text {
		text[at] = byte('a' + f.r.Intn(26))
	}
	if len(f.options.Indexes) != 0 {
		u := f.next
		if last := len(f.free) - 1; last >= 0 {
			u, f.free = f.free[last], f.free[:last]
		} else {
			f.next++
		}
		return fmt.Sprintf(`{"g":%d,"n":%d,"s":"%s","u":%d}`, f.r.Intn(foldPartsGroups), i, text, u)
	}
	if f.r.Intn(20) == 0 {
		return fmt.Sprintf(`{"n":null,"s":"%s"}`, text)
	}
	return fmt.Sprintf(`{"n":%d,"s":"%s"}`, i, text)
}

func newFoldPartsTable(t *testing.T, indexes ...store.IndexDefinition) *foldPartsTable {
	t.Helper()
	f := &foldPartsTable{
		path: filepath.Join(t.TempDir(), "x"), model: make(map[string]string), r: rand.New(rand.NewSource(1)),
		options: Options{Backend: BackendPortable, Durability: DurabilitySync, RecoveryJournal: true,
			MaxDocumentBytes: 64 << 10, MaxBatchDocuments: 700, MaxBatchBytes: 1 << 20, ResidentBytes: 96 << 20,
			Indexes: indexes},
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
	var freed []int
	defer func() { f.free = append(f.free, freed...) }()
	for len(batch) < rows {
		i := f.r.Intn(foldPartsKeys)
		k := f.key(i)
		if i%10 == 0 {
			continue
		}
		if _, twice := batch[k]; twice {
			continue
		}
		if _, u, ok := strings.Cut(f.model[k], `,"u":`); ok {
			var value int
			fmt.Sscan(strings.TrimSuffix(u, "}"), &value)
			freed = append(freed, value)
		}
		if _, live := f.model[k]; live && f.r.Intn(3) == 0 {
			batch[k] = ""
		} else {
			batch[k] = f.value(i)
		}
	}
	return batch
}

// checkFoldPartsIndexes compares what the indexes find with the rows.
func checkFoldPartsIndexes(c *Table, model map[string]string) error {
	snapshot, err := c.Snapshot()
	if err != nil {
		return err
	}
	defer snapshot.Close()
	find := func(name, value string) (keys []string, err error) {
		var entries [4]vibejson.IndexEntry
		needle, err := vibejson.BuildIndex([]byte(value), entries[:])
		if err != nil {
			return nil, err
		}
		masks, err := snapshot.AppendIndexMasks(nil, name, needle)
		if err != nil {
			return nil, err
		}
		err = snapshot.RangeMasksRaw(masks, func(key, _ []byte) error {
			keys = append(keys, string(key))
			return nil
		})
		return keys, err
	}
	want := make([][]string, foldPartsGroups)
	for i, k := range slices.Sorted(maps.Keys(model)) {
		var g int
		if _, err := fmt.Sscanf(model[k], `{"g":%d,`, &g); err != nil {
			return err
		}
		want[g] = append(want[g], k)
		if i%97 == 0 {
			_, text, _ := strings.Cut(model[k], `"s":`)
			text, u, _ := strings.Cut(strings.TrimSuffix(text, "}"), `,"u":`)
			for name, value := range map[string]string{"s": text, "u": u} {
				if got, err := find(name, value); err != nil || !slices.Equal(got, []string{k}) {
					return fmt.Errorf("the index on %s finds %v for %s: %v", name, got, k, err)
				}
			}
		}
	}
	for g := range want {
		if got, err := find("g", fmt.Sprint(g)); err != nil || !slices.Equal(got, want[g]) {
			return fmt.Errorf("the index on g finds %d rows for %d, want %d: %v", len(got), g, len(want[g]), err)
		}
	}
	return nil
}

// count changes the field n of a few rows in place.
func (f *foldPartsTable) count(t *testing.T, rows int) {
	t.Helper()
	for ; rows > 0; rows-- {
		i := f.r.Intn(foldPartsKeys)
		k := f.key(i)
		old := fmt.Sprintf(`"n":%d,`, i)
		if i%10 == 0 || !strings.Contains(f.model[k], old) {
			continue
		}
		handled, _, err := f.UpdateJSONIntFieldDirect([]byte(k), []byte(`"n":`), FieldDeltaSetInt64, int64(i+foldPartsKeys))
		if err != nil {
			t.Fatal(err)
		}
		if handled {
			f.model[k] = strings.Replace(f.model[k], old, fmt.Sprintf(`"n":%d,`, i+foldPartsKeys), 1)
			f.counted++
		}
	}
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
	if len(c.options.Indexes) != 0 {
		return checkFoldPartsIndexes(c, model)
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
	t.Run("plain", func(t *testing.T) { testFoldPartsMatchModel(t) })
	t.Run("indexed", func(t *testing.T) { testFoldPartsMatchModel(t, foldPartsIndexes()...) })
}

func testFoldPartsMatchModel(t *testing.T, indexes ...store.IndexDefinition) {
	f := newFoldPartsTable(t, indexes...)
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
			f.count(t, 1)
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
	if f.counted < 50 {
		t.Fatalf("%d rows changed in place", f.counted)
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
	t.Run("plain", func(t *testing.T) { testFoldPartsCrashSweep(t) })
	t.Run("indexed", func(t *testing.T) { testFoldPartsCrashSweep(t, foldPartsIndexes()...) })
}

func testFoldPartsCrashSweep(t *testing.T, indexes ...store.IndexDefinition) {
	// plan.Commit counts from the start of the checkpoint.
	run := func(plan storeio.FaultPlan) (f *foldPartsTable, commits int, faulted bool) {
		fc := &faultController{plan: storeio.FaultPlan{Phase: storeio.FaultNone}}
		prev := storeCommitterFactory
		storeCommitterFactory = fc.factory()
		defer func() { storeCommitterFactory = prev }()
		f = newFoldPartsTable(t, indexes...)
		defer f.Close()
		for range 40 {
			f.write(t, f.change(1))
		}
		f.write(t, f.change(30))
		before := fc.device.Commits()
		plan.Commit += before
		fc.device.Program(plan)
		err := f.Flush()
		commits = fc.device.Commits() - before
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
	if commits < 4 {
		t.Fatalf("the checkpoint took %d commits", commits)
	}
	partial := 0
	phases := []storeio.FaultPhase{
		storeio.FaultAfterDataWrite, storeio.FaultAfterBarrier, storeio.FaultAfterRootWrite,
		storeio.FaultAfterFinalSync, storeio.FaultTornRoot,
	}
	for commit := range commits {
		stops := phases
		if commits > 15 && commit >= 2 && commit < commits-2 {
			// The parts in the middle are alike.
			stops = phases[commit%len(phases):][:1]
		}
		for _, phase := range stops {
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
	t.Run("plain", func(t *testing.T) { testFoldPartSkipsGeneration(t) })
	t.Run("indexed", func(t *testing.T) { testFoldPartSkipsGeneration(t, foldPartsIndexes()...) })
}

func testFoldPartSkipsGeneration(t *testing.T, indexes ...store.IndexDefinition) {
	f := newFoldPartsTable(t, indexes...)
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

// TestFoldPartsAfterCreateIndex builds the indexes of a table that has rows. Its
// writers must keep their shared syncs, and its checkpoints their parts.
func TestFoldPartsAfterCreateIndex(t *testing.T) {
	f := newFoldPartsTable(t)
	defer func() { f.Close() }()
	f.options.Indexes = foldPartsIndexes()
	keys := slices.Sorted(maps.Keys(f.model))
	for at := 0; at < len(keys); at += 250 {
		batch := make(map[string]string)
		for i := at; i < at+250; i++ {
			batch[keys[i]] = f.value(2 * i)
		}
		f.write(t, batch)
	}
	for _, index := range f.options.Indexes {
		if _, err := f.CreateIndex(index); err != nil {
			t.Fatal(err)
		}
	}
	if !f.packedLogicalCutEnabled() || !f.useSyncPointCut() {
		t.Fatal("the writers lost their shared syncs")
	}
	f.lowerLimit()
	parts, partial := 0, 0
	foldPartHook = func() {
		if parts++; parts%5 == 0 && f.checkCrash(t, fmt.Sprint("crash after part ", parts)) {
			partial++
		}
	}
	defer func() { foldPartHook = nil }()
	for range 3 {
		for range 40 {
			f.write(t, f.change(1+f.r.Intn(3)))
		}
		if err := f.Flush(); err != nil {
			t.Fatal(err)
		}
		if err := checkFoldPartsRows(f.Table, f.model); err != nil {
			t.Fatal(err)
		}
	}
	if partial == 0 {
		t.Fatalf("%d parts and no crash between two of them", parts)
	}
	f.checkCrash(t, "after the checkpoints")
}
