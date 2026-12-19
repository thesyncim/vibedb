package durable

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

type ingestRow struct {
	key, value string
	remove     bool
}

// sliceIngestSource feeds rows from memory.
type sliceIngestSource struct {
	rows       []ingestRow
	next, mark int
}

func (s *sliceIngestSource) Next() ([]byte, []byte, bool, bool, error) {
	if s.next >= len(s.rows) {
		s.next = len(s.rows) + 1
		return nil, nil, false, false, nil
	}
	r := s.rows[s.next]
	s.next++
	return []byte(r.key), []byte(r.value), r.remove, true, nil
}

func (s *sliceIngestSource) Mark() { s.mark = max(s.next-1, 0) }

func (s *sliceIngestSource) Rewind() error { s.next = s.mark; return nil }

func ingestKey(i int) string { return fmt.Sprintf("k%09d", i) }

func ingestValue(r *rand.Rand, i, width int) string {
	var b strings.Builder
	fmt.Fprintf(&b, `{"i":%d,"p":"`, i)
	for b.Len() < width {
		b.WriteByte(byte('a' + r.Intn(26)))
	}
	b.WriteString(`"}`)
	return b.String()
}

func newIngestTable(t *testing.T, options Options) (*Table, *os.File, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "store")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	coll, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	return coll, file, path
}

func ingestTestOptions() Options {
	options := testFileStoreOptions()
	options.MaxSnapshotLeases = 64
	options.MaxRetiredExtents = 65536
	options.ResidentBytes = 64 << 20
	options.BufferCount = 0
	options.MaxBatchDocuments = 64
	return options
}

// checkIngestContent compares the table to model and verifies it.
func checkIngestContent(t *testing.T, coll *Table, model map[string]string) {
	t.Helper()
	got := snapshotTableContent(t, coll)
	if len(got) != len(model) {
		t.Fatalf("rows = %d, want %d", len(got), len(model))
	}
	for k, v := range model {
		if got[k] != v {
			t.Fatalf("key %q = %.40q, want %.40q", k, got[k], v)
		}
	}
	if n := coll.Len(); n != uint64(len(model)) {
		t.Fatalf("Len = %d, want %d", n, len(model))
	}
}

// buildIngestRun builds a sorted run over keys [0, span) that inserts,
// replaces and deletes against model, and applies it to model.
func buildIngestRun(r *rand.Rand, model map[string]string, span, n, width, wide int) []ingestRow {
	keys := map[int]bool{}
	for len(keys) < n {
		keys[r.Intn(span)] = true
	}
	order := make([]int, 0, n)
	for k := range keys {
		order = append(order, k)
	}
	slices.Sort(order)
	rows := make([]ingestRow, 0, n)
	for _, k := range order {
		key := ingestKey(k)
		_, exists := model[key]
		if exists && r.Intn(4) == 0 {
			rows = append(rows, ingestRow{key: key, remove: true})
			delete(model, key)
			continue
		}
		w := width
		if wide > 0 && r.Intn(wide) == 0 {
			w = 1500 // out of line
		}
		v := ingestValue(r, k, w)
		rows = append(rows, ingestRow{key: key, value: v})
		model[key] = v
	}
	return rows
}

func TestIngestSortedModel(t *testing.T) {
	for _, tc := range []struct {
		name         string
		leaves, move int
		limit        int
		window       bool
		scale        int
	}{
		{name: "default", scale: 1},
		{name: "small-steps", leaves: 3, move: 2, limit: 6, scale: 1},
		{name: "redo-owned-small-steps", leaves: 2, move: 3, limit: 5, window: true, scale: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.leaves != 0 {
				defer func(a, b, c int) {
					ingestLeavesPerGeneration, ingestMoveLeavesPerGeneration, ingestTabletLeafLimit = a, b, c
				}(ingestLeavesPerGeneration, ingestMoveLeavesPerGeneration, ingestTabletLeafLimit)
				ingestLeavesPerGeneration, ingestMoveLeavesPerGeneration, ingestTabletLeafLimit = tc.leaves, tc.move, tc.limit
			}
			options := ingestTestOptions()
			coll, file, _ := newIngestTable(t, options)
			defer file.Close()
			if !coll.CanIngestSorted() {
				t.Fatal("table refuses ingest")
			}
			r := rand.New(rand.NewSource(7))
			model := map[string]string{}
			// Seed through ordinary puts so ingest meets an existing graph.
			for i := 0; i < 3000/tc.scale; i += 3 {
				v := ingestValue(r, i, 120)
				if _, err := coll.Put([]byte(ingestKey(i)), []byte(v)); err != nil {
					t.Fatal(err)
				}
				model[ingestKey(i)] = v
			}
			if tc.window {
				if err := coll.BeginRedoOwned(); err != nil {
					t.Fatal(err)
				}
			}
			var moved, generations uint64
			for round, shape := range []struct{ span, n, width, wide int }{
				{6000, 2500, 150, 0},  // interleaved inserts, replaces, deletes
				{6000, 4000, 300, 9},  // with out-of-line values
				{20000, 6000, 90, 0},  // mostly beyond the last key: append
				{20000, 3000, 150, 5}, // dense rewrite
			} {
				rows := buildIngestRun(r, model, shape.span/tc.scale, shape.n/tc.scale, shape.width, shape.wide)
				stats, err := coll.IngestSorted(&sliceIngestSource{rows: rows})
				if err != nil {
					t.Fatalf("round %d: %v", round, err)
				}
				t.Logf("round %d: %+v", round, stats)
				moved += stats.LeavesMoved
				generations += stats.Generations
				if stats.Rows != uint64(len(rows)) {
					t.Fatalf("round %d: read %d of %d rows", round, stats.Rows, len(rows))
				}
				checkIngestContent(t, coll, model)
			}
			if tc.leaves != 0 && (moved == 0 || generations < 8) {
				t.Fatalf("small steps never split a tablet: moved %d leaves in %d generations", moved, generations)
			}
			if tc.window {
				if err := coll.EndRedoOwned(); err != nil {
					t.Fatal(err)
				}
			}
			if err := coll.Close(); err != nil {
				t.Fatal(err)
			}
			if report, err := Verify(file); err != nil {
				t.Fatalf("verify: %v %+v", err, report)
			}
			reopened, err := Open(file, options)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			checkIngestContent(t, reopened, model)
		})
	}
}

// TestIngestSortedEncodesEachLeafOnce checks the cost model on an append: the
// existing full leaves are kept, every output leaf is written once, and no
// leaf is rewritten twice.
func TestIngestSortedEncodesEachLeafOnce(t *testing.T) {
	options := ingestTestOptions()
	coll, file, _ := newIngestTable(t, options)
	defer file.Close()
	defer coll.Close()
	r := rand.New(rand.NewSource(3))
	model := map[string]string{}
	var rows []ingestRow
	for i := 0; i < 40000; i++ {
		v := ingestValue(r, i, 100)
		rows = append(rows, ingestRow{key: ingestKey(i), value: v})
		model[ingestKey(i)] = v
	}
	first, err := coll.IngestSorted(&sliceIngestSource{rows: rows[:20000]})
	if err != nil {
		t.Fatal(err)
	}
	second, err := coll.IngestSorted(&sliceIngestSource{rows: rows[20000:]})
	if err != nil {
		t.Fatal(err)
	}
	checkIngestContent(t, coll, model)
	if first.LeavesRewritten > 1 || second.LeavesRewritten > 1 {
		t.Fatalf("append rewrote leaves: %+v / %+v", first, second)
	}
	if second.Inserted != 20000 || second.Replaced != 0 {
		t.Fatalf("second run stats %+v", second)
	}
}

func TestIngestSortedRejectsDisorder(t *testing.T) {
	coll, file, _ := newIngestTable(t, ingestTestOptions())
	defer file.Close()
	defer coll.Close()
	_, err := coll.IngestSorted(&sliceIngestSource{rows: []ingestRow{
		{key: "b", value: `{"a":1}`}, {key: "a", value: `{"a":2}`},
	}})
	if !errors.Is(err, ErrIngestOrder) {
		t.Fatalf("err = %v", err)
	}
}

func TestIngestSortedRefusesIndexedTables(t *testing.T) {
	options := ingestTestOptions()
	options.Indexes = []store.IndexDefinition{{Name: "v", Paths: []string{"/v"}}}
	coll, file, _ := newIngestTable(t, options)
	defer file.Close()
	defer coll.Close()
	if coll.CanIngestSorted() {
		t.Fatal("indexed table accepted ingest")
	}
	if _, err := coll.IngestSorted(&sliceIngestSource{}); !errors.Is(err, ErrIngestUnsupported) {
		t.Fatalf("err = %v", err)
	}
}

// ingestCrashGroups is a crash workload: each group is one sorted run.
func ingestCrashGroups() ([][]ingestRow, []map[string]string) {
	r := rand.New(rand.NewSource(11))
	model := map[string]string{}
	var groups [][]ingestRow
	var states []map[string]string
	for g, shape := range []struct{ span, n, width, wide int }{
		{400, 120, 200, 0}, {400, 150, 300, 6}, {900, 200, 120, 0},
	} {
		_ = g
		rows := buildIngestRun(r, model, shape.span, shape.n, shape.width, shape.wide)
		groups = append(groups, rows)
	}
	_ = states
	return groups, nil
}

// TestIngestSortedCrashSweep crashes every device commit of redo-owned sorted
// ingest at every write point. Each reopen must hold the content after a
// whole prefix of the run, never a torn or mixed state, or fail closed.
func TestIngestSortedCrashSweep(t *testing.T) {
	defer func(a, b, c int) {
		ingestLeavesPerGeneration, ingestMoveLeavesPerGeneration, ingestTabletLeafLimit = a, b, c
	}(ingestLeavesPerGeneration, ingestMoveLeavesPerGeneration, ingestTabletLeafLimit)
	ingestLeavesPerGeneration, ingestMoveLeavesPerGeneration, ingestTabletLeafLimit = 2, 2, 4
	options := testFileStoreOptions()
	options.GroupLimit = 1
	options.CommitCoalesce = 0
	options.MaxRetiredExtents = 4096
	options.MaxSnapshotLeases = 64
	groups, _ := ingestCrashGroups()
	// Every row prefix of every group is a legal recovered state.
	var states []map[string]string
	covers := []int{0}
	cur := map[string]string{}
	states = append(states, cloneStringMap(cur))
	for _, g := range groups {
		for _, row := range g {
			if row.remove {
				delete(cur, row.key)
			} else {
				cur[row.key] = row.value
			}
			states = append(states, cloneStringMap(cur))
		}
		covers = append(covers, len(states)-1)
	}
	redoOwnedPrefixes.states, redoOwnedPrefixes.covers = states, covers
	fc := &faultController{}
	probe, _ := runIngestFaultWorkload(t, options, fc, storeio.FaultPlan{Phase: storeio.FaultNone}, groups)
	if probe.createErr != nil || probe.faulted {
		t.Fatalf("probe: create %v faulted %v", probe.createErr, probe.faulted)
	}
	for i, want := range probe.contents {
		if !maps2Equal(want, states[covers[i]]) {
			t.Fatalf("probe boundary %d does not match the model", i)
		}
	}
	boundaries := probe.boundaries
	tally := map[string]int{}
	points := 0
	for k, rec := range probe.records {
		if k < boundaries[0] {
			continue
		}
		type phase struct {
			phase storeio.FaultPhase
			index int
		}
		phases := []phase{
			{storeio.FaultAfterBarrier, 0}, {storeio.FaultAfterRootWrite, 0},
			{storeio.FaultAfterFinalSync, 0}, {storeio.FaultTornRoot, 0},
		}
		for i := range rec.DataPages {
			if i%3 == 0 || i == len(rec.DataPages)-1 {
				phases = append(phases, phase{storeio.FaultAfterDataWrite, i})
			}
		}
		if len(rec.DataPages) >= 2 {
			phases = append(phases, phase{storeio.FaultDropDataThenApply, 0})
		}
		for _, ph := range phases {
			plan := storeio.FaultPlan{Commit: k, Phase: ph.phase, DataIndex: ph.index}
			name := fmt.Sprintf("commit%d/phase%d/%d", k, ph.phase, ph.index)
			run, journal := runIngestFaultWorkload(t, options, fc, plan, groups)
			if !run.faulted {
				t.Errorf("%s: programmed crash never fired", name)
				continue
			}
			points++
			legal := redoOwnedLegalStates(k, boundaries, nil)
			tally[verifyJournalCrashImage(t, options, journalCrashImage{store: run.image, journal: journal}, legal, name)]++
		}
	}
	t.Logf("sorted ingest: %d device commits over %d runs; %d crash points, outcomes %v",
		len(probe.records), len(boundaries)-1, points, tally)
	if tally["recovered"] == 0 {
		t.Fatal("no crash point recovered; the sweep proves nothing")
	}
}

func runIngestFaultWorkload(t *testing.T, options Options, fc *faultController, plan storeio.FaultPlan, groups [][]ingestRow) (faultRunResult, []byte) {
	t.Helper()
	prev := storeCommitterFactory
	storeCommitterFactory = fc.factory()
	defer func() { storeCommitterFactory = prev }()
	fc.plan = plan
	fc.device = nil
	path := filepath.Join(t.TempDir(), "store")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	coll, createErr := Create(file, options)
	if createErr != nil {
		image, _ := os.ReadFile(path)
		faulted := fc.device != nil && fc.device.Faulted()
		_ = file.Close()
		return faultRunResult{image: image, faulted: faulted, createErr: createErr}, nil
	}
	dev := fc.device
	res := faultRunResult{}
	stop := func() (faultRunResult, []byte) {
		res.faulted = dev.Faulted()
		res.records = dev.Records()
		res.image, _ = os.ReadFile(path)
		journal, _ := os.ReadFile(path + ".rjournal")
		_ = file.Close()
		return res, journal
	}
	if err := coll.BeginRedoOwned(); err != nil {
		if dev.Faulted() {
			return stop()
		}
		t.Fatalf("BeginRedoOwned: %v", err)
	}
	res.boundaries = []int{dev.Commits()}
	res.contents = []map[string]string{snapshotTableContent(t, coll)}
	for _, rows := range groups {
		_, err := coll.IngestSorted(&sliceIngestSource{rows: rows})
		if dev.Faulted() {
			return stop()
		}
		if err != nil {
			t.Fatalf("ingest before any fault: %v", err)
		}
		if err := coll.CheckpointRedoOwned(); err != nil {
			if dev.Faulted() {
				return stop()
			}
			t.Fatalf("checkpoint: %v", err)
		}
		if dev.Faulted() {
			return stop()
		}
		res.boundaries = append(res.boundaries, dev.Commits())
		res.contents = append(res.contents, snapshotTableContent(t, coll))
	}
	res.faulted = dev.Faulted()
	res.records = dev.Records()
	res.image, _ = os.ReadFile(path)
	journal, _ := os.ReadFile(path + ".rjournal")
	_ = coll.Close()
	_ = file.Close()
	return res, journal
}
