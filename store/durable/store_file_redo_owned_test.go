package durable

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// redoOwnedOps is a workload whose groups each end in CheckpointRedoOwned.
// Wide values drive leaf splits inside the window.
func redoOwnedOps() [][]crashOp {
	var groups [][]crashOp
	n := 0
	for g := 0; g < 4; g++ {
		var group []crashOp
		for i := 0; i < 5; i++ {
			key := primarySplitCrashKey(n % 12)
			if n%7 == 6 {
				group = append(group, crashOp{fmt.Sprintf("del-%d", n), key, ""})
			} else {
				group = append(group, crashOp{fmt.Sprintf("put-%d", n), key, string(primarySplitCrashValue(n))})
			}
			n++
		}
		groups = append(groups, group)
	}
	return groups
}

// redoOwnedPrefixes holds, from the clean probe pass, the content after every
// mutation (index 0 is the window's opening state) and, per checkpoint
// boundary, how many mutations it covers.
var redoOwnedPrefixes struct {
	states []map[string]string
	covers []int
}

// runRedoOwnedFaultWorkload is runFaultWorkload for a redo-owned window:
// mutations publish without journal records. A checkpoint boundary is
// durable; between boundaries a pressure fold may make any whole prefix of the
// mutations durable, but never part of one and never a later one without the
// earlier ones.
func runRedoOwnedFaultWorkload(t *testing.T, options Options, fc *faultController, plan storeio.FaultPlan, groups [][]crashOp) (faultRunResult, []byte) {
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
	res := faultRunResult{
		boundaries: []int{dev.Commits()},
		contents:   []map[string]string{snapshotTableContent(t, coll)},
	}
	stop := func() (faultRunResult, []byte) {
		res.faulted = dev.Faulted()
		res.records = dev.Records()
		res.image, _ = os.ReadFile(path)
		journal, _ := os.ReadFile(path + ".rjournal")
		_ = file.Close() // a crash: the table is abandoned, never closed
		return res, journal
	}
	if err := coll.BeginRedoOwned(); err != nil {
		if dev.Faulted() {
			return stop()
		}
		t.Fatalf("BeginRedoOwned: %v", err)
	}
	res.boundaries[0] = dev.Commits()
	probe := plan.Phase == storeio.FaultNone
	if probe {
		redoOwnedPrefixes.states = []map[string]string{snapshotTableContent(t, coll)}
		redoOwnedPrefixes.covers = []int{0}
	}
	for _, group := range groups {
		for _, op := range group {
			var opErr error
			if op.value == "" {
				_, opErr = coll.Delete([]byte(op.key))
			} else {
				_, opErr = coll.Put([]byte(op.key), []byte(op.value))
			}
			if dev.Faulted() {
				return stop()
			}
			if opErr != nil {
				t.Fatalf("%s: unexpected error before any fault: %v", op.label, opErr)
			}
			if probe {
				redoOwnedPrefixes.states = append(redoOwnedPrefixes.states, snapshotTableContent(t, coll))
			}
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
		if probe {
			redoOwnedPrefixes.covers = append(redoOwnedPrefixes.covers, len(redoOwnedPrefixes.states)-1)
		}
	}
	res.faulted = dev.Faulted()
	res.records = dev.Records()
	res.image, _ = os.ReadFile(path)
	journal, _ := os.ReadFile(path + ".rjournal")
	_ = coll.Close()
	_ = file.Close()
	return res, journal
}

// TestRedoOwnedWindowCrashSweep crashes every device commit of a redo-owned
// window at every write point and checks that each reopen yields exactly the
// content of a CheckpointRedoOwned boundary, or fails closed: never a mixture
// of checkpointed and unflushed mutations, never a torn value.
func TestRedoOwnedWindowCrashSweep(t *testing.T) {
	options := testFileStoreOptions()
	options.GroupLimit = 1
	options.CommitCoalesce = 0
	groups := redoOwnedOps()
	fc := &faultController{}
	probe, _ := runRedoOwnedFaultWorkload(t, options, fc, storeio.FaultPlan{Phase: storeio.FaultNone}, groups)
	if probe.createErr != nil || probe.faulted {
		t.Fatalf("probe: create %v faulted %v", probe.createErr, probe.faulted)
	}
	boundaries, contents := probe.boundaries, probe.contents
	if total := boundaries[len(boundaries)-1]; total != len(probe.records) {
		t.Fatalf("boundary %d disagrees with %d recorded commits", total, len(probe.records))
	}
	tally := map[string]int{}
	points := 0
	for k, rec := range probe.records {
		if k < boundaries[0] {
			continue // Create and the window's opening fold
		}
		phases := []struct {
			phase storeio.FaultPhase
			index int
		}{
			{storeio.FaultAfterBarrier, 0}, {storeio.FaultAfterRootWrite, 0},
			{storeio.FaultAfterFinalSync, 0}, {storeio.FaultTornRoot, 0},
			{storeio.FaultENOSPCRoot, 0},
		}
		for i := range rec.DataPages {
			phases = append(phases, struct {
				phase storeio.FaultPhase
				index int
			}{storeio.FaultAfterDataWrite, i})
		}
		if len(rec.DataPages) >= 2 {
			phases = append(phases, struct {
				phase storeio.FaultPhase
				index int
			}{storeio.FaultDropDataThenApply, 0})
		}
		for _, ph := range phases {
			plan := storeio.FaultPlan{Commit: k, Phase: ph.phase, DataIndex: ph.index}
			name := fmt.Sprintf("commit%d/phase%d/%d", k, ph.phase, ph.index)
			run, journal := runRedoOwnedFaultWorkload(t, options, fc, plan, groups)
			if !run.faulted {
				t.Errorf("%s: programmed crash never fired", name)
				continue
			}
			points++
			legal := redoOwnedLegalStates(k, boundaries, contents)
			tally[verifyJournalCrashImage(t, options, journalCrashImage{store: run.image, journal: journal}, legal, name)]++
		}
	}
	t.Logf("redo-owned window: %d device commits over %d checkpoints; %d crash points, outcomes %v",
		len(probe.records), len(boundaries)-1, points, tally)
	if tally["recovered"] == 0 {
		t.Fatal("no crash point recovered; the sweep proves nothing")
	}
}

// redoOwnedLegalStates returns the states a crash inside commit may recover
// to: every mutation prefix from the checkpoint boundary before commit's
// checkpoint through the boundary after it.
func redoOwnedLegalStates(commit int, boundaries []int, _ []map[string]string) []map[string]string {
	p := redoOwnedPrefixes
	for j := 0; j+1 < len(boundaries); j++ {
		if commit >= boundaries[j] && commit < boundaries[j+1] {
			return p.states[p.covers[j] : p.covers[j+1]+1]
		}
	}
	return p.states[len(p.states)-1:]
}

// TestRedoOwnedWindowSkipsJournalSyncs checks the window's cost model: no
// journal sync per mutation, and every checkpointed mutation durable.
func TestRedoOwnedWindowSkipsJournalSyncs(t *testing.T) {
	options := testFileStoreOptions()
	path := filepath.Join(t.TempDir(), "store")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	coll, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	if err := coll.BeginRedoOwned(); err != nil {
		t.Fatal(err)
	}
	if !coll.RedoOwned() {
		t.Fatal("window not open")
	}
	if err := coll.DeferSyncs(); !errors.Is(err, ErrRedoOwnedConflict) {
		t.Fatalf("DeferSyncs inside a window = %v", err)
	}
	before := coll.Stats().JournalStrictSyncs
	for i := 0; i < 200; i++ {
		if _, err := coll.Put([]byte(fmt.Sprintf("k%04d", i)), []byte(fmt.Sprintf(`{"i":%d}`, i))); err != nil {
			t.Fatal(err)
		}
	}
	if got := coll.Stats().JournalStrictSyncs - before; got != 0 {
		t.Fatalf("%d journal syncs inside the window, want 0", got)
	}
	if err := coll.EndRedoOwned(); err != nil {
		t.Fatal(err)
	}
	if _, err := coll.Put([]byte("after"), []byte(`{"after":true}`)); err != nil {
		t.Fatal(err)
	}
	if coll.Stats().JournalStrictSyncs == before {
		t.Fatal("journal syncs did not resume after the window")
	}
	if err := coll.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got := len(snapshotTableContent(t, reopened)); got != 201 {
		t.Fatalf("rows after reopen = %d, want 201", got)
	}
}
