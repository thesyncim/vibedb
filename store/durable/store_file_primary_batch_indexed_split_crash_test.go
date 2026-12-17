package durable

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// indexedSplitCrashLane is one durability lane of the batch-split crash sweep.
type indexedSplitCrashLane struct {
	name    string
	options func() Options
	// durableAck reports that an acknowledged Update is durable before it
	// returns, so a crash inside the splitting batch may recover only the
	// state just before or just after that batch. Without it, the buffered
	// lane's volatile acknowledgements may also recover any earlier prefix.
	durableAck bool
}

func indexedSplitCrashLanes() []indexedSplitCrashLane {
	base := func() Options {
		options := indexedSplitOptions(indexedSplitKinds[0])
		// One generation per device commit and no coalescing, so the Nth commit
		// is the same logical write on every pass.
		options.GroupLimit = 1
		options.CommitCoalesce = 0
		return options
	}
	return []indexedSplitCrashLane{
		{
			name: "sync-journal", durableAck: true,
			options: func() Options {
				options := base()
				options.Durability = DurabilitySync
				options.CheckpointStrength = CheckpointPowerSafe
				return options
			},
		},
		{
			name: "buffered-journal", durableAck: true,
			options: func() Options {
				options := base()
				options.RecoveryJournal = true
				return options
			},
		},
		{name: "buffered-volatile", options: base},
	}
}

// indexedSplitCrashOps is the deterministic workload: seed batches above the
// insert-overlay bound fill one leaf to just under its 256 stable slots, then
// two-row batches publish through the row overlay until one of them needs the
// split. Random keys spread the overlay rows across the leaf.
func indexedSplitCrashOps() (seed, small [][]int) {
	ids := indexedSplitIDs("random", 280, 700, 5)
	for start := 0; start < 248; start += 62 {
		seed = append(seed, ids[start:start+62])
	}
	for start := 248; start < len(ids); start += 2 {
		small = append(small, ids[start:start+2])
	}
	return seed, small
}

// indexedSplitCrashState is one content a crash image may legally recover.
type indexedSplitCrashState struct {
	name    string
	content map[string]string
}

type indexedSplitCrashPass struct {
	// boundaries[i] is the device-commit count before small op i; contents[i]
	// the reference content at that point, built from the workload rather than
	// from a snapshot, which would fold the overlay under test.
	boundaries []int
	contents   []map[string]string
	splits     []uint64
	pending    []bool
	records    []storeio.FaultCommitRecord
	image      journalCrashImage
	faulted    bool
}

// runIndexedSplitCrashPass runs the seed and up to ops small batches with plan
// installed and captures the store and journal at the induced crash.
func runIndexedSplitCrashPass(
	t *testing.T, options Options, fc *faultController,
	plan storeio.FaultPlan, ops int,
) indexedSplitCrashPass {
	t.Helper()
	prev := storeCommitterFactory
	storeCommitterFactory = fc.factory()
	defer func() { storeCommitterFactory = prev }()
	fc.plan = plan
	fc.device = nil

	path := filepath.Join(t.TempDir(), "indexed-split-crash.vibe")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	collection, err := Create(file, options)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	defer collection.Close()
	device := fc.device
	if device == nil {
		t.Fatal("fault device was not installed by the committer factory")
	}

	seed, small := indexedSplitCrashOps()
	ref := make(map[string]string)
	for at, ids := range seed {
		if err := putIndexedSplitBatch(collection, ids, ref); err != nil {
			t.Fatalf("seed batch %d: %v", at, err)
		}
	}
	if err := flushPhysicalForTest(collection); err != nil {
		t.Fatalf("seed flush: %v", err)
	}
	if device.Faulted() {
		t.Fatalf("plan %+v faulted inside the seed", plan)
	}

	pass := indexedSplitCrashPass{}
	record := func() {
		content := make(map[string]string, len(ref))
		for key, value := range ref {
			content[key] = value
		}
		pass.boundaries = append(pass.boundaries, device.Commits())
		pass.contents = append(pass.contents, content)
		pass.splits = append(pass.splits, collection.Stats().PrimaryLeafSplits)
		pass.pending = append(
			pass.pending, collection.primaryUnifiedOverlay.hasPending(),
		)
	}
	record()
	for at := 0; at < ops && at < len(small); at++ {
		opErr := putIndexedSplitBatch(collection, small[at], ref)
		if device.Faulted() {
			break
		}
		if opErr != nil {
			t.Fatalf("small batch %d: unexpected error before any fault: %v", at, opErr)
		}
		record()
	}
	pass.faulted = device.Faulted()
	pass.records = device.Records()
	// Capture before Close: a clean close would checkpoint past the crash.
	pass.image.store, err = os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if journal, journalErr := os.ReadFile(path + ".rjournal"); journalErr == nil {
		pass.image.journal = journal
	}
	return pass
}

// verifyIndexedSplitCrashImage reopens one crash image and returns the name of
// the legal state it recovered. A reopen that succeeds must hold one of the
// legal contents, answer every exact term from exactly the recovered rows, fold
// to the index a from-scratch rebuild produces, accept a further batch, and
// leave a file the offline walker accepts.
func verifyIndexedSplitCrashImage(
	t *testing.T, options Options, image journalCrashImage,
	legal []indexedSplitCrashState, label string,
) string {
	t.Helper()
	kind := indexedSplitKinds[0]
	path := filepath.Join(t.TempDir(), "recovered.vibe")
	if err := os.WriteFile(path, image.store, 0o600); err != nil {
		t.Fatal(err)
	}
	if image.journal != nil {
		if err := os.WriteFile(path+".rjournal", image.journal, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	file, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	// The image as written, before Open replays or folds anything: its
	// selected root must already pair an index with exactly its rows.
	if report, verifyErr := Verify(file); verifyErr != nil {
		t.Fatalf("%s: verify crash image: %v", label, verifyErr)
	} else if !report.OK() || report.IndexCheck != "checked" {
		t.Fatalf("%s: crash image index check %q findings: %+v",
			label, report.IndexCheck, report.Findings)
	}
	collection, err := Open(file, options)
	if err != nil {
		return "fail-closed"
	}
	closed := false
	defer func() {
		if !closed {
			_ = collection.Close()
		}
	}()
	content := snapshotTableContent(t, collection)
	outcome := ""
	for _, state := range legal {
		if mapsEqual(content, state.content) {
			outcome = state.name
			break
		}
	}
	if outcome == "" {
		t.Fatalf("%s: recovered %d rows, not a legal state of the workload",
			label, len(content))
	}
	assertIndexedSplitExact(t, collection, content, false, label)
	if err := flushPhysicalForTest(collection); err != nil {
		t.Fatalf("%s: physical flush: %v", label, err)
	}
	assertFoldMatchesRebuild(t, collection, label)

	// The recovered store keeps accepting the batch path, including whatever
	// split the crash interrupted.
	next := []int{701, 702, 703, 704}
	if err := putIndexedSplitBatch(collection, next, content); err != nil {
		t.Fatalf("%s: Update after recovery: %v", label, err)
	}
	closed = true
	assertIndexedSplitDurable(t, collection, file, options, kind, content)
	return outcome
}

// TestPrimaryBatchIndexedSplitCrashSweep crashes the batch that splits a full
// exact-indexed leaf at every write point of every device commit it issues:
// synchronous splits absorb the overlay into one structural publication.
// Buffered splits checkpoint the overlay separately. Each induced image must
// reopen to the state before or after that batch with an index consistent with
// its rows.
//
// The sampled form runs every lane, every commit and every phase, and crashes
// after the first and the last data page of each commit instead of after each.
func TestPrimaryBatchIndexedSplitCrashSweep(t *testing.T) {
	phases := []storeio.FaultPhase{
		storeio.FaultAfterDataWrite,
		storeio.FaultAfterBarrier,
		storeio.FaultAfterRootWrite,
		storeio.FaultAfterFinalSync,
		storeio.FaultTornRoot,
	}
	_, small := indexedSplitCrashOps()
	for _, lane := range indexedSplitCrashLanes() {
		t.Run(lane.name, func(t *testing.T) {
			options := lane.options()
			fc := &faultController{}
			probe := runIndexedSplitCrashPass(
				t, options, fc, storeio.FaultPlan{Phase: storeio.FaultNone}, len(small),
			)
			if probe.faulted {
				t.Fatal("clean probe pass faulted")
			}
			splitOp := -1
			for at := 1; at < len(probe.splits); at++ {
				if probe.splits[at] > probe.splits[at-1] {
					splitOp = at - 1
					break
				}
			}
			if splitOp < 0 {
				t.Fatalf("no leaf split across %d small batches", len(small))
			}
			if !probe.pending[splitOp] {
				t.Fatalf("small batch %d split with no pending row overlay", splitOp)
			}
			lo, hi := probe.boundaries[splitOp], probe.boundaries[splitOp+1]
			if options.Durability == DurabilitySync {
				if hi-lo != 1 {
					t.Fatalf("synchronous split issued %d device commits, want one", hi-lo)
				}
			} else if hi-lo < 2 {
				t.Fatalf("buffered split issued %d device commits, want separate fold and split", hi-lo)
			}
			legal := []indexedSplitCrashState{
				{name: "pre-batch", content: probe.contents[splitOp]},
				{name: "post-batch", content: probe.contents[splitOp+1]},
			}
			if !lane.durableAck {
				// Nothing between the seed flush and the splitting batch reached
				// the device, so the only earlier durable state is the seed.
				legal = append(legal, indexedSplitCrashState{
					name: "last-flush", content: probe.contents[0],
				})
			}

			tally := map[string]int{}
			for commit := lo; commit < hi; commit++ {
				for _, phase := range phases {
					dataPages := 1
					if phase == storeio.FaultAfterDataWrite && commit < len(probe.records) {
						// Crash after each individual data page of this commit.
						dataPages = max(1, len(probe.records[commit].DataPages))
					}
					for dataIndex := 0; dataIndex < dataPages; dataIndex++ {
						if indexedSplitSampled() && dataIndex != 0 && dataIndex != dataPages-1 {
							// A crash after any data page but before the barrier
							// leaves the same class of image: the old root, with
							// some unreferenced new pages. The sampled sweep keeps
							// the first and the last page of each commit.
							continue
						}
						plan := storeio.FaultPlan{
							Commit: commit, Phase: phase, DataIndex: dataIndex,
						}
						pass := runIndexedSplitCrashPass(
							t, options, fc, plan, splitOp+1,
						)
						if !pass.faulted {
							continue
						}
						label := fmt.Sprintf(
							"commit=%d phase=%d data=%d", commit, phase, dataIndex,
						)
						tally[verifyIndexedSplitCrashImage(
							t, options, pass.image, legal, label,
						)]++
					}
				}
			}
			if len(tally) == 0 {
				t.Fatal("no crash point was exercised in the split window")
			}
			if tally["fail-closed"] != 0 {
				t.Fatalf("crash points failed to reopen: %v", tally)
			}
			t.Logf("split at small batch %d, device commits [%d,%d): outcomes %v",
				splitOp, lo, hi, tally)
		})
	}
}
