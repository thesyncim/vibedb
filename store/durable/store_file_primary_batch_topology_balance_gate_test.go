package durable

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// TestRandomKeyBatchIngestSplitAndSyncBound is the counter gate for random-key
// batch ingest past leaf capacity. It counts splits and durable syncs, never
// wall-clock time.
//
// Arithmetic. Let R be the live rows of the single leaf just before the first
// split: the compact leaf capacity for this row shape (about 1,200 ledger rows
// in a 64 KiB extent). A balanced split leaves each output range about R/2
// rows, so a leaf splits again only after absorbing about R/2 new rows. Over F
// fresh rows the run therefore performs at most about 2F/R splits plus the
// first one; the gate allows 3F/R + 2 for the gap between the planner's
// encoded size and the cut weights. Each split costs at most 8 durable syncs:
// two device commits (a data barrier and a root sync each), two journal header
// rebases, one member journal sync, and, in a group, one certificate sync.
// Outside splits, the update lane (buffered-visible with a recovery journal)
// acknowledges each operation with one journal sync, and the group lane
// (buffered group journal writes) syncs only at its periodic certificate,
// every 128 updates by default, at most two syncs per period. With maximal-prefix cuts the same run split on
// roughly every second operation once the first leaf filled.
func TestRandomKeyBatchIngestSplitAndSyncBound(t *testing.T) {
	const ops = 1600
	for _, v := range []randomIngestVariant{
		{shape: randomIngestLedger, lane: randomIngestUpdate, durability: DurabilityBufferedVisible},
		{shape: randomIngestLedger, lane: randomIngestGroup, durability: DurabilitySync},
	} {
		t.Run(v.String(), func(t *testing.T) {
			h := newRandomIngestHarness(t, t.TempDir(), v, 3)
			base := h.counters()
			capacity := uint64(0)
			for op := range ops {
				rows := h.coll.Len()
				before := h.coll.Stats().PrimaryLeafSplits
				if err := h.op(); err != nil {
					t.Fatalf("op %d: %v", op, err)
				}
				if capacity == 0 && h.coll.Stats().PrimaryLeafSplits != before {
					capacity = rows
				}
			}
			if capacity == 0 {
				t.Fatalf("%d ops never filled a leaf", ops)
			}
			d := h.counters().sub(base)
			fresh := uint64(ops * (randomIngestRowsPerOp - 1))
			splitBound := 3*fresh/capacity + 2
			syncBound := 8*splitBound + 2*(ops/128+1)
			if v.lane == randomIngestUpdate {
				syncBound += ops
			}
			t.Logf("capacity %d rows, %d fresh rows: splits %d (bound %d), syncs %d (bound %d), %d leaves",
				capacity, fresh, d.splits, splitBound, d.syncs(), syncBound,
				h.coll.primaryRouter.Load().Len())
			if d.splits > splitBound {
				t.Fatalf("splits = %d over %d ops, bound %d", d.splits, ops, splitBound)
			}
			if d.syncs() > syncBound {
				t.Fatalf("durable syncs = %d over %d ops, bound %d", d.syncs(), ops, syncBound)
			}
		})
	}
}

// TestPrimaryBatchTopologyAscendingIngestKeepsDensity pins that time-ordered
// batch ingest never takes the balanced path: every split is append-shaped,
// so every leaf but the open tail stays at its canonical maximal fill.
func TestPrimaryBatchTopologyAscendingIngestKeepsDensity(t *testing.T) {
	v := randomIngestVariant{
		shape: randomIngestLedger, lane: randomIngestUpdate,
		durability: DurabilityBufferedVisible, order: randomIngestAscending,
	}
	h := newRandomIngestHarness(t, t.TempDir(), v, 5)
	h.reference = map[string][]byte{}
	for op := range 1500 {
		if err := h.op(); err != nil {
			t.Fatalf("op %d: %v", op, err)
		}
	}
	if h.coll.Stats().PrimaryLeafSplits == 0 {
		t.Fatal("ascending ingest never split")
	}
	if got := h.coll.primaryBalancedTopologyCuts.Load(); got != 0 {
		t.Fatalf("ascending ingest took %d balanced cuts", got)
	}
	leaves := h.coll.primaryRouter.Load().Len()
	minRows, median, maxRows, nearMax := h.leafRows(t)
	t.Logf("%d leaves: rows min %d median %d max %d, %d near max",
		leaves, minRows, median, maxRows, nearMax)
	// The leaf holding the fixed "state" row and the open tail leaf are the
	// only leaves allowed below canonical density.
	if nearMax < leaves-2 {
		t.Fatalf("%d of %d leaves near the %d-row maximum", nearMax, leaves, maxRows)
	}
}

// TestPrimaryBatchTopologyBalancedSplitCrashSweep crashes a journal-backed
// synchronous store at every write point of every device commit issued while
// a random-key batch splits a capped leaf with balanced cuts. Each crash image
// is captured together with its .rjournal and must recover (never fail
// closed) to exactly the pre-batch or post-batch content, and Verify clean;
// at least one image must recover the published split topology.
func TestPrimaryBatchTopologyBalancedSplitCrashSweep(t *testing.T) {
	options := syncPrimaryJournalTestOptions()
	const rowsPerOp, maxOps = 3, 60
	keys := make([][]byte, rowsPerOp*maxOps)
	values := make([][]byte, rowsPerOp*maxOps)
	for i := range keys {
		keys[i] = fmt.Appendf(nil, "%016x", uint64(i+1)*0x9e3779b97f4a7c15)
		values[i] = primarySplitCrashValue(i)
	}

	type pass struct {
		boundaries []int
		contents   []map[string]string
		balanced   []uint64
		leaves     []int
		store      []byte
		journal    []byte
		faulted    bool
		// acked is set when the last batch was accepted before the fault.
		acked bool
	}
	run := func(plan storeio.FaultPlan, ops int) pass {
		t.Helper()
		fc := &faultController{plan: plan}
		prev := storeCommitterFactory
		storeCommitterFactory = fc.factory()
		defer func() { storeCommitterFactory = prev }()
		path := filepath.Join(t.TempDir(), "store.vibe")
		file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		coll, err := Create(file, options)
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		dev := fc.device
		if dev == nil {
			t.Fatal("fault device was not installed")
		}
		var p pass
		p.boundaries = []int{dev.Commits()}
		p.contents = []map[string]string{snapshotTableContent(t, coll)}
		p.balanced = []uint64{coll.primaryBalancedTopologyCuts.Load()}
		p.leaves = []int{coll.primaryRouter.Load().Len()}
		for op := range ops {
			err := coll.Update(func(batch *WriteBatch) error {
				for row := op * rowsPerOp; row < (op+1)*rowsPerOp; row++ {
					if err := batch.Put(keys[row], values[row]); err != nil {
						return err
					}
				}
				return nil
			})
			// The rows wait in memory once they are in the journal. The flush
			// splits their leaf.
			p.acked = err == nil
			if err == nil {
				err = coll.Flush()
			}
			if dev.Faulted() {
				break
			}
			if err != nil {
				t.Fatalf("op %d before any fault: %v", op, err)
			}
			p.boundaries = append(p.boundaries, dev.Commits())
			p.contents = append(p.contents, snapshotTableContent(t, coll))
			p.balanced = append(p.balanced, coll.primaryBalancedTopologyCuts.Load())
			p.leaves = append(p.leaves, coll.primaryRouter.Load().Len())
		}
		p.faulted = dev.Faulted()
		p.store, _ = os.ReadFile(path)
		p.journal, _ = os.ReadFile(path + ".rjournal")
		_ = coll.Close()
		return p
	}

	probe := run(storeio.FaultPlan{Phase: storeio.FaultNone}, maxOps)
	splitOp := -1
	for op := 1; op < len(probe.balanced); op++ {
		if probe.balanced[op] > probe.balanced[op-1] {
			splitOp = op - 1
			break
		}
	}
	if splitOp < 0 {
		t.Fatalf("no balanced batch split across %d ops", maxOps)
	}
	lo, hi := probe.boundaries[splitOp], probe.boundaries[splitOp+1]
	if hi <= lo {
		t.Fatalf("balanced split op %d issued no device commit", splitOp)
	}
	pre, post := probe.contents[splitOp], probe.contents[splitOp+1]
	preLeaves := probe.leaves[splitOp]
	t.Logf("balanced split on op %d: device commits [%d,%d), pre %d rows in %d leaves, "+
		"post %d rows in %d leaves", splitOp, lo, hi, len(pre), preLeaves,
		len(post), probe.leaves[splitOp+1])

	phases := []storeio.FaultPhase{
		storeio.FaultAfterDataWrite, storeio.FaultAfterBarrier,
		storeio.FaultAfterRootWrite, storeio.FaultAfterFinalSync,
		storeio.FaultTornRoot,
	}
	tally := map[string]int{}
	for commit := lo; commit < hi; commit++ {
		for _, phase := range phases {
			p := run(storeio.FaultPlan{Commit: commit, Phase: phase}, splitOp+1)
			if !p.faulted {
				continue
			}
			label := fmt.Sprintf("commit=%d phase=%d", commit, phase)
			path := filepath.Join(t.TempDir(), "crash.vibe")
			if err := os.WriteFile(path, p.store, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path+".rjournal", p.journal, 0o600); err != nil {
				t.Fatal(err)
			}
			file, err := os.OpenFile(path, os.O_RDWR, 0o600)
			if err != nil {
				t.Fatal(err)
			}
			coll, err := Open(file, options)
			if err != nil {
				_ = file.Close()
				t.Fatalf("%s: crash image failed closed: %v", label, err)
			}
			got := snapshotTableContent(t, coll)
			// The split itself is content-equivalent, so its published
			// topology shows only in the recovered leaf count.
			topology := "unsplit"
			if coll.primaryRouter.Load().Len() > preLeaves {
				topology = "split"
			}
			outcome := ""
			switch {
			case mapsEqual(got, pre):
				if p.acked {
					t.Fatalf("%s: lost an accepted batch", label)
				}
				outcome = "pre-batch/" + topology
			case mapsEqual(got, post):
				outcome = "post-batch/" + topology
			default:
				t.Fatalf("%s: recovered %d rows, neither pre (%d) nor post (%d)",
					label, len(got), len(pre), len(post))
			}
			if err := coll.Close(); err != nil {
				t.Fatalf("%s: close: %v", label, err)
			}
			report, err := Verify(file)
			_ = file.Close()
			if err != nil || !report.OK() {
				t.Fatalf("%s: Verify err %v findings %v", label, err, report.Findings)
			}
			tally[outcome]++
		}
	}
	if len(tally) == 0 {
		t.Fatal("no crash point fired inside the balanced split")
	}
	if tally["pre-batch/split"]+tally["post-batch/split"] == 0 {
		t.Fatalf("no crash image recovered the balanced split topology: %v", tally)
	}
	t.Logf("balanced split crash sweep outcomes: %v", tally)
}
