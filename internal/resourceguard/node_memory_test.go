package resourceguard

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/nodemem"
)

// TestGuardSampleShedsThroughLedger proves the shedding loop end to end
// without a timer: statement growth on the ledger's slow path drives the
// guard's sample, and the sample that crosses the watermark sheds the
// largest statement.
func TestGuardSampleShedsThroughLedger(t *testing.T) {
	const bound = uint64(100 << 20)
	ledger := nodemem.NewLedger(nodemem.PlanFor(bound))
	var memory atomic.Uint64
	var samples atomic.Uint64
	var clock atomic.Int64
	memory.Store(bound / 2)
	guard := New(Options{
		MaxMemoryBytes: bound,
		SampleInterval: time.Second,
		now:            clock.Load,
		Ledger:         ledger,
		sampleMemory: func() uint64 {
			samples.Add(1)
			return memory.Load()
		},
	})
	ledger.SetSampler(guard.MaybeRefresh)
	if guard.NodeLedger() != ledger {
		t.Fatal("guard lost its ledger")
	}

	var large, small nodemem.Reservation
	var largeMark, smallMark atomic.Int64
	large.Begin(ledger)
	small.Begin(ledger)
	clock.Add(int64(time.Second))
	before := samples.Load()
	if err := large.Raise(&largeMark, 20<<20); err != nil {
		t.Fatal(err)
	}
	if samples.Load() == before {
		t.Fatal("reservation growth did not drive a memory sample")
	}
	if err := small.Raise(&smallMark, 64<<10); err != nil {
		t.Fatal(err)
	}
	if large.Shed() || small.Shed() {
		t.Fatal("shed below the watermark")
	}
	// The next growth samples memory above the watermark and sheds the
	// largest statement; the growing small statement survives.
	memory.Store(bound + 1)
	clock.Add(int64(time.Second))
	if err := small.Raise(&smallMark, 128<<10); err != nil {
		t.Fatal(err)
	}
	if !large.Shed() || small.Shed() {
		t.Fatalf("after trip: large shed=%v small shed=%v", large.Shed(), small.Shed())
	}
	if snapshot := guard.Snapshot(); !snapshot.MemoryTripped {
		t.Fatal("admission did not trip with shedding")
	}
	large.Release()
	small.Release()
	if used := ledger.Query.Used(); used != 0 {
		t.Fatalf("query share leaked %d bytes", used)
	}
}

func TestStartNodeWithoutBoundInstallsNothing(t *testing.T) {
	defer nodemem.Install(nil)
	nodemem.Install(nil)
	if guard := StartNode(MemoryPlan{}, Options{}); guard != nil {
		t.Fatalf("no watermark built guard %v", guard)
	}
	if nodemem.Installed() != nil {
		t.Fatal("no bound installed a ledger")
	}
	plan := planProcessMemory(1<<30, true, 0, true)
	guard := StartNode(plan, Options{sampleMemory: func() uint64 { return 0 }})
	if guard == nil || nodemem.Installed() == nil || guard.NodeLedger() != nodemem.Installed() {
		t.Fatal("a finite plan did not install the node ledger")
	}
	if got := nodemem.Installed().Plan(); got != plan.Node {
		t.Fatalf("installed plan %+v, want %+v", got, plan.Node)
	}
}
