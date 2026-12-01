package raftmember

import (
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/replication"
)

// TestPipelinedWALAdmissionCountsInFlightAppends holds one captured append in
// the worker, before its record reaches the WAL, while the store has headroom
// for exactly that record. Its reservation must keep a second Ready from being
// captured: admitted against the stale durable cut, that Ready would overrun
// the record bound in PersistGroup, a terminal failure.
func TestPipelinedWALAdmissionCountsInFlightAppends(t *testing.T) {
	options := testWALOptions()
	options.MaxRecords = 16
	// Entry and live-byte headroom stay above the record bound, so the exact
	// record count is what the last credit protects.
	options.MaxFileBytes = 384 << 20
	options.MaxLiveBytes = 3 * raftstore.MinimumReadyLiveBytes
	options.MaxEntries = 4 * raftstore.MaxReadyEntries
	fixture := newRuntimeFixtureWithPipeline(t, 241, nil, options, true)
	owner := fixture.runtime
	var workspace ReadyWorkspace
	send := func(OutboundMessage) error { return nil }
	settled := func() bool {
		ready, err := owner.node.HasReady()
		return err == nil && !ready && owner.pipelined.quiescent() &&
			owner.node.Phase() == raftmodel.PhaseIdle
	}
	drain := func() {
		t.Helper()
		deadline := time.Now().Add(testAsyncDeadline)
		for !settled() {
			if time.Now().After(deadline) {
				t.Fatalf("pipelined drain stalled: pipeline=%s", owner.pipelined)
			}
			result, err := owner.DriveReady(&workspace, send, settleTestApplied)
			if err != nil && (!errors.Is(err, raftstore.ErrFull) || owner.pipelined.quiescent()) {
				t.Fatalf("pipelined drain: %v", err)
			}
			if !result.Progressed() {
				time.Sleep(100 * time.Microsecond)
			}
		}
	}
	drain()
	if err := owner.Campaign(); err != nil {
		t.Fatal(err)
	}
	drain()
	open := testApplySessionOpen(fixture.base)
	if err := owner.Propose(open); err != nil {
		t.Fatal(err)
	}
	drain()
	lookup, err := fixture.apply.LookupCompletion(open)
	if err != nil {
		t.Fatal(err)
	}
	completion, err := replication.OpenCompletion(lookup.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	key, document := generationDriverMutation(t, 2)
	command := testApplyCommand(fixture.base, completion.ClientEpoch, 2, key, document)
	// Spend whole settled proposals until the record bound leaves room for
	// exactly one more Ready record.
	for i := 0; ; i++ {
		count, err := fixture.wal.ReserveReadyCount(2)
		if err != nil || i == 50 {
			t.Fatalf("fill WAL: i=%d count=%d err=%v", i, count, err)
		}
		if count == 1 {
			break
		}
		if err := owner.Propose(command); err != nil {
			t.Fatal(err)
		}
		drain()
	}

	release := make(chan struct{})
	held := make(chan struct{}, 1)
	hold := func() {
		select {
		case held <- struct{}{}:
		default:
		}
		<-release
	}
	owner.pipelined.beforePersist.Store(&hold)
	released := false
	releaseWorker := func() {
		if !released {
			released = true
			owner.pipelined.beforePersist.Store(nil)
			close(release)
		}
	}
	t.Cleanup(releaseWorker)

	if err := owner.Propose(command); err != nil {
		t.Fatal(err)
	}
	result, err := owner.DriveReady(&workspace, send, settleTestApplied)
	if err != nil || result.Kind != DriveCaptured || owner.pipelined.appendOutstanding != 1 {
		t.Fatalf("capture first Ready: result=%+v err=%v pipeline=%s", result, err, owner.pipelined)
	}
	<-held
	// The captured append holds the last record of headroom but has not
	// reached the store. Its reservation already counts against admission.
	if _, err := owner.DriveReady(&workspace, send, settleTestApplied); !errors.Is(err, raftstore.ErrFull) {
		t.Fatalf("idle turn with in-flight append: err=%v pipeline=%s", err, owner.pipelined)
	}
	if err := owner.Propose(command); err != nil {
		t.Fatal(err)
	}
	if _, err := owner.DriveReady(&workspace, send, settleTestApplied); !errors.Is(err, raftstore.ErrFull) ||
		owner.pipelined.appendOutstanding != 1 {
		t.Fatalf("second Ready captured over in-flight headroom: err=%v pipeline=%s", err, owner.pipelined)
	}
	if ready, err := owner.node.HasReady(); err != nil || !ready {
		t.Fatalf("second proposal Ready should stay uncaptured: ready=%t err=%v", ready, err)
	}
	releaseWorker()
	deadline := time.Now().Add(testAsyncDeadline)
	for !owner.pipelined.quiescent() {
		if time.Now().After(deadline) {
			t.Fatalf("in-flight append did not settle: pipeline=%s", owner.pipelined)
		}
		result, err := owner.DriveReady(&workspace, send, settleTestApplied)
		if err != nil && !errors.Is(err, raftstore.ErrFull) {
			t.Fatalf("settle in-flight append: %v", err)
		}
		if !result.Progressed() {
			time.Sleep(100 * time.Microsecond)
		}
	}
	if failure := owner.Failure(); failure != nil {
		t.Fatalf("runtime failed at WAL pressure: %v", failure)
	}
	if inFlight := fixture.wal.InFlightReadyReservations(); inFlight != (raftstore.ReadyReservation{}) {
		t.Fatalf("settled pipeline kept reservations: %+v", inFlight)
	}
	// Maintenance reclaims the WAL and the held-back Ready then commits.
	if err := owner.ConfigureWALGeneration(WALGenerationDriverOptions{IntervalTicks: 12000, Key: fixture.walKey}); err != nil {
		t.Fatal(err)
	}
	drain()
	if failure := owner.Failure(); failure != nil {
		t.Fatalf("runtime failed after maintenance: %v", failure)
	}
}

// TestPipelinedWALReservationReleasedWhenWorkerStops closes a Runtime whose
// captured append completed in the worker but was never consumed by the owner.
// Stopping the worker must return that reservation to the store.
func TestPipelinedWALReservationReleasedWhenWorkerStops(t *testing.T) {
	options := testWALOptions()
	options.MaxFileBytes = 384 << 20
	options.MaxLiveBytes = 3 * raftstore.MinimumReadyLiveBytes
	options.MaxEntries = 4 * raftstore.MaxReadyEntries
	fixture := newRuntimeFixtureWithPipeline(t, 239, nil, options, true)
	owner := fixture.runtime
	var workspace ReadyWorkspace
	send := func(OutboundMessage) error { return nil }
	settle := func() {
		t.Helper()
		deadline := time.Now().Add(testAsyncDeadline)
		for !owner.walGenerationQuiescent() {
			if time.Now().After(deadline) {
				t.Fatalf("pipeline did not settle: %s", owner.pipelined)
			}
			if _, err := owner.DriveReady(&workspace, send, settleTestApplied); err != nil {
				t.Fatal(err)
			}
		}
	}
	settle()
	if err := owner.Campaign(); err != nil {
		t.Fatal(err)
	}
	settle()
	if err := owner.Propose(testApplySessionOpen(fixture.base)); err != nil {
		t.Fatal(err)
	}
	persisted := make(chan struct{})
	result, err := owner.DriveReady(&workspace, send, settleTestApplied)
	if err != nil || result.Kind != DriveCaptured || owner.pipelined.appendOutstanding != 1 {
		t.Fatalf("capture proposal Ready: result=%+v err=%v pipeline=%s", result, err, owner.pipelined)
	}
	if fixture.wal.InFlightReadyReservations() == (raftstore.ReadyReservation{}) {
		t.Fatal("captured append holds no reservation")
	}
	go func() {
		for owner.pipelined.appendDone.len() == 0 {
			time.Sleep(50 * time.Microsecond)
		}
		close(persisted)
	}()
	<-persisted
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	if inFlight := fixture.wal.InFlightReadyReservations(); inFlight != (raftstore.ReadyReservation{}) {
		t.Fatalf("stopped worker leaked reservations: %+v", inFlight)
	}
}
