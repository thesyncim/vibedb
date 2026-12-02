package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

// coarseRecoveryRequests adapts the fault harness's DurableRequestExecutor to
// the driver. The coarse lane has no execution pin and no planning expiry.
type coarseRecoveryRequests struct {
	executor *DurableRequestExecutor
	base     *durableFaultMemoryLedger
	topology *DurableRequestLedgerTopologyHolder
	mu       sync.Mutex
	outcomes []DurableRequestOutcome
}

func (requests *coarseRecoveryRequests) Replay(ctx context.Context, key DurableRequestLedgerKey) (DurableRequestOutcome, bool, error) {
	outcome, found, err := requests.executor.Replay(ctx, key)
	if err == nil && found {
		requests.mu.Lock()
		requests.outcomes = append(requests.outcomes, outcome)
		requests.mu.Unlock()
	}
	return outcome, found, err
}

func (requests *coarseRecoveryRequests) RecoveryHead(ctx context.Context, key DurableRequestLedgerKey) (DurableRequestRecoveryHead, error) {
	entry, err := coarseRecoveryEntry(ctx, requests.base, requests.topology, key)
	if err != nil {
		return DurableRequestRecoveryHead{}, err
	}
	if entry.State == DurableRequestLedgerAbsent {
		return DurableRequestRecoveryHead{}, nil
	}
	return DurableRequestRecoveryHead{Found: true, Phase: coarseRecoveryPhase(entry.State), Revision: entry.Revision}, nil
}

func (requests *coarseRecoveryRequests) SettleUnplanned(context.Context, DurableRequestLedgerKey, uint64) (DurableRequestRecoveryHead, error) {
	return DurableRequestRecoveryHead{}, ErrDurableRequest
}

func (requests *coarseRecoveryRequests) recorded() []DurableRequestOutcome {
	requests.mu.Lock()
	defer requests.mu.Unlock()
	return slicesClone(requests.outcomes)
}

func slicesClone[T any](values []T) []T { return append([]T(nil), values...) }

func coarseRecoveryEntry(
	ctx context.Context,
	base *durableFaultMemoryLedger,
	topology *DurableRequestLedgerTopologyHolder,
	key DurableRequestLedgerKey,
) (DurableRequestLedgerEntry, error) {
	point, err := durableRequestLedgerHome(key)
	if err != nil {
		return DurableRequestLedgerEntry{}, err
	}
	home, ok := topology.Current().Home(requestledger.LedgerHome(point))
	if !ok {
		return DurableRequestLedgerEntry{}, ErrDurableRequestUnavailable
	}
	return base.Lookup(ctx, home, key)
}

func coarseRecoveryPhase(state DurableRequestLedgerState) requestledger.Phase {
	switch state {
	case DurableRequestLedgerCreating:
		return requestledger.PhasePlanning
	case DurableRequestLedgerSealed, DurableRequestLedgerPending:
		return requestledger.PhaseSealed
	case DurableRequestLedgerTerminal:
		return requestledger.PhaseTerminal
	default:
		return requestledger.PhaseAcked
	}
}

// coarseRecoveryScanner lists the open coarse entries of the given keys.
func coarseRecoveryScanner(
	base *durableFaultMemoryLedger,
	topology *DurableRequestLedgerTopologyHolder,
	keys ...DurableRequestLedgerKey,
) *recoveryListScanner {
	return &recoveryListScanner{list: func(identity requestledger.Digest) []requestledger.OpenRequest {
		var entries []requestledger.OpenRequest
		for _, key := range keys {
			point, _ := durableRequestLedgerHome(key)
			home, ok := topology.Current().Home(requestledger.LedgerHome(point))
			if !ok || requestledger.Digest(home.Identity) != identity {
				continue
			}
			entry, err := base.Lookup(context.Background(), home, key)
			if err != nil {
				continue
			}
			phase := coarseRecoveryPhase(entry.State)
			if entry.State == DurableRequestLedgerAbsent || !requestledger.PhaseOpen(phase) {
				continue
			}
			entries = append(entries, requestledger.OpenRequest{
				Key: key.RequestKey, RequestDigest: requestledger.Digest(key.Digest),
				Phase: phase, Revision: entry.Revision, PinDigest: requestledger.Digest{0x5c},
			})
		}
		return entries
	}}
}

func newTestDurableRequestRecovery(
	t testing.TB,
	topology *DurableRequestLedgerTopologyHolder,
	requests DurableRequestRecoveryRequests,
	scanner DurableRequestOpenRequestScanner,
	pins DurableRequestRecoveryPinReader,
	pageSize uint16,
) *DurableRequestRecovery {
	t.Helper()
	recovery, err := NewDurableRequestRecovery(DurableRequestRecoveryOptions{
		Topology: topology, Requests: requests, Scanner: scanner, Pins: pins, PageSize: pageSize,
		AttemptTimeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	// No local clock hint: pin liveness follows the fixture's replicated
	// clock alone.
	recovery.now = func() int64 { return 0 }
	return recovery
}

// TestDurableRequestRecoveryDrivesEveryAbandonedBoundary abandons a request at
// each fault boundary of the coarse harness. No client issues a second
// Execute: only driver passes run. The request reaches its terminal, every
// participant command is dispatched exactly as an exact-retry replacement
// would dispatch it, and a later client Replay and Execute of the same
// identity return the terminal the driver reached.
func TestDurableRequestRecoveryDrivesEveryAbandonedBoundary(t *testing.T) {
	testCases := []struct {
		name         string
		ledgerOp     durableFaultOperation
		ledgerTiming durableFaultTiming
		runnerStep   int
		runnerTiming durableRunnerFaultTiming
	}{
		{name: "seal_applied_before_response", ledgerOp: durableFaultSeal, ledgerTiming: durableFaultAfter},
		{name: "confirmed_seal_before_coordinator_send", runnerStep: 0, runnerTiming: durableRunnerFaultBeforeSend},
		{name: "pending_applied_before_response_and_lookup_unavailable", ledgerOp: durableFaultPutPending, ledgerTiming: durableFaultAfter},
		{name: "pending_persisted_send_response_lost", runnerStep: 0, runnerTiming: durableRunnerFaultAfterApply},
		{name: "response_before_ledger_advance", ledgerOp: durableFaultAdvance, ledgerTiming: durableFaultBefore},
		{name: "ledger_advance_applied_before_response", ledgerOp: durableFaultAdvance, ledgerTiming: durableFaultAfter},
		{name: "coordinator_commit_response_lost", runnerStep: 2, runnerTiming: durableRunnerFaultAfterApply},
		{name: "participant_apply_response_lost", runnerStep: 3, runnerTiming: durableRunnerFaultAfterApply},
		{name: "retire_applied_before_terminal", runnerStep: 4, runnerTiming: durableRunnerFaultAfterApply},
		{name: "terminal_before_apply", ledgerOp: durableFaultComplete, ledgerTiming: durableFaultBefore},
		{name: "terminal_applied_before_response", ledgerOp: durableFaultComplete, ledgerTiming: durableFaultAfter},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			targets := durableFaultTargets(t)
			topology := durableFaultTopology(t, targets)
			base := newDurableFaultMemoryLedger()
			ledgerRule := new(durableFaultRule)
			ledger := &durableFaultLedger{base: base, rule: ledgerRule}
			runnerRule := new(durableRunnerFaultRule)
			data := newDurableRunnerData()
			steps := durableFaultSteps()
			if testCase.ledgerOp != 0 {
				ledgerRule.arm(testCase.ledgerOp, testCase.ledgerTiming)
			} else {
				runnerRule.arm(testCase.runnerStep, testCase.runnerTiming)
			}
			request := durableFaultRequest(t, targets)
			first := newDurableFaultExecutor(t, topology, ledger, &durableFaultRunner{steps: steps, rule: runnerRule, data: data})
			ctx := t.Context()
			if outcome, err := first.Execute(ctx, request); err == nil {
				t.Fatalf("first gateway unexpectedly completed: %+v", outcome)
			}
			before, err := coarseRecoveryEntry(ctx, base, topology, request.Key)
			if err != nil {
				t.Fatal(err)
			}
			ledgerRule.clear()
			runnerRule.clear()

			requests := &coarseRecoveryRequests{
				executor: newDurableFaultExecutor(t, topology, ledger, &durableFaultRunner{steps: steps, rule: runnerRule, data: data}),
				base:     base, topology: topology,
			}
			recovery := newTestDurableRequestRecovery(t, topology, requests,
				coarseRecoveryScanner(base, topology, request.Key), nil, 4)
			for pass := 0; pass < 6; pass++ {
				if err := recovery.Pass(ctx); err != nil {
					t.Fatal(err)
				}
			}
			after, err := coarseRecoveryEntry(ctx, base, topology, request.Key)
			if err != nil || after.State != DurableRequestLedgerTerminal {
				t.Fatalf("entry after passes=%+v err=%v", after, err)
			}
			snapshot := recovery.Snapshot()
			wantAttempts := uint64(1)
			if before.State == DurableRequestLedgerTerminal {
				wantAttempts = 0
			}
			if snapshot.Attempts[DurableRequestRecoveryBackground] != wantAttempts ||
				snapshot.Resolved[DurableRequestRecoveryCommitted] != wantAttempts {
				t.Fatalf("snapshot=%+v", snapshot)
			}

			attempts, applications := data.snapshot()
			for _, step := range steps {
				exact := append(bytes.Clone(step.target), 0)
				exact = append(exact, step.command...)
				if applications[string(exact)] == 0 {
					t.Fatalf("step %q was not applied", step.command)
				}
			}
			frequencies := make(map[string]int, len(attempts))
			for _, attempt := range attempts {
				frequencies[string(attempt)]++
			}
			duplicates := 0
			for _, frequency := range frequencies {
				if frequency == 2 {
					duplicates++
				} else if frequency != 1 {
					t.Fatalf("command dispatched %d times", frequency)
				}
			}
			// Only a command whose response was lost after it applied is
			// re-sent, once, as the exact same bytes.
			responseLost := testCase.runnerTiming == durableRunnerFaultAfterApply ||
				testCase.ledgerOp == durableFaultAdvance && testCase.ledgerTiming == durableFaultBefore
			if (duplicates == 1) != responseLost || duplicates > 1 {
				t.Fatalf("exact duplicate commands=%d response lost=%v", duplicates, responseLost)
			}
			dispatched := len(attempts)

			// A late client retry of the same identity reads the same terminal
			// and dispatches nothing.
			client := newDurableFaultExecutor(t, topology, ledger, &durableFaultRunner{steps: steps, rule: runnerRule, data: data})
			replayed, found, err := client.Replay(ctx, request.Key)
			if err != nil || !found || !replayed.Committed {
				t.Fatalf("late replay=%+v found=%v err=%v", replayed, found, err)
			}
			executed, err := client.Execute(ctx, request)
			if err != nil || executed.TerminalRevision != replayed.TerminalRevision ||
				executed.ResultDigest != replayed.ResultDigest || executed.AckToken != replayed.AckToken {
				t.Fatalf("late execute=%+v replay=%+v err=%v", executed, replayed, err)
			}
			for _, driven := range requests.recorded() {
				if driven.TerminalRevision != replayed.TerminalRevision || driven.ResultDigest != replayed.ResultDigest ||
					driven.AckToken != replayed.AckToken {
					t.Fatalf("driver terminal=%+v client terminal=%+v", driven, replayed)
				}
			}
			if attempts, _ := data.snapshot(); len(attempts) != dispatched {
				t.Fatalf("late client dispatched %d more commands", len(attempts)-dispatched)
			}
		})
	}
}

// racingRecoveryRequests releases the racing client only once the driver is
// inside its Replay, so every iteration overlaps the two.
type racingRecoveryRequests struct {
	*coarseRecoveryRequests
	entered chan struct{}
	once    sync.Once
}

func (requests *racingRecoveryRequests) Replay(ctx context.Context, key DurableRequestLedgerKey) (DurableRequestOutcome, bool, error) {
	requests.once.Do(func() { close(requests.entered) })
	return requests.coarseRecoveryRequests.Replay(ctx, key)
}

// TestDurableRequestRecoveryRacesLiveClientWithoutNewErrors forces the driver
// to attempt a request while its client retries it concurrently: the client
// starts only once the driver is inside Replay. The client always receives
// its own terminal result, never a conflict or stall error, and the driver
// reaches the same terminal.
func TestDurableRequestRecoveryRacesLiveClientWithoutNewErrors(t *testing.T) {
	targets := durableFaultTargets(t)
	topology := durableFaultTopology(t, targets)
	steps := durableFaultSteps()
	for iteration := 0; iteration < 40; iteration++ {
		base := newDurableFaultMemoryLedger()
		ledger := &durableFaultLedger{base: base, rule: new(durableFaultRule)}
		runnerRule := new(durableRunnerFaultRule)
		runnerRule.arm(1, durableRunnerFaultAfterApply)
		data := newDurableRunnerData()
		request := durableFaultRequestWith(t, targets, replication.ID128{0x52, byte(iteration)},
			replication.Digest{0x62, byte(iteration)}, 7)
		first := newDurableFaultExecutor(t, topology, ledger, &durableFaultRunner{steps: steps, rule: runnerRule, data: data})
		if _, err := first.Execute(t.Context(), request); err == nil {
			t.Fatal("first gateway unexpectedly completed")
		}
		runnerRule.clear()
		requests := &racingRecoveryRequests{
			coarseRecoveryRequests: &coarseRecoveryRequests{
				executor: newDurableFaultExecutor(t, topology, ledger, &durableFaultRunner{steps: steps, rule: runnerRule, data: data}),
				base:     base, topology: topology,
			},
			entered: make(chan struct{}),
		}
		recovery := newTestDurableRequestRecovery(t, topology, requests,
			coarseRecoveryScanner(base, topology, request.Key), nil, 4)
		// One pass observes; the next pass attempts, racing the client.
		if err := recovery.Pass(t.Context()); err != nil {
			t.Fatal(err)
		}
		client := newDurableFaultExecutor(t, topology, ledger, &durableFaultRunner{steps: steps, rule: runnerRule, data: data})
		var wg sync.WaitGroup
		var clientOutcome DurableRequestOutcome
		var clientErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-requests.entered
			clientOutcome, clientErr = client.Execute(t.Context(), request)
		}()
		go func() {
			defer wg.Done()
			_ = recovery.Pass(t.Context())
		}()
		wg.Wait()
		if clientErr != nil || !clientOutcome.Committed {
			t.Fatalf("iteration %d: client outcome=%+v err=%v (stall=%s)", iteration, clientOutcome, clientErr,
				ClassifyDurableRequestStall(clientErr))
		}
		if attempts := recovery.Snapshot().Attempts[DurableRequestRecoveryBackground]; attempts != 1 {
			t.Fatalf("iteration %d: driver attempts=%d", iteration, attempts)
		}
		for _, driven := range requests.recorded() {
			if driven.TerminalRevision != clientOutcome.TerminalRevision || driven.AckToken != clientOutcome.AckToken {
				t.Fatalf("iteration %d: driver terminal %+v client terminal %+v", iteration, driven, clientOutcome)
			}
		}
	}
}

// staticRecoveryRequests answers every attempt the same way and records how
// many times it was called.
type staticRecoveryRequests struct {
	mu       sync.Mutex
	replays  int
	replay   func(DurableRequestLedgerKey) (DurableRequestOutcome, bool, error)
	head     func(DurableRequestLedgerKey) DurableRequestRecoveryHead
	settles  int
	settle   func(DurableRequestLedgerKey, uint64) (DurableRequestRecoveryHead, error)
	pinHeads int
}

func (requests *staticRecoveryRequests) Replay(_ context.Context, key DurableRequestLedgerKey) (DurableRequestOutcome, bool, error) {
	requests.mu.Lock()
	requests.replays++
	requests.mu.Unlock()
	return requests.replay(key)
}

func (requests *staticRecoveryRequests) RecoveryHead(_ context.Context, key DurableRequestLedgerKey) (DurableRequestRecoveryHead, error) {
	requests.mu.Lock()
	requests.pinHeads++
	requests.mu.Unlock()
	return requests.head(key), nil
}

func (requests *staticRecoveryRequests) SettleUnplanned(_ context.Context, key DurableRequestLedgerKey, revision uint64) (DurableRequestRecoveryHead, error) {
	requests.mu.Lock()
	requests.settles++
	requests.mu.Unlock()
	return requests.settle(key, revision)
}

func recoveryTestEntries(t *testing.T, targets []ReplicatedTransactionTarget, count int, phase requestledger.Phase) []requestledger.OpenRequest {
	t.Helper()
	entries := make([]requestledger.OpenRequest, count)
	for index := range entries {
		key := durableFaultRequestWith(t, targets, replication.ID128{0x70, byte(index)},
			replication.Digest{0x71, byte(index)}, 7).Key
		entries[index] = requestledger.OpenRequest{
			Key: key.RequestKey, RequestDigest: requestledger.Digest(key.Digest), Phase: phase,
			PinDigest: requestledger.Digest{0x5a},
			Revision:  5, NextStepOrdinal: 2,
		}
	}
	return entries
}

func recoveryEntriesIn(
	topology *DurableRequestLedgerTopologyHolder,
	identity requestledger.Digest,
	entries []requestledger.OpenRequest,
) []requestledger.OpenRequest {
	var selected []requestledger.OpenRequest
	for _, entry := range entries {
		point, _ := requestledger.Home(entry.Key)
		home, ok := topology.Current().Home(point)
		if ok && requestledger.Digest(home.Identity) == identity {
			selected = append(selected, entry)
		}
	}
	return selected
}

// TestDurableRequestRecoveryStuckRequestIsClassifiedOnce: a request whose
// Replay keeps naming a route mismatch is attempted once, exported and logged
// once, and not attempted again across 100 passes until the routing version
// changes.
func TestDurableRequestRecoveryStuckRequestIsClassifiedOnce(t *testing.T) {
	targets := durableFaultTargets(t)
	topology := durableFaultTopology(t, targets)
	entries := recoveryTestEntries(t, targets, 1, requestledger.PhaseSealed)
	requests := &staticRecoveryRequests{
		replay: func(DurableRequestLedgerKey) (DurableRequestOutcome, bool, error) {
			return DurableRequestOutcome{}, true, fmt.Errorf("replay: %w", ErrDurableRequestRouteMismatch)
		},
		head: func(DurableRequestLedgerKey) DurableRequestRecoveryHead {
			return DurableRequestRecoveryHead{Found: true, Phase: requestledger.PhaseSealed, Revision: 5}
		},
	}
	scanner := &recoveryListScanner{list: func(identity requestledger.Digest) []requestledger.OpenRequest {
		return recoveryEntriesIn(topology, identity, entries)
	}}
	var routing atomic.Uint64
	routing.Store(1)
	var logs atomic.Int64
	recovery, err := NewDurableRequestRecovery(DurableRequestRecoveryOptions{
		Topology: topology, Requests: requests, Scanner: scanner, PageSize: 8,
		RoutingVersion: routing.Load,
		Logf:           func(string, ...any) { logs.Add(1) },
	})
	if err != nil {
		t.Fatal(err)
	}
	for pass := 0; pass < 100; pass++ {
		if err := recovery.Pass(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	snapshot := recovery.Snapshot()
	if requests.replays != 1 || snapshot.Attempts[DurableRequestRecoveryBackground] != 1 ||
		snapshot.Stuck[DurableRequestStallRouteMismatch] != 1 || logs.Load() != 1 ||
		snapshot.OpenRequests != 1 {
		t.Fatalf("replays=%d logs=%d snapshot=%+v", requests.replays, logs.Load(), snapshot)
	}
	// A new routing version makes it eligible again, after a fresh pair of
	// unchanged observations.
	routing.Store(2)
	for pass := 0; pass < 4; pass++ {
		if err := recovery.Pass(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if snapshot = recovery.Snapshot(); requests.replays != 2 ||
		snapshot.Stuck[DurableRequestStallRouteMismatch] != 1 || logs.Load() != 2 {
		t.Fatalf("after routing change replays=%d logs=%d snapshot=%+v", requests.replays, logs.Load(), snapshot)
	}
	// Once the request is gone a completed sweep forgets it.
	entries = nil
	for pass := 0; pass < 2; pass++ {
		if err := recovery.Pass(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if snapshot = recovery.Snapshot(); snapshot.Stuck[DurableRequestStallRouteMismatch] != 0 || snapshot.OpenRequests != 0 {
		t.Fatalf("after resolution snapshot=%+v", snapshot)
	}
}

// TestDurableRequestRecoveryPagesBoundedAndResumable: with N open requests and
// page size p, every scan returns at most p entries and one scan runs per
// range per pass, every request is eventually attempted, and a failed scan
// leaves the cursor where it was.
func TestDurableRequestRecoveryPagesBoundedAndResumable(t *testing.T) {
	targets := durableFaultTargets(t)
	topology := durableFaultTopology(t, targets)
	const total, page = 23, 3
	entries := recoveryTestEntries(t, targets, total, requestledger.PhaseSealed)
	resolved := make(map[requestledger.RequestKey]bool)
	var mu sync.Mutex
	requests := &staticRecoveryRequests{
		replay: func(key DurableRequestLedgerKey) (DurableRequestOutcome, bool, error) {
			mu.Lock()
			resolved[key.RequestKey] = true
			mu.Unlock()
			return DurableRequestOutcome{ReplicatedTransactionResult: ReplicatedTransactionResult{Committed: true}}, true, nil
		},
	}
	scanner := &recoveryListScanner{list: func(identity requestledger.Digest) []requestledger.OpenRequest {
		mu.Lock()
		defer mu.Unlock()
		var open []requestledger.OpenRequest
		for _, entry := range recoveryEntriesIn(topology, identity, entries) {
			if !resolved[entry.Key] {
				open = append(open, entry)
			}
		}
		return open
	}}
	recovery := newTestDurableRequestRecovery(t, topology, requests, scanner, nil, page)
	ranges := len(topology.Current().Ranges)
	passes := 0
	for ; passes < 64; passes++ {
		if passes == 5 {
			scanner.mu.Lock()
			scanner.fail = errRecoveryLedgerFault
			scanner.mu.Unlock()
			before := scanner.scanCount()
			if err := recovery.Pass(t.Context()); !errors.Is(err, errRecoveryLedgerFault) {
				t.Fatalf("failed scan err=%v", err)
			}
			scanner.mu.Lock()
			failedAfter := scanner.afters[before]
			scanner.mu.Unlock()
			if err := recovery.Pass(t.Context()); err != nil {
				t.Fatal(err)
			}
			scanner.mu.Lock()
			retriedAfter := scanner.afters[before+ranges]
			scanner.mu.Unlock()
			if failedAfter != retriedAfter {
				t.Fatalf("cursor moved after a failed scan: %+v -> %+v", failedAfter, retriedAfter)
			}
			continue
		}
		scansBefore := scanner.scanCount()
		if err := recovery.Pass(t.Context()); err != nil {
			t.Fatal(err)
		}
		if scans := scanner.scanCount() - scansBefore; scans != ranges {
			t.Fatalf("pass %d read %d pages for %d ranges", passes, scans, ranges)
		}
		// The observation map is bounded by the page, never by the open set.
		if observed := recovery.observedEntries(); observed > page {
			t.Fatalf("pass %d holds %d observations for page size %d", passes, observed, page)
		}
		mu.Lock()
		done := len(resolved) == total
		mu.Unlock()
		if done {
			break
		}
	}
	if len(resolved) != total || scanner.maxPage > page || requests.replays != total {
		t.Fatalf("resolved=%d/%d maxPage=%d replays=%d passes=%d", len(resolved), total, scanner.maxPage, requests.replays, passes)
	}
	if snapshot := recovery.Snapshot(); snapshot.Resolved[DurableRequestRecoveryCommitted] != total ||
		snapshot.Scanned < total {
		t.Fatalf("snapshot=%+v", snapshot)
	}
}

// TestDurableRequestRecoveryNeverAttemptsALiveRequest: a request whose head
// moves between every pair of reads is never attempted.
func TestDurableRequestRecoveryNeverAttemptsALiveRequest(t *testing.T) {
	targets := durableFaultTargets(t)
	topology := durableFaultTopology(t, targets)
	entries := recoveryTestEntries(t, targets, 2, requestledger.PhaseSealed)
	planning := recoveryTestEntries(t, targets, 1, requestledger.PhasePlanning)[0]
	planning.Key.Request[1] = 0x99
	entries = append(entries, planning)
	requests := &staticRecoveryRequests{
		replay: func(DurableRequestLedgerKey) (DurableRequestOutcome, bool, error) {
			t.Fatal("live request attempted")
			return DurableRequestOutcome{}, false, nil
		},
		settle: func(DurableRequestLedgerKey, uint64) (DurableRequestRecoveryHead, error) {
			t.Fatal("live planning request attempted")
			return DurableRequestRecoveryHead{}, nil
		},
	}
	var revision uint64 = 5
	scanner := &recoveryListScanner{
		list: func(identity requestledger.Digest) []requestledger.OpenRequest {
			revision++
			moved := slicesClone(entries)
			for index := range moved {
				moved[index].Revision = revision
				moved[index].PlanningLeaseExpiryIndex = 1
			}
			return recoveryEntriesIn(topology, identity, moved)
		},
		applied: func() uint64 { return 1 << 30 },
	}
	recovery := newTestDurableRequestRecovery(t, topology, requests, scanner, nil, 8)
	for pass := 0; pass < 20; pass++ {
		if err := recovery.Pass(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if snapshot := recovery.Snapshot(); snapshot.Attempts[DurableRequestRecoveryBackground] != 0 || snapshot.Live == 0 {
		t.Fatalf("snapshot=%+v", snapshot)
	}
}

type recoveryPinReader struct {
	mu     sync.Mutex
	record executionpin.Record
	found  bool
	reads  int
	apply  uint64
}

func (pins *recoveryPinReader) ReadExecutionPin(context.Context, ReplicatedRoute, ReplicatedExecutionPinRead) (ReplicatedExecutionPinReadResult, error) {
	pins.mu.Lock()
	defer pins.mu.Unlock()
	pins.reads++
	return ReplicatedExecutionPinReadResult{
		Applied: pins.apply, Found: pins.found, Record: pins.record, CommitClock: testPinClock(pins.apply),
	}, nil
}

func (pins *recoveryPinReader) set(update func(*recoveryPinReader)) {
	pins.mu.Lock()
	update(pins)
	pins.mu.Unlock()
}

// TestDurableRequestRecoveryWaitsForTheExecutionPinFence: an unchanged head
// whose execution pin still has a live lease is not attempted; a pin whose
// controller epoch or lease revision moved between reads is live; once the
// lease fence is behind the ledger's applied index and the pin holds still for
// two reads, the request is attempted.
func TestDurableRequestRecoveryWaitsForTheExecutionPinFence(t *testing.T) {
	targets := durableFaultTargets(t)
	topology := durableFaultTopology(t, targets)
	entries := recoveryTestEntries(t, targets, 1, requestledger.PhaseSealed)
	requests := &staticRecoveryRequests{
		replay: func(DurableRequestLedgerKey) (DurableRequestOutcome, bool, error) {
			return DurableRequestOutcome{ReplicatedTransactionResult: ReplicatedTransactionResult{Committed: true}}, true, nil
		},
		head: func(DurableRequestLedgerKey) DurableRequestRecoveryHead {
			return DurableRequestRecoveryHead{Found: true, Phase: requestledger.PhaseSealed, Revision: 5,
				PinDigest: requestledger.Digest{0x5a}}
		},
	}
	scanner := &recoveryListScanner{list: func(identity requestledger.Digest) []requestledger.OpenRequest {
		return recoveryEntriesIn(topology, identity, entries)
	}}
	// A real active pin record: the one the typed fixtures acquire.
	execution := typedExecutionFixture(t)
	_, _, route := lifecycleRunnerFixture(t)
	execution, _ = bindTypedExecutionPin(t, execution, route)
	acquire, lease := execution.ExecutionPinAcquire, execution.ExecutionPinLease
	record := executionpin.Record{Status: executionpin.StatusActive, LastOperation: executionpin.OperationAcquire,
		PinID: acquire.PinID, Binding: acquire.Binding, AcquireAuthorityDigest: acquire.AuthorityDigest,
		CurrentAuthorityDigest: lease.AuthorityDigest, AcquireApplied: acquire.Applied,
		AcquireController: acquire.Controller, AcquireControllerEpoch: acquire.ControllerEpoch,
		AcquireLeaseExpiry: acquire.LeaseExpiry, Controller: lease.Controller,
		ControllerEpoch: lease.ControllerEpoch, LeaseExpiry: lease.LeaseExpiry,
		LeaseRevision: lease.Revision, LeaseApplied: lease.Applied,
		LastApplied: acquire.Applied, LastCommandDigest: executionpin.Digest{1}}
	if !record.Valid() {
		t.Fatalf("pin fixture is not a valid record: %+v", record)
	}
	through := record.LeaseExpiry
	pins := &recoveryPinReader{found: true, apply: through - 1, record: record}
	recovery := newTestDurableRequestRecovery(t, topology, requests, scanner, pins, 8)
	run := func(passes int) {
		t.Helper()
		for pass := 0; pass < passes; pass++ {
			if err := recovery.Pass(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
	}
	// The lease is live at the ledger's applied index: its controller may be
	// running, so the request is not attempted however long it holds still.
	run(6)
	if requests.replays != 0 {
		t.Fatalf("live lease attempted: replays=%d", requests.replays)
	}
	// The fence is behind the applied index, but the pin is renewed or
	// recovered between every pair of reads: live, never attempted.
	pins.set(func(pins *recoveryPinReader) { pins.apply = through })
	for round := 0; round < 3; round++ {
		pins.set(func(pins *recoveryPinReader) { pins.record.LeaseRevision++ })
		run(1)
	}
	if requests.replays != 0 || recovery.Snapshot().Live == 0 {
		t.Fatalf("moving pin attempted: replays=%d snapshot=%+v", requests.replays, recovery.Snapshot())
	}
	// The pin holds still past its fence: the next pair of reads attempts it.
	// (This fake never settles, so each later pair would attempt again.)
	passes := 2
	run(passes)
	if requests.replays != 1 {
		t.Fatalf("recoverable pin: replays=%d", requests.replays)
	}
	// A released pin never blocks. Its release is itself a pin change, so the
	// pair of reads straddling it is live and the following pair attempts.
	// Work stays bounded by the page: at most one head read per Sealed entry
	// per page read.
	pins.set(func(pins *recoveryPinReader) { pins.record.Status = executionpin.StatusReleased })
	run(2 * passes)
	// The pin identity comes from the scan entry: no head is read to find it.
	if requests.replays != 2 || requests.pinHeads != 0 {
		t.Fatalf("released pin: replays=%d head reads=%d", requests.replays, requests.pinHeads)
	}
}

// TestDurableRequestRecoveryClassification is the table for the pure
// classification of one attempt.
func TestDurableRequestRecoveryClassification(t *testing.T) {
	observed := durableRequestRecoveryObservation{revision: 5, phase: requestledger.PhaseSealed}
	same := DurableRequestRecoveryHead{Found: true, Phase: requestledger.PhaseSealed, Revision: 5}
	moved := DurableRequestRecoveryHead{Found: true, Phase: requestledger.PhaseSealed, Revision: 7}
	committed := DurableRequestOutcome{ReplicatedTransactionResult: ReplicatedTransactionResult{Committed: true}}
	for _, test := range []struct {
		name    string
		outcome DurableRequestOutcome
		found   bool
		err     error
		after   DurableRequestRecoveryHead
		want    DurableRequestRecoveryAttempt
	}{
		{"committed", committed, true, nil, same, DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryResolved, Outcome: DurableRequestRecoveryCommitted}},
		{"aborted", DurableRequestOutcome{}, true, nil, same, DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryResolved, Outcome: DurableRequestRecoveryAborted}},
		{"expired", DurableRequestOutcome{}, true, ErrDurableRequestExpired, same, DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryResolved, Outcome: DurableRequestRecoveryExpired}},
		{"acknowledged", DurableRequestOutcome{}, true, ErrDurableRequestAcknowledged, same, DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryLive}},
		{"gone", DurableRequestOutcome{}, false, nil, same, DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryLive}},
		{"advanced", DurableRequestOutcome{}, true, ErrDurableRequestUnresolved, moved, DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryAdvanced}},
		{"stuck", DurableRequestOutcome{}, true, ErrDurableRequestPayloadMismatch, same, DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryStuck, Stall: DurableRequestStallPayloadMismatch}},
		{"identity", DurableRequestOutcome{}, true, ErrDurableRequestConflict, same, DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryStuck, Stall: DurableRequestStallIdentityConflict}},
		{"pin_held", DurableRequestOutcome{}, true, ErrDurableRequestPinHeld, same, DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryLive}},
		{"deadline", DurableRequestOutcome{}, true, errors.Join(ErrDurableRequestRouteMismatch, context.DeadlineExceeded), same, DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryWaiting, Wait: DurableRequestRecoveryWaitDeadline}},
		{"unavailable", DurableRequestOutcome{}, true, ErrDurableRequestUnavailable, same, DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryWaiting, Wait: DurableRequestRecoveryWaitUnavailable}},
		{"unresolved", DurableRequestOutcome{}, true, ErrDurableRequestUnresolved, same, DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryWaiting, Wait: DurableRequestRecoveryWaitUnresolved}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := classifyDurableRequestReplayAttempt(observed, test.outcome, test.found, test.err, test.after, nil); got != test.want {
				t.Fatalf("got %+v want %+v", got, test.want)
			}
		})
	}
	planning := durableRequestRecoveryObservation{revision: 3, phase: requestledger.PhasePlanning}
	for _, test := range []struct {
		name  string
		after DurableRequestRecoveryHead
		err   error
		want  DurableRequestRecoveryClass
	}{
		{"retired", DurableRequestRecoveryHead{Found: true, Phase: requestledger.PhaseAcked, Revision: 5, NotExecuted: true}, nil, DurableRequestRecoveryResolved},
		{"expired_only", DurableRequestRecoveryHead{Found: true, Phase: requestledger.PhaseExpired, Revision: 4}, errRecoveryLedgerFault, DurableRequestRecoveryAdvanced},
		{"appended_by_owner", DurableRequestRecoveryHead{Found: true, Phase: requestledger.PhasePlanning, Revision: 4}, nil, DurableRequestRecoveryLive},
		{"sealed_by_owner", DurableRequestRecoveryHead{Found: true, Phase: requestledger.PhaseSealed, Revision: 9}, nil, DurableRequestRecoveryLive},
		{"unavailable", DurableRequestRecoveryHead{}, ErrDurableRequestUnavailable, DurableRequestRecoveryWaiting},
	} {
		t.Run("unplanned_"+test.name, func(t *testing.T) {
			if got := classifyDurableRequestUnplannedAttempt(planning, test.after, test.err); got.Class != test.want {
				t.Fatalf("got %+v want class %d", got, test.want)
			}
		})
	}
}

// runnerRecoveryRequests replays the typed distributed runner over its test
// ledger, waves and terminal fixtures: the same RunTyped a client retry runs.
type runnerRecoveryRequests struct {
	runner    *DurableRequestDistributedRunner
	execution DurableRequestTypedExecutionContext
	ledger    *distributedRunnerLedger
	terminal  *distributedRunnerTerminal
	key       DurableRequestLedgerKey
	done      bool
	outcome   DurableRequestOutcome
}

func (requests *runnerRecoveryRequests) Replay(ctx context.Context, _ DurableRequestLedgerKey) (DurableRequestOutcome, bool, error) {
	if requests.done {
		return requests.outcome, true, nil
	}
	if err := requests.execution.Targets.Reset(); err != nil {
		return DurableRequestOutcome{}, true, err
	}
	if _, err := requests.runner.RunTyped(ctx, requests.execution); err != nil {
		return DurableRequestOutcome{}, true, err
	}
	requests.done = true
	requests.outcome = DurableRequestOutcome{ReplicatedTransactionResult: ReplicatedTransactionResult{
		Committed: requests.terminal.plan.Outcome == requestledger.OutcomeCommitted,
	}}
	return requests.outcome, true, nil
}

func (requests *runnerRecoveryRequests) RecoveryHead(context.Context, DurableRequestLedgerKey) (DurableRequestRecoveryHead, error) {
	head := requests.ledger.head
	return DurableRequestRecoveryHead{Found: true, Phase: requestledger.PhaseSealed,
		Revision: head.Revision, NextStepOrdinal: head.NextStepOrdinal}, nil
}

func (requests *runnerRecoveryRequests) SettleUnplanned(context.Context, DurableRequestLedgerKey, uint64) (DurableRequestRecoveryHead, error) {
	return DurableRequestRecoveryHead{}, ErrDurableRequest
}

func (requests *runnerRecoveryRequests) scanner(topology *DurableRequestLedgerTopologyHolder) *recoveryListScanner {
	return &recoveryListScanner{list: func(identity requestledger.Digest) []requestledger.OpenRequest {
		if requests.done {
			return nil
		}
		return recoveryEntriesIn(topology, identity, []requestledger.OpenRequest{{
			Key: requests.key.RequestKey, RequestDigest: requestledger.Digest(requests.key.Digest),
			Phase: requestledger.PhaseSealed, Revision: requests.ledger.head.Revision,
			PinDigest:       requestledger.Digest{0x5b},
			NextStepOrdinal: requests.ledger.head.NextStepOrdinal,
		}})
	}}
}

func runRecoveryPasses(t *testing.T, recovery *DurableRequestRecovery, passes int) {
	t.Helper()
	for pass := 0; pass < passes; pass++ {
		if err := recovery.Pass(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
}

// TestDurableRequestRecoveryConvergesAfterRecovererCrash stops a first driver
// inside its attempt after each internal step of the typed runner (manifest
// begin, a participant prepare, the commit or abort decision, a participant
// apply or abort release before the ledger advance, coordinator retirement,
// the terminal handoff, and a pin recovery). A second driver, with no memory
// of the first, converges on the same outcome.
func TestDurableRequestRecoveryConvergesAfterRecovererCrash(t *testing.T) {
	targets := durableFaultTargets(t)
	topology := durableFaultTopology(t, targets)
	key := durableFaultRequest(t, targets).Key
	type crash struct {
		name     string
		fault    distributedtxn.ReplicatedOperation
		terminal bool
		pins     bool
	}
	crashes := []crash{
		{name: "manifest_begin", fault: distributedtxn.ReplicatedBeginPrepareManifestCoordinator},
		{name: "participant_prepare", fault: distributedtxn.ReplicatedStagePrepareTarget},
		{name: "commit_decision", fault: distributedtxn.ReplicatedCommitCoordinator},
		{name: "participant_apply_before_advance", fault: distributedtxn.ReplicatedApplyReleaseTarget},
		{name: "retire_coordinator", fault: distributedtxn.ReplicatedRetireCoordinator},
		{name: "abort_decision", fault: distributedtxn.ReplicatedAbortCoordinator},
		{name: "abort_release", fault: distributedtxn.ReplicatedAbortReleaseTarget},
		{name: "terminal_handoff", terminal: true},
		{name: "pin_recover", fault: distributedtxn.ReplicatedBeginPrepareManifestCoordinator, pins: true},
	}
	for _, test := range crashes {
		t.Run(test.name, func(t *testing.T) {
			aborted := test.fault == distributedtxn.ReplicatedAbortCoordinator ||
				test.fault == distributedtxn.ReplicatedAbortReleaseTarget
			execution := typedExecutionFixture(t)
			execution.Recipe.Contract.CommitFinalWaveCount, execution.Recipe.Contract.AbortFinalWaveCount = 8, 11
			commitCursor := appendDurableDistributedState(nil, durableDistributedState{branch: durableDistributedCommitted})
			abortCursor := appendDurableDistributedState(nil, durableDistributedState{branch: durableDistributedAborted})
			execution.Recipe.Contract.CommitTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.CommitTransitionTag, commitCursor))
			execution.Recipe.Contract.AbortTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.AbortTransitionTag, abortCursor))
			_, head, route := lifecycleRunnerFixture(t)
			execution, release := bindTypedExecutionPin(t, execution, route)
			head.NextStepOrdinal, head.Revision = 0, 1
			ledger := &distributedRunnerLedger{head: head}
			waves := &distributedRunnerWaves{ledger: ledger, fault: test.fault, prepareConflict: aborted,
				retireBeforeAdvance: test.fault == distributedtxn.ReplicatedRetireCoordinator}
			terminal := &distributedRunnerTerminal{fault: test.terminal}
			authority := DurableRequestTerminalAuthority{CommitCursor: commitCursor, AbortCursor: abortCursor, AckToken: requestledger.AckToken{1}, Release: release}
			var runner *DurableRequestDistributedRunner
			var err error
			if test.pins {
				runner, err = newDurableRequestDistributedRunner(refreshingRunnerLedger{ledger}, distributedRunnerResolver{base: route}, waves, retainedEpochRunnerPayloads{}, terminal,
					&refreshingRunnerAuthority{distributedRunnerAuthority: distributedRunnerAuthority{value: authority}})
				if err == nil {
					runner.pins = &refreshingRunnerPins{}
				}
			} else {
				runner, err = newDurableRequestDistributedRunner(ledger, distributedRunnerResolver{base: route}, waves, distributedRunnerPayloads{}, terminal, distributedRunnerAuthority{value: authority})
			}
			if err != nil {
				t.Fatal(err)
			}
			requests := &runnerRecoveryRequests{runner: runner, execution: execution, ledger: ledger, terminal: terminal, key: key}

			first := newTestDurableRequestRecovery(t, topology, requests, requests.scanner(topology), nil, 4)
			runRecoveryPasses(t, first, 2)
			firstSnapshot := first.Snapshot()
			if requests.done || firstSnapshot.Attempts[DurableRequestRecoveryBackground] != 1 ||
				firstSnapshot.Advanced+firstSnapshot.Waiting[DurableRequestRecoveryWaitUnresolved] != 1 {
				t.Fatalf("first driver did not stop inside its attempt: done=%v snapshot=%+v", requests.done, firstSnapshot)
			}

			second := newTestDurableRequestRecovery(t, topology, requests, requests.scanner(topology), nil, 4)
			runRecoveryPasses(t, second, 4)
			want := DurableRequestRecoveryCommitted
			wantOutcome, wantRows := requestledger.OutcomeCommitted, int64(3)
			if aborted {
				want, wantOutcome, wantRows = DurableRequestRecoveryAborted, requestledger.OutcomeAborted, 0
			}
			if !requests.done || second.Snapshot().Resolved[want] != 1 ||
				terminal.plan.Outcome != wantOutcome || terminal.plan.AffectedRows != wantRows {
				t.Fatalf("second driver done=%v snapshot=%+v terminal=%+v", requests.done, second.Snapshot(), terminal.plan)
			}
		})
	}
}

// TestDurableRequestRecoveryAbortsPrepareConflictOrphan: a client crashed
// after a participant's prepare conflicted but before the abort decision. The
// driver drives the orphan to Aborted and every prepared target releases its
// intents.
func TestDurableRequestRecoveryAbortsPrepareConflictOrphan(t *testing.T) {
	targets := durableFaultTargets(t)
	topology := durableFaultTopology(t, targets)
	execution := typedExecutionFixture(t)
	execution.Recipe.Contract.CommitFinalWaveCount, execution.Recipe.Contract.AbortFinalWaveCount = 8, 11
	commitCursor := appendDurableDistributedState(nil, durableDistributedState{branch: durableDistributedCommitted})
	abortCursor := appendDurableDistributedState(nil, durableDistributedState{branch: durableDistributedAborted})
	execution.Recipe.Contract.CommitTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.CommitTransitionTag, commitCursor))
	execution.Recipe.Contract.AbortTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.AbortTransitionTag, abortCursor))
	_, head, route := lifecycleRunnerFixture(t)
	execution, release := bindTypedExecutionPin(t, execution, route)
	head.NextStepOrdinal, head.Revision = 0, 1
	ledger := &distributedRunnerLedger{head: head}
	waves := &conflictWitnessRunnerWaves{
		distributedRunnerWaves: &distributedRunnerWaves{ledger: ledger},
		targetStates:           make(map[string]distributedtxn.TargetState),
		targetRevisions:        make(map[string]uint64),
		unlockedShards:         make(map[string]bool),
		conflictOnCall:         2,
		faultAfterPrep:         2,
	}
	terminal := &distributedRunnerTerminal{}
	authority := DurableRequestTerminalAuthority{CommitCursor: commitCursor, AbortCursor: abortCursor, AckToken: requestledger.AckToken{1}, Release: release}
	runner, err := newDurableRequestDistributedRunner(ledger, distributedRunnerResolver{base: route}, waves, distributedRunnerPayloads{}, terminal, distributedRunnerAuthority{value: authority})
	if err != nil {
		t.Fatal(err)
	}
	// The client's own run: two targets prepare, the third conflicts, and the
	// client is gone before the decision.
	if _, err = runner.RunTyped(t.Context(), execution); !errors.Is(err, errLifecycleRunnerFault) {
		t.Fatalf("client run err=%v", err)
	}
	requests := &runnerRecoveryRequests{runner: runner, execution: execution, ledger: ledger, terminal: terminal,
		key: durableFaultRequest(t, targets).Key}
	recovery := newTestDurableRequestRecovery(t, topology, requests, requests.scanner(topology), nil, 4)
	runRecoveryPasses(t, recovery, 4)
	if !requests.done || recovery.Snapshot().Resolved[DurableRequestRecoveryAborted] != 1 ||
		terminal.plan.Outcome != requestledger.OutcomeAborted || ledger.head.NextStepOrdinal != 11 {
		t.Fatalf("done=%v snapshot=%+v terminal=%+v", requests.done, recovery.Snapshot(), terminal.plan)
	}
	if len(waves.unlockedShards) != 2 {
		t.Fatalf("unlocked=%+v, want both prepared targets released", waves.unlockedShards)
	}
	for shard, state := range waves.targetStates {
		if state == distributedtxn.TargetPrepared {
			t.Fatalf("shard %s still holds a prepared intent", shard)
		}
	}
}

// recoveryPlanningHead installs a three-page paged Create for request's key
// whose planning lease spans four applies, and appends its first pages.
func recoveryPlanningHead(t *testing.T, ledger *recoveryTypedLedger, service *DurableRequestService, request DurableRequest, pages int) requestledger.HeadRecord {
	t.Helper()
	plan, err := requestledger.AppendPlan(nil, bytes.Repeat([]byte{0x6d}, 2*requestledger.MaxPlanPageBytes))
	if err != nil {
		t.Fatal(err)
	}
	keyDigest, _ := requestledger.KeyDigest(request.Key.RequestKey)
	root, _ := requestledger.PlanRoot(keyDigest, plan)
	head, err := requestledger.NewPagedHead(request.Key.RequestKey, requestledger.Digest(request.Key.Digest),
		requestledger.Digest{0x43}, uint64(len(plan)), root)
	if err != nil {
		t.Fatal(err)
	}
	head.PlanningLeaseSpan = 4
	home, err := service.home(request.Key)
	if err != nil {
		t.Fatal(err)
	}
	result, err := ledger.ApplyCAS(t.Context(), home, request.Key.RequestKey, DurableRequestLifecycleCAS{
		Operation: requestledger.OperationCreate, Revision: 1, Head: head,
	})
	if err != nil || result.Ledger.Phase != requestledger.PhasePlanning {
		t.Fatalf("planning create=%+v err=%v", result, err)
	}
	for ordinal := 0; ordinal < pages; ordinal++ {
		ledger.mu.Lock()
		stored := ledger.heads[keyDigest]
		ledger.mu.Unlock()
		page, err := requestledger.NewPlanPageData(stored, uint64(ordinal), stored.PageChain,
			plan[ordinal*requestledger.MaxPlanPageBytes:(ordinal+1)*requestledger.MaxPlanPageBytes])
		if err != nil {
			t.Fatal(err)
		}
		if result, err := ledger.ApplyCAS(t.Context(), home, request.Key.RequestKey, DurableRequestLifecycleCAS{
			Operation: requestledger.OperationAppendPages, ExpectedRevision: stored.Revision,
			Revision: stored.Revision + 1, Head: stored, PlanPages: []requestledger.PlanPageRecord{page},
		}); err != nil || result.Ledger.ResultCode != replicatedstate.ResultApplied {
			t.Fatalf("append page %d=%+v err=%v", ordinal, result, err)
		}
	}
	ledger.mu.Lock()
	defer ledger.mu.Unlock()
	return ledger.heads[keyDigest]
}

func newRecoveryTypedService(t *testing.T, targets []ReplicatedTransactionTarget, ledger *recoveryTypedLedger) (*DurableRequestService, *typedServicePinStop, *DurableRequestLedgerTopologyHolder) {
	t.Helper()
	topology := durableFaultTopology(t, targets)
	pins := new(typedServicePinStop)
	service, err := newDurableRequestService(topology, ledger, typedServiceRunnerStop{}, pins)
	if err != nil {
		t.Fatal(err)
	}
	return service, pins, topology
}

func (ledger *recoveryTypedLedger) appliedCount(operation requestledger.Operation) int {
	ledger.mu.Lock()
	defer ledger.mu.Unlock()
	return ledger.applies[operation]
}

// TestDurableRequestRecoveryExpiresAbandonedPlanning abandons a request in
// Planning after two of its three plan pages. While its planning lease is
// live nothing is attempted; once the ledger's applied index passes the lease,
// the driver expires it, deletes its pages in a cleanup chunk, and retires it
// as not executed, and the open request is gone (the ledger's open count, which
// is what its capacity counts, returns to its baseline). A late retry of the
// same identity, with the same or different bytes, gets the definite expired
// outcome and executes nothing.
func TestDurableRequestRecoveryExpiresAbandonedPlanning(t *testing.T) {
	targets := durableFaultTargets(t)
	ledger := newRecoveryTypedLedger(16)
	service, pins, topology := newRecoveryTypedService(t, targets, ledger)
	request := durableFaultRequest(t, targets)
	recoveryPlanningHead(t, ledger, service, request, 2)
	scanner := &recoveryListScanner{list: ledger.list, applied: ledger.appliedIndex}
	recovery := newTestDurableRequestRecovery(t, topology, service, scanner, nil, 8)

	runRecoveryPasses(t, recovery, 4)
	if ledger.openCount() != 1 || recovery.Snapshot().Attempts[DurableRequestRecoveryBackground] != 0 {
		t.Fatalf("live planning lease attempted: open=%d snapshot=%+v", ledger.openCount(), recovery.Snapshot())
	}
	if _, _, err := service.Replay(t.Context(), request.Key); !errors.Is(err, ErrDurableRequestUnresolved) {
		t.Fatalf("planning replay err=%v", err)
	}

	// The lease is measured in applied indexes: other traffic moves the index
	// past it. An idle ledger never does.
	ledger.advance(8)
	runRecoveryPasses(t, recovery, 2)
	snapshot := recovery.Snapshot()
	if ledger.openCount() != 0 || snapshot.Resolved[DurableRequestRecoveryExpired] != 1 ||
		snapshot.Attempts[DurableRequestRecoveryBackground] != 1 {
		t.Fatalf("open=%d snapshot=%+v", ledger.openCount(), snapshot)
	}
	if expired, cleaned, retired := ledger.appliedCount(requestledger.OperationExpirePlanning),
		ledger.appliedCount(requestledger.OperationCleanupPlanning),
		ledger.appliedCount(requestledger.OperationRetireExpiredPlanning); expired != 1 || cleaned != 1 || retired != 1 {
		t.Fatalf("expire=%d cleanup=%d retire=%d", expired, cleaned, retired)
	}

	if _, found, err := service.Replay(t.Context(), request.Key); !found || !errors.Is(err, ErrDurableRequestExpired) {
		t.Fatalf("late replay found=%v err=%v", found, err)
	}
	if _, err := service.Execute(t.Context(), request); !errors.Is(err, ErrDurableRequestExpired) {
		t.Fatalf("late execute err=%v", err)
	}
	// A re-Create of the identity with different bytes meets the tombstone:
	// the identity is settled, so the class is the same definite Expired.
	changed := durableFaultRequestWith(t, targets, replication.ID128{0x51}, replication.Digest{0x61}, 8)
	if _, err := service.Begin(t.Context(), changed); !errors.Is(err, ErrDurableRequestExpired) {
		t.Fatalf("re-create with different bytes err=%v", err)
	}
	if _, err := service.Acknowledge(t.Context(), request.Key, 1, replication.Digest{1}, DurableRequestAckToken{1}); !errors.Is(err, ErrDurableRequestExpired) {
		t.Fatalf("acknowledge err=%v", err)
	}
	if pins.called != 0 {
		t.Fatalf("an expired request reached execution: pin calls=%d", pins.called)
	}
	runRecoveryPasses(t, recovery, 2)
	if got := recovery.Snapshot().Attempts[DurableRequestRecoveryBackground]; got != 1 {
		t.Fatalf("attempts after settle=%d", got)
	}
}

// TestDurableRequestRecoveryUnplannedStepFailuresConverge fails each ledger
// step of the unplanned settlement once (expiry, cleanup chunk, retire). The
// head stays in the open-request index until the retire lands, so the failed
// driver and then a fresh one find it again and converge: nothing open, one
// retire, and the late retry reads Expired.
func TestDurableRequestRecoveryUnplannedStepFailuresConverge(t *testing.T) {
	for _, failing := range []requestledger.Operation{
		requestledger.OperationExpirePlanning,
		requestledger.OperationCleanupPlanning,
		requestledger.OperationRetireExpiredPlanning,
	} {
		t.Run(fmt.Sprintf("operation_%d", failing), func(t *testing.T) {
			targets := durableFaultTargets(t)
			ledger := newRecoveryTypedLedger(16)
			service, _, topology := newRecoveryTypedService(t, targets, ledger)
			request := durableFaultRequest(t, targets)
			recoveryPlanningHead(t, ledger, service, request, 2)
			ledger.advance(8)
			ledger.failOnce[failing] = 1
			scanner := &recoveryListScanner{list: ledger.list, applied: ledger.appliedIndex}
			first := newTestDurableRequestRecovery(t, topology, service, scanner, nil, 8)
			runRecoveryPasses(t, first, 2)
			if snapshot := first.Snapshot(); ledger.openCount() != 1 ||
				snapshot.Resolved[DurableRequestRecoveryExpired] != 0 || snapshot.Attempts[DurableRequestRecoveryBackground] != 1 {
				t.Fatalf("failed attempt snapshot=%+v open=%d", snapshot, ledger.openCount())
			}
			// The failed driver itself converges on later passes…
			runRecoveryPasses(t, first, 4)
			// …and so would any other: a fresh driver finds nothing left.
			second := newTestDurableRequestRecovery(t, topology, service, scanner, nil, 8)
			runRecoveryPasses(t, second, 4)
			if ledger.openCount() != 0 || first.Snapshot().Resolved[DurableRequestRecoveryExpired] != 1 ||
				second.Snapshot().Attempts[DurableRequestRecoveryBackground] != 0 ||
				ledger.appliedCount(requestledger.OperationRetireExpiredPlanning) != 1 {
				t.Fatalf("first=%+v second=%+v open=%d", first.Snapshot(), second.Snapshot(), ledger.openCount())
			}
			if _, _, err := service.Replay(t.Context(), request.Key); !errors.Is(err, ErrDurableRequestExpired) {
				t.Fatalf("late replay err=%v", err)
			}
		})
	}
}

// TestDurableRequestRecoveryCapacityDemandAdmitsRetry fills a small ledger with
// abandoned requests. A new Create is refused with retryable backpressure and
// signals its ledger range; the demanded pass settles the abandoned requests,
// and the retry is admitted. No wall clock is involved.
func TestDurableRequestRecoveryCapacityDemandAdmitsRetry(t *testing.T) {
	targets := durableFaultTargets(t)
	ledger := newRecoveryTypedLedger(3)
	service, _, topology := newRecoveryTypedService(t, targets, ledger)
	newcomer := durableFaultRequestWith(t, targets, replication.ID128{0x91}, replication.Digest{0x92}, 7)
	newcomerHome, err := service.home(newcomer.Key)
	if err != nil {
		t.Fatal(err)
	}
	// Fill the newcomer's ledger range with abandoned Planning requests.
	filled := 0
	for index := 0; filled < 3 && index < 64; index++ {
		candidate := durableFaultRequestWith(t, targets, replication.ID128{0x93, byte(index)}, replication.Digest{0x94, byte(index)}, 7)
		home, homeErr := service.home(candidate.Key)
		if homeErr != nil || home.Identity != newcomerHome.Identity {
			continue
		}
		recoveryPlanningHead(t, ledger, service, candidate, 0)
		filled++
	}
	if filled != 3 {
		t.Fatalf("filled %d requests in the newcomer's range", filled)
	}
	scanner := &recoveryListScanner{list: ledger.list, applied: ledger.appliedIndex}
	recovery := newTestDurableRequestRecovery(t, topology, service, scanner, nil, 8)
	// A background pass has already observed the abandoned requests once.
	runRecoveryPasses(t, recovery, 1)
	ledger.advance(8)

	if _, err := service.Begin(t.Context(), newcomer); !errors.Is(err, ErrDurableRequestCapacity) {
		t.Fatalf("full ledger admitted: %v", err)
	}
	var demanded replication.Digest
	select {
	case demanded = <-service.RecoveryDemand().Demands():
	default:
		t.Fatal("capacity refusal demanded no pass")
	}
	if demanded != newcomerHome.Identity {
		t.Fatalf("demanded %x, want %x", demanded, newcomerHome.Identity)
	}
	if err := recovery.Demand(t.Context(), demanded); err != nil {
		t.Fatal(err)
	}
	snapshot := recovery.Snapshot()
	if snapshot.Attempts[DurableRequestRecoveryCapacityDemand] != 3 ||
		snapshot.Resolved[DurableRequestRecoveryExpired] != 3 || ledger.openCount() != 0 {
		t.Fatalf("demanded pass snapshot=%+v open=%d", snapshot, ledger.openCount())
	}
	begin, err := service.Begin(t.Context(), newcomer)
	if err != nil || !begin.Created {
		t.Fatalf("retry begin=%+v err=%v", begin, err)
	}
}
