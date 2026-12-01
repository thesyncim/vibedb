package gateway

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

type recoveryRoleKey struct{}

// exclusiveRecoveryPins models the execution pin as the serialization point
// that precedes every participant command: the first caller acquires it and
// enters execution (counted, then stops as if its process died after the
// acquire); any other caller meets a live pin held by another controller.
type exclusiveRecoveryPins struct {
	mu        sync.Mutex
	owner     string
	executed  int
	acquirers []string
}

var errRecoveryPinOwnerStopped = errors.New("pin owner stopped after acquiring")

func (pins *exclusiveRecoveryPins) AcquireOrRecover(
	ctx context.Context,
	_ DurableRequestTypedExecutionContext,
) (ReplicatedRoute, executionpin.AcquireCertificate, executionpin.LeaseCertificate, error) {
	role, _ := ctx.Value(recoveryRoleKey{}).(string)
	pins.mu.Lock()
	defer pins.mu.Unlock()
	pins.acquirers = append(pins.acquirers, role)
	if pins.owner == "" {
		pins.owner = role
		pins.executed++
		return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, errRecoveryPinOwnerStopped
	}
	if pins.owner == role {
		return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, errRecoveryPinOwnerStopped
	}
	return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, ErrDurableRequestPinHeld
}

// racingServiceRequests releases the racing client only once the driver is
// inside its Replay on the shipped service.
type racingServiceRequests struct {
	*DurableRequestService
	entered chan struct{}
	once    sync.Once
}

func (requests *racingServiceRequests) Replay(ctx context.Context, key DurableRequestLedgerKey) (DurableRequestOutcome, bool, error) {
	requests.once.Do(func() { close(requests.entered) })
	return requests.DurableRequestService.Replay(context.WithValue(ctx, recoveryRoleKey{}, "driver"), key)
}

// TestDurableRequestRecoveryRacesClientBeforePinOnShippedService abandons a
// request on the shipped service between Create and pin acquisition (Sealed,
// no pin), lets the driver observe it twice, and then starts the client's
// ExecuteBegun only once the driver is inside Replay. Exactly one of them
// reaches execution. The client never gets a definite failure (identity
// conflict, expired, acknowledged) for a request that may have executed: it
// gets either its own outcome or a retryable unresolved error, and the driver
// counts a lost pin race as live, never as resolved. The winner here stops and
// never lets its lease lapse, so a client that lost follows it until its own
// deadline ends and only then reports the outcome unknown.
func TestDurableRequestRecoveryRacesClientBeforePinOnShippedService(t *testing.T) {
	targets := durableFaultTargets(t)
	for iteration := 0; iteration < 30; iteration++ {
		ledger := newRecoveryTypedLedger(16)
		topology := durableFaultTopology(t, targets)
		pins := new(exclusiveRecoveryPins)
		service, err := newDurableRequestService(topology, ledger, typedServiceRunnerStop{}, pins)
		if err != nil {
			t.Fatal(err)
		}
		request := durableFaultRequestWith(t, targets, replication.ID128{0x5e, byte(iteration)},
			replication.Digest{0x6e, byte(iteration)}, 7)
		begin, err := service.Begin(t.Context(), request)
		if err != nil || begin.Head.Phase != requestledger.PhaseSealed {
			t.Fatalf("begin=%+v err=%v", begin, err)
		}
		requests := &racingServiceRequests{DurableRequestService: service, entered: make(chan struct{})}
		scanner := &recoveryListScanner{list: ledger.list, applied: ledger.appliedIndex}
		recovery := newTestDurableRequestRecovery(t, topology, requests, scanner, new(recoveryNoPin), 8)
		runRecoveryPasses(t, recovery, 1)

		var wg sync.WaitGroup
		var clientErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-requests.entered
			ctx, cancel := context.WithTimeout(context.WithValue(t.Context(), recoveryRoleKey{}, "client"), 50*time.Millisecond)
			defer cancel()
			_, clientErr = service.ExecuteBegun(ctx, request, begin)
		}()
		go func() {
			defer wg.Done()
			_ = recovery.Pass(t.Context())
		}()
		wg.Wait()

		pins.mu.Lock()
		executed, owner := pins.executed, pins.owner
		pins.mu.Unlock()
		if executed != 1 {
			t.Fatalf("iteration %d: execution entered %d times", iteration, executed)
		}
		if clientErr == nil || errors.Is(clientErr, ErrDurableRequestConflict) ||
			errors.Is(clientErr, ErrDurableRequestExpired) || errors.Is(clientErr, ErrDurableRequestAcknowledged) {
			t.Fatalf("iteration %d: client got a definite or conflicting result: %v", iteration, clientErr)
		}
		snapshot := recovery.Snapshot()
		if snapshot.Attempts[DurableRequestRecoveryBackground] != 1 || snapshot.Resolved != ([DurableRequestRecoveryOutcomeCount]uint64{}) {
			t.Fatalf("iteration %d: snapshot=%+v", iteration, snapshot)
		}
		if owner == "client" && snapshot.Live == 0 {
			t.Fatalf("iteration %d: driver lost the pin race but did not count it live: %+v", iteration, snapshot)
		}
		// A later retry of the same identity re-reads the same head and
		// executes nothing new: the pin is held by whoever won.
		retryCtx, cancelRetry := context.WithTimeout(context.WithValue(t.Context(), recoveryRoleKey{}, "retry"), 50*time.Millisecond)
		_, _, err = service.Replay(retryCtx, request.Key)
		cancelRetry()
		if err == nil || errors.Is(err, ErrDurableRequestConflict) {
			t.Fatalf("iteration %d: retry err=%v", iteration, err)
		}
		pins.mu.Lock()
		executed = pins.executed
		pins.mu.Unlock()
		if executed != 1 {
			t.Fatalf("iteration %d: retry executed again (%d)", iteration, executed)
		}
	}
}

// TestDurableRequestRecoveryBackToBackDemandsActOnlyOnSettledHeads runs two
// demanded passes back to back with nothing observed before them. The pair
// supplies the two reads, so an abandoned Planning head whose lease expired is
// settled; a Sealed request whose execution pin lease is still live is not
// attempted, because the pin fence, not pacing, protects it.
func TestDurableRequestRecoveryBackToBackDemandsActOnlyOnSettledHeads(t *testing.T) {
	targets := durableFaultTargets(t)
	ledger := newRecoveryTypedLedger(16)
	service, _, topology := newRecoveryTypedService(t, targets, ledger)
	planning := durableFaultRequest(t, targets)
	recoveryPlanningHead(t, ledger, service, planning, 0)
	home, err := service.home(planning.Key)
	if err != nil {
		t.Fatal(err)
	}
	var sealed DurableRequest
	for index := 0; index < 64; index++ {
		candidate := durableFaultRequestWith(t, targets, replication.ID128{0x5f, byte(index)}, replication.Digest{0x6f, byte(index)}, 7)
		if candidateHome, homeErr := service.home(candidate.Key); homeErr == nil && candidateHome.Identity == home.Identity {
			sealed = candidate
			break
		}
	}
	if _, err := service.Begin(t.Context(), sealed); err != nil {
		t.Fatal(err)
	}
	ledger.advance(8)
	execution := typedExecutionFixture(t)
	_, _, route := lifecycleRunnerFixture(t)
	execution, _ = bindTypedExecutionPin(t, execution, route)
	acquire, lease := execution.ExecutionPinAcquire, execution.ExecutionPinLease
	record := executionpin.Record{Status: executionpin.StatusActive, LastOperation: executionpin.OperationAcquire,
		PinID: acquire.PinID, Binding: acquire.Binding, AcquireAuthorityDigest: acquire.AuthorityDigest,
		CurrentAuthorityDigest: lease.AuthorityDigest, AcquireApplied: acquire.Applied,
		AcquireController: acquire.Controller, AcquireControllerEpoch: acquire.ControllerEpoch,
		AcquireLeaseAppliedThrough: acquire.LeaseAppliedThrough, Controller: lease.Controller,
		ControllerEpoch: lease.ControllerEpoch, LeaseAppliedThrough: lease.LeaseAppliedThrough,
		LeaseRevision: lease.Revision, LeaseApplied: lease.Applied,
		LastApplied: acquire.Applied, LastCommandDigest: executionpin.Digest{1}}
	pins := &recoveryPinReader{found: true, apply: record.LeaseAppliedThrough - 1, record: record}
	scanner := &recoveryListScanner{list: ledger.list, applied: ledger.appliedIndex}
	recovery := newTestDurableRequestRecovery(t, topology, service, scanner, pins, 8)
	for demand := 0; demand < 2; demand++ {
		if err := recovery.Demand(t.Context(), home.Identity); err != nil {
			t.Fatal(err)
		}
	}
	snapshot := recovery.Snapshot()
	if snapshot.Attempts[DurableRequestRecoveryCapacityDemand] != 1 ||
		snapshot.Resolved[DurableRequestRecoveryExpired] != 1 || ledger.openCount() != 1 {
		t.Fatalf("snapshot=%+v open=%d", snapshot, ledger.openCount())
	}
}

// TestDurableRequestRecoveryAttemptsEveryCandidateDespiteSlowEntries: the two
// first requests of a page block on every attempt until the range's attempt
// budget runs out. The third request is still attempted within a bounded
// number of passes, because the cursor never passes a candidate that was not
// attempted and requests left waiting are attempted after the others.
func TestDurableRequestRecoveryAttemptsEveryCandidateDespiteSlowEntries(t *testing.T) {
	targets := durableFaultTargets(t)
	topology := durableFaultTopology(t, targets)
	all := recoveryTestEntries(t, targets, 24, requestledger.PhaseSealed)
	// Three requests that share one ledger range, in index order.
	var entries []requestledger.OpenRequest
	for _, identity := range topology.Current().Ranges {
		if selected := recoveryEntriesIn(topology, requestledger.Digest(identity.Identity), all); len(selected) >= 3 {
			slices.SortFunc(selected, func(left, right requestledger.OpenRequest) int {
				order, _ := requestledger.CompareOpenRequestKeys(left.Key, right.Key)
				return order
			})
			entries = selected[:3]
			break
		}
	}
	if len(entries) != 3 {
		t.Fatal("no ledger range holds three test requests")
	}
	slow := map[requestledger.RequestKey]bool{entries[0].Key: true, entries[1].Key: true}
	var mu sync.Mutex
	attempted := make(map[requestledger.RequestKey]int)
	requests := &staticRecoveryRequests{
		replay: func(key DurableRequestLedgerKey) (DurableRequestOutcome, bool, error) {
			mu.Lock()
			attempted[key.RequestKey]++
			mu.Unlock()
			return DurableRequestOutcome{}, true, ErrDurableRequestUnresolved
		},
		head: func(DurableRequestLedgerKey) DurableRequestRecoveryHead {
			return DurableRequestRecoveryHead{Found: true, Phase: requestledger.PhaseSealed, Revision: 5}
		},
	}
	scanner := &recoveryListScanner{list: func(identity requestledger.Digest) []requestledger.OpenRequest {
		return recoveryEntriesIn(topology, identity, entries)
	}}
	blocking := &blockingSlowRequests{staticRecoveryRequests: requests, slow: slow}
	recovery, err := NewDurableRequestRecovery(DurableRequestRecoveryOptions{
		Topology: topology, Requests: blocking, Scanner: scanner, PageSize: 8,
		AttemptTimeout: time.Minute, RangeAttemptBudget: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	for pass := 0; pass < 12; pass++ {
		if err := recovery.Pass(t.Context()); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		done := attempted[entries[2].Key] != 0
		mu.Unlock()
		if done {
			return
		}
	}
	t.Fatalf("the third request was never attempted: %v", attempted)
}

// blockingSlowRequests makes every attempt on a slow request run until its
// deadline, as a request whose participants never answer does.
type blockingSlowRequests struct {
	*staticRecoveryRequests
	slow map[requestledger.RequestKey]bool
}

func (requests *blockingSlowRequests) Replay(ctx context.Context, key DurableRequestLedgerKey) (DurableRequestOutcome, bool, error) {
	if requests.slow[key.RequestKey] {
		requests.staticRecoveryRequests.mu.Lock()
		requests.staticRecoveryRequests.replays++
		requests.staticRecoveryRequests.mu.Unlock()
		<-ctx.Done()
		return DurableRequestOutcome{}, true, ctx.Err()
	}
	return requests.staticRecoveryRequests.Replay(ctx, key)
}

// gatedScanner blocks the first scan of target after arm until release is
// closed.
type gatedScanner struct {
	*recoveryListScanner
	mu      sync.Mutex
	armed   bool
	target  requestledger.Digest
	entered chan struct{}
	release chan struct{}
}

func (scanner *gatedScanner) ScanOpenRequests(ctx context.Context, route ReplicatedRoute, scan ReplicatedOpenRequestScan) (ReplicatedOpenRequestScanResult, error) {
	scanner.mu.Lock()
	armed := scanner.armed && scan.RangeIdentity == scanner.target
	if armed {
		scanner.armed = false
	}
	scanner.mu.Unlock()
	if armed {
		close(scanner.entered)
		<-scanner.release
	}
	return scanner.recoveryListScanner.ScanOpenRequests(ctx, route, scan)
}

// TestDurableRequestRecoveryHonoursDemandOnBusyRange: a demand that arrives
// while a background pass holds its ledger range returns at once, and the
// owning pass runs the demanded pass when it releases the range, without
// waiting for another background tick. The request is attempted exactly
// once.
func TestDurableRequestRecoveryHonoursDemandOnBusyRange(t *testing.T) {
	targets := durableFaultTargets(t)
	topology := durableFaultTopology(t, targets)
	entries := recoveryTestEntries(t, targets, 1, requestledger.PhaseSealed)
	point, _ := requestledger.Home(entries[0].Key)
	home, ok := topology.Current().Home(point)
	if !ok {
		t.Fatal("no home")
	}
	requests := &staticRecoveryRequests{
		replay: func(DurableRequestLedgerKey) (DurableRequestOutcome, bool, error) {
			return DurableRequestOutcome{}, true, ErrDurableRequestUnresolved
		},
		head: func(DurableRequestLedgerKey) DurableRequestRecoveryHead {
			return DurableRequestRecoveryHead{Found: true, Phase: requestledger.PhaseSealed, Revision: 5}
		},
	}
	scanner := &gatedScanner{
		recoveryListScanner: &recoveryListScanner{list: func(identity requestledger.Digest) []requestledger.OpenRequest {
			return recoveryEntriesIn(topology, identity, entries)
		}},
		entered: make(chan struct{}), release: make(chan struct{}),
	}
	recovery := newTestDurableRequestRecovery(t, topology, requests, scanner, nil, 8)
	if err := recovery.Demand(t.Context(), home.Identity); err != nil { // first read
		t.Fatal(err)
	}
	before := scanner.scanCount()
	scanner.mu.Lock()
	scanner.armed, scanner.target = true, requestledger.Digest(home.Identity)
	scanner.mu.Unlock()
	passed := make(chan error, 1)
	go func() { passed <- recovery.Pass(t.Context()) }()
	<-scanner.entered
	// The range is busy: the demand is recorded and returns immediately.
	if err := recovery.Demand(t.Context(), home.Identity); err != nil {
		t.Fatal(err)
	}
	close(scanner.release)
	if err := <-passed; err != nil {
		t.Fatal(err)
	}
	snapshot := recovery.Snapshot()
	// Background pass: one scan per range, the busy range acted (one
	// attempt). Then the pending demand: one more scan of that range.
	if scans := scanner.scanCount() - before; scans != len(topology.Current().Ranges)+1 {
		t.Fatalf("scans after the demand=%d, want %d", scans, len(topology.Current().Ranges)+1)
	}
	if requests.replays != 1 || snapshot.Attempts[DurableRequestRecoveryBackground] != 1 {
		t.Fatalf("replays=%d snapshot=%+v", requests.replays, snapshot)
	}
	// A later demand needs no background tick to act on the pair of reads the
	// pending demand started.
	if err := recovery.Demand(t.Context(), home.Identity); err != nil {
		t.Fatal(err)
	}
	if got := recovery.Snapshot().Attempts[DurableRequestRecoveryCapacityDemand]; got != 1 || requests.replays != 2 {
		t.Fatalf("demand attempts=%d replays=%d", got, requests.replays)
	}
}
