package gateway

import (
	"context"
	"errors"
	"sync"
	"testing"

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
// counts a lost pin race as live, never as resolved.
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
			_, clientErr = service.ExecuteBegun(context.WithValue(t.Context(), recoveryRoleKey{}, "client"), request, begin)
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
		if _, _, err := service.Replay(context.WithValue(t.Context(), recoveryRoleKey{}, "retry"), request.Key); err == nil ||
			errors.Is(err, ErrDurableRequestConflict) {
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
