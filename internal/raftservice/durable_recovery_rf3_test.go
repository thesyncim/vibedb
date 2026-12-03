package raftservice_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

// rf3RecoveryInterval is the background pass interval gatewayruntime uses by
// default (its ControllerInterval).
const rf3RecoveryInterval = time.Second

// rf3AbandonCases are the ways a two-group write is abandoned by its client:
//
//   - lost-before-decision: the gateway is lost as it is about to send the
//     commit decision, with both participants prepared.
//   - lost-after-decision: the gateway is lost once the commit decision has
//     committed, before any intent is released.
//   - lost-after-terminal: the gateway is lost once the fused terminal ledger
//     entry (PrepareReleaseComplete) has committed, before its reply arrives;
//     the intents are released and the request has left the open-request
//     index by then, so nothing is left for the driver to settle.
//   - deadline-before-decision: the commit decision stalls, with both
//     participants prepared, until the caller's 8 s deadline expires; the
//     gateway itself stays up, so its renewer renews the pin lease to the
//     full term while the request is in flight.
//   - lost-after-decision-renewed: the commit decision is held until the
//     execution pin's initial lease has been renewed to the full term, then
//     the gateway is lost once the decision has committed.
var rf3AbandonCases = [...]string{
	"lost-before-decision", "lost-after-decision", "lost-after-terminal",
	"deadline-before-decision", "lost-after-decision-renewed",
}

// rf3RecoveryBound is how long after its client gave up an abandoned write
// may hold its intents with the recovery driver running: the execution pin
// lease its holder last held must lapse (at most one lease term after the
// client gave up: the initial term when the holder never renewed, the full
// term when it did), the driver acts on the first pass after that whose
// previous pass read the request unchanged (two intervals), and the attempt
// itself, a pin recovery plus the decision and release proposals, gets
// rf3RecoveryAttempt.
func rf3RecoveryBound(renewed bool) time.Duration {
	term := gateway.DurableRequestExecutionPinInitialTerm
	if renewed {
		term = gateway.DurableRequestExecutionPinTerm
	}
	attempt := rf3RecoveryAttempt
	if raceDetectorEnabled {
		attempt *= 3
	}
	return term + 2*rf3RecoveryInterval + attempt
}

// rf3RecoveryAttempt bounds one recovery attempt's proposals on this
// in-process fixture; measured attempts take about one second. The race
// detector slows the fixture's five parallel clusters several times over, so
// the bound allows three times as long there; the lease term and the driver
// intervals, which are what the test checks, are not scaled.
const rf3RecoveryAttempt = 3 * time.Second

// rf3RecoveryDriver is the production recovery driver running against the
// fixture, with each request's latest recovery attempt kept for a failure
// report.
type rf3RecoveryDriver struct {
	*gateway.DurableRequestRecovery
	requests *rf3RecoveryRequests
	// gateway is the driver's own gateway; a test that moves the catalog
	// publishes the new one to it.
	gateway multiGroupRF3DurableGateway
}

// rf3RecoveryRequests passes the driver's calls through to the durable
// request service and keeps, per request, the latest attempt's error.
type rf3RecoveryRequests struct {
	gateway.DurableRequestRecoveryRequests
	mu       sync.Mutex
	attempts map[requestledger.RequestKey]string
}

func (requests *rf3RecoveryRequests) note(key gateway.DurableRequestLedgerKey, call string, err error) {
	requests.mu.Lock()
	defer requests.mu.Unlock()
	requests.attempts[key.RequestKey] = fmt.Sprintf("%s at %s: %v", call, time.Now().Format("15:04:05.000"), err)
}

func (requests *rf3RecoveryRequests) Replay(
	ctx context.Context, key gateway.DurableRequestLedgerKey,
) (gateway.DurableRequestOutcome, bool, error) {
	outcome, found, err := requests.DurableRequestRecoveryRequests.Replay(ctx, key)
	requests.note(key, "replay", err)
	return outcome, found, err
}

func (requests *rf3RecoveryRequests) SettleUnplanned(
	ctx context.Context, key gateway.DurableRequestLedgerKey, revision uint64,
) (gateway.DurableRequestRecoveryHead, error) {
	head, err := requests.DurableRequestRecoveryRequests.SettleUnplanned(ctx, key, revision)
	requests.note(key, "settle-unplanned", err)
	return head, err
}

// lastAttempt reports the latest recovery attempt on one request.
func (driver rf3RecoveryDriver) lastAttempt(key requestledger.RequestKey) string {
	driver.requests.mu.Lock()
	defer driver.requests.mu.Unlock()
	if attempt, ok := driver.requests.attempts[key]; ok {
		return attempt
	}
	return "never attempted"
}

// startRF3RecoveryDriver runs the production recovery driver against the
// fixture through its own gateway, on the background interval gatewayruntime
// uses, until the test ends.
func startRF3RecoveryDriver(t *testing.T, ctx context.Context, cluster *multiGroupTransactionRF3Cluster,
	snapshot *gateway.Snapshot, ackKey gateway.DurableRequestAckDerivationKey,
) rf3RecoveryDriver {
	t.Helper()
	authority := serviceauthz.Authority{Node: [16]byte{0xa9}, Generation: 1}
	through := newMultiGroupRF3DurableGatewayWithAttempts(t, cluster, snapshot, ackKey, authority, 8)
	requests := &rf3RecoveryRequests{
		DurableRequestRecoveryRequests: through.requests,
		attempts:                       make(map[requestledger.RequestKey]string),
	}
	recovery, err := gateway.NewDurableRequestRecovery(gateway.DurableRequestRecoveryOptions{
		Topology: through.topology, Requests: requests,
		Scanner: through.native, Pins: through.native,
		Logf: t.Logf,
	})
	if err != nil {
		t.Fatal(err)
	}
	// gatewayruntime runs the driver under the gateway's internal authority.
	authorized, err := serviceauthz.WithAuthority(ctx, authority)
	if err != nil {
		t.Fatal(err)
	}
	driverCtx, cancel := context.WithCancel(authorized)
	var done sync.WaitGroup
	done.Add(1)
	go func() {
		defer done.Done()
		ticker := time.NewTicker(rf3RecoveryInterval)
		defer ticker.Stop()
		last := ""
		for {
			select {
			case <-driverCtx.Done():
				return
			case <-ticker.C:
				// A failing pass is logged when its error changes.
				err := recovery.Pass(driverCtx)
				if text := fmt.Sprint(err); err != nil && driverCtx.Err() == nil && text != last {
					t.Logf("recovery pass: %v", err)
					last = text
				} else if err == nil {
					last = ""
				}
			}
		}
	}()
	t.Cleanup(func() {
		cancel()
		done.Wait()
	})
	return rf3RecoveryDriver{DurableRequestRecovery: recovery, requests: requests, gateway: through}
}

// rf3RecoveryFixture issues fresh request identities and rows for repeated
// abandoned-write runs on one cluster.
type rf3RecoveryFixture struct {
	intentConflictRF3
	snapshot *gateway.Snapshot
	ackKey   gateway.DurableRequestAckDerivationKey
	recovery rf3RecoveryDriver
	next     atomic.Uint32
	node     atomic.Uint32
}

func (fixture *rf3RecoveryFixture) freshKey(t testing.TB, ctx context.Context) requestledger.RequestKey {
	t.Helper()
	lane := fixture.next.Add(1)
	key := requestledger.RequestKey{
		Scope:        requestledger.ScopeAuthenticated,
		TenantDigest: requestledger.Digest(sha256.Sum256(fixture.tenant)),
		Principal:    requestledger.PrincipalID{0xc7},
		Request:      requestledger.RequestID{0xd0, byte(lane >> 8), byte(lane)},
		IssuerEpoch:  11, IssuerSequence: 1,
		IssuerLane: requestledger.IssuerLane{0xd0, byte(lane >> 8), byte(lane)},
	}
	fixture.openLane(t, ctx, key)
	return key
}

func (fixture *rf3RecoveryFixture) newGateway(t testing.TB) multiGroupRF3DurableGateway {
	t.Helper()
	node := fixture.node.Add(1)
	return newMultiGroupRF3DurableGatewayWithAttempts(t, fixture.cluster, fixture.snapshot, fixture.ackKey,
		serviceauthz.Authority{Node: [16]byte{0xe0, byte(node >> 8), byte(node)}, Generation: 1}, 8)
}

// pointValue reads one row's committed document at its group's leader; an
// intent over it is reported as such.
func (fixture *rf3RecoveryFixture) pointValue(t testing.TB, ctx context.Context, group int, identifier string) (string, error) {
	t.Helper()
	cluster := fixture.cluster
	key, _ := orderedkey.AppendString(nil, []byte(identifier), orderedkey.Ascending)
	for {
		leader := waitRF3Leader(t, ctx, cluster.owners[:], nil, cluster.groups[group].key)
		state := mustRF3State(t, ctx, cluster.owners[leader], cluster.groups[group].key)
		row, lease, err := cluster.owners[leader].ReadPoint(ctx, raftservice.PointReadRequest{
			Fence: state.Fence(), Relation: 1, Key: key, MinimumApplied: state.Status.Applied,
			MaxValueBytes: replication.MaxMutationValueBytes,
		})
		if lease != nil {
			lease.Release()
		}
		if errors.Is(err, raftmodel.ErrNotLeader) && ctx.Err() == nil {
			continue
		}
		return string(row.Value), err
	}
}

// rf3AbandonedRun is one abandoned write and the later write it blocks.
type rf3AbandonedRun struct {
	// Settled is when the abandoned write's intents were gone and its request
	// left the open-request index; Admitted is when the blocked write applied.
	// Both are measured from the moment the abandoned write's client gave up.
	Settled, Admitted time.Duration
	Refusals          int
	Committed         bool
	// Renewed is whether the abandoned write's gateway renewed its execution
	// pin lease; Bound is the recovery bound for the term it last held.
	Renewed bool
	Bound   time.Duration
}

// pinRecord point-reads an open request's execution pin at the ledger
// group's leader; found is false when the request is not open.
func (fixture *rf3RecoveryFixture) pinRecord(
	t testing.TB, ctx context.Context, key requestledger.RequestKey,
) (record executionpin.Record, found bool) {
	t.Helper()
	open := fixture.openRequests(t, ctx)
	index := slices.IndexFunc(open, func(request requestledger.OpenRequest) bool { return request.Key == key })
	if index < 0 {
		return executionpin.Record{}, false
	}
	pin, err := executionpin.DerivePinIDFromBindingDigest(executionpin.Digest(open[index].PinDigest))
	if err != nil {
		t.Fatalf("pin of open request: %v", err)
	}
	cluster := fixture.cluster
	groupKey := cluster.groups[multiGroupRF3LedgerGroup].key
	for {
		leader := waitRF3Leader(t, ctx, cluster.owners[:], nil, groupKey)
		state := mustRF3State(t, ctx, cluster.owners[leader], groupKey)
		read, lease, err := cluster.owners[leader].ReadExecutionPin(ctx, raftservice.ExecutionPinReadRequest{
			Fence: state.Fence(), Capability: serviceauthz.CapabilityExecutionPin,
			Pin: pin, MinimumApplied: max(uint64(1), state.Status.Applied),
		})
		if lease != nil {
			lease.Release()
		}
		if errors.Is(err, raftmodel.ErrNotLeader) && ctx.Err() == nil {
			continue
		}
		if err != nil {
			t.Fatalf("read execution pin: %v", err)
		}
		return read.Record, read.Found
	}
}

// abandonAndWait abandons a two-group update of fresh rows in the named way,
// never re-executes it, and drives a later one-row update of the same row
// until it applies. Only the recovery driver may settle the abandoned write.
func (fixture *rf3RecoveryFixture) abandonAndWait(t *testing.T, ctx context.Context, mode string) rf3AbandonedRun {
	t.Helper()
	rowA, rowB := fmt.Sprintf("held-%d-a", fixture.next.Load()), fmt.Sprintf("held-%d-b", fixture.next.Load())
	seedKey := fixture.freshKey(t, ctx)
	seed := fixture.newGateway(t)
	if _, err := seed.sql.Execute(fixture.callerContext(t, ctx, seedKey), seedKey, fixture.tenant, []gateway.Query{
		{SQL: `INSERT INTO orders_a VALUES (?)`, Class: gateway.ClassInteractive,
			Params: []shardservice.Param{shardservice.DocumentParam(`{"id":"` + rowA + `","group":0}`)}},
		{SQL: `INSERT INTO orders_b VALUES (?)`, Class: gateway.ClassInteractive,
			Params: []shardservice.Param{shardservice.DocumentParam(`{"id":"` + rowB + `","group":1}`)}},
	}); err != nil {
		t.Fatalf("%s: seed rows: %v", mode, err)
	}
	update := func(table, column, id, value string) gateway.Query {
		return gateway.Query{SQL: `UPDATE ` + table + ` SET ` + column + ` = ? WHERE id = ?`, Class: gateway.ClassInteractive,
			Params: []shardservice.Param{shardservice.StringParam(value), shardservice.StringParam(id)}}
	}
	keyA, keyB := fixture.freshKey(t, ctx), fixture.freshKey(t, ctx)
	lost := fixture.newGateway(t)
	// The client gives up the moment its gateway is lost.
	callerCtx, giveUp := context.WithCancel(fixture.callerContext(t, ctx, keyA))
	defer giveUp()
	lost.client.mu.Lock()
	lost.client.onLost = giveUp
	lost.client.mu.Unlock()
	var stallFired <-chan struct{}
	switch mode {
	case "lost-before-decision":
		lost.client.armLostBeforeDecision()
	case "lost-after-decision":
		lost.client.armLostAfterDecision()
	case "lost-after-terminal":
		lost.client.armLostResponse(requestledger.OperationPrepareReleaseComplete)
	case "deadline-before-decision":
		stallFired = lost.client.armStallBeforeDecision()
		var cancel context.CancelFunc
		callerCtx, cancel = context.WithTimeout(callerCtx, 8*time.Second)
		defer cancel()
	case "lost-after-decision-renewed":
		lost.client.armHoldDecisionForRenewal()
		lost.client.armLostAfterDecision()
	default:
		t.Fatalf("unknown abandonment %q", mode)
	}
	executed := make(chan error, 1)
	go func() {
		_, err := lost.sql.Execute(callerCtx, keyA, fixture.tenant,
			[]gateway.Query{update("orders_a", "v", rowA, "a"), update("orders_b", "v", rowB, "a")})
		executed <- err
	}()
	var errA error
	if stallFired != nil {
		select {
		case <-stallFired:
			// The decision is about to be sent: both participants hold
			// their prepared intents.
			for group, row := range []string{rowA, rowB} {
				if intent, _ := fixture.pointIntent(t, ctx, group, row); !intent {
					t.Fatalf("%s: write A holds no intent on %s when it stalls", mode, row)
				}
			}
		case errA = <-executed:
			t.Fatalf("%s: the stall never fired; write A returned %v", mode, errA)
		}
	}
	errA = <-executed
	gaveUp := time.Now()
	lost.client.mu.Lock()
	hidden, member, lostAt := lost.client.hidden, lost.client.hiddenMember, lost.client.lostAt
	lost.client.mu.Unlock()
	if stallFired == nil {
		if lostAt.IsZero() {
			t.Fatalf("%s: the gateway was never lost; write A returned %v", mode, errA)
		}
		gaveUp = lostAt
	}
	if hidden && member >= 0 {
		// The member that answered the lost reply rejoins: what is measured is
		// recovery, not an election.
		fixture.cluster.network.heal(member)
	}
	if errA == nil {
		t.Fatalf("%s: write A finished although it was abandoned", mode)
	}
	// The fused terminal entry follows the apply-release, so a write lost
	// there has released its intents already: it blocks nobody, and what is
	// checked is that recovery alone closes its request.
	if intent, _ := fixture.pointIntent(t, ctx, 0, rowA); intent != (mode != "lost-after-terminal") {
		t.Fatalf("%s: write A left intent=%t on %s (err %v); last recovery attempt on A: %s",
			mode, intent, rowA, errA, fixture.recovery.lastAttempt(keyA))
	}
	// The term the holder last held is read from A's pin record: renewed
	// when its own lease, at the epoch it acquired, runs past the initial
	// one. A request no longer open (lost after the terminal entry) holds no
	// pin and blocks nobody; it is charged the initial term.
	var run rf3AbandonedRun
	record, found := fixture.pinRecord(t, ctx, keyA)
	if mode != "lost-after-terminal" && (!found || record.Status != executionpin.StatusActive ||
		record.Controller != record.AcquireController || record.ControllerEpoch != record.AcquireControllerEpoch ||
		record.AcquireLeaseExpiry == 0 || record.LeaseExpiry < record.AcquireLeaseExpiry) {
		t.Fatalf("%s: pin found=%t record %+v, want the holder's own active lease", mode, found, record)
	}
	extended := time.Duration(record.LeaseExpiry - record.AcquireLeaseExpiry)
	run.Renewed = found && record.LeaseRevision >= 2 && extended > 0
	run.Bound = rf3RecoveryBound(run.Renewed)
	if mode == "deadline-before-decision" || mode == "lost-after-decision-renewed" {
		// The holder's lease was renewed from the initial term to the full
		// term while the request was in flight.
		if !run.Renewed || !lost.client.renewedPin() || record.LastOperation != executionpin.OperationRenew ||
			extended < gateway.DurableRequestExecutionPinTerm-gateway.DurableRequestExecutionPinInitialTerm {
			t.Fatalf("%s: renewal answered=%t, pin record %+v (lease extended %v past the initial one), want the holder's lease renewed to the %v term",
				mode, lost.client.renewedPin(), record, extended, gateway.DurableRequestExecutionPinTerm)
		}
	}

	other := fixture.newGateway(t)
	deadline := gaveUp.Add(2 * run.Bound)
	for {
		result, err := other.sql.Execute(fixture.callerContext(t, ctx, keyB), keyB, fixture.tenant,
			[]gateway.Query{update("orders_a", "w", rowA, "b")})
		if err == nil {
			if result.Result == nil || result.Result.RowsAffected != 1 {
				t.Fatalf("%s: write B result %+v", mode, result.Result)
			}
			run.Admitted = time.Since(gaveUp)
			break
		}
		if !errors.Is(err, gateway.ErrDurableSQLNotAdmitted) || !errors.Is(err, gateway.ErrReplicatedReadIntentActive) {
			t.Fatalf("%s: write B refused other than by A's intent: %v", mode, err)
		}
		run.Refusals++
		if time.Now().After(deadline) {
			t.Fatalf("%s: write B still refused by A's intent %v after A was abandoned (bound %v); recovery %+v; last attempt on A: %s",
				mode, time.Since(gaveUp), run.Bound, fixture.recovery.Snapshot(), fixture.recovery.lastAttempt(keyA))
		}
		time.Sleep(100 * time.Millisecond)
	}
	if mode == "lost-after-terminal" && run.Refusals != 0 {
		t.Fatalf("%s: write B was refused %d times although A had released its intents", mode, run.Refusals)
	}
	// B's admission means A's intent on the row B updates is gone; A is
	// settled once its other intent is gone and its request is no longer open.
	for {
		intentB, _ := fixture.pointIntent(t, ctx, 1, rowB)
		open := slices.ContainsFunc(fixture.openRequests(t, ctx),
			func(request requestledger.OpenRequest) bool { return request.Key == keyA })
		if !intentB && !open {
			run.Settled = time.Since(gaveUp)
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: write A still open (intent on %s %t, open %t) %v after it was abandoned; last attempt on A: %s",
				mode, rowB, intentB, open, time.Since(gaveUp), fixture.recovery.lastAttempt(keyA))
		}
		time.Sleep(50 * time.Millisecond)
	}
	valueA, errValueA := fixture.pointValue(t, ctx, 0, rowA)
	valueB, errValueB := fixture.pointValue(t, ctx, 1, rowB)
	if errValueA != nil || errValueB != nil {
		t.Fatalf("%s: read settled rows: %v %v", mode, errValueA, errValueB)
	}
	committedA, committedB := strings.Contains(valueA, `"v":"a"`), strings.Contains(valueB, `"v":"a"`)
	if committedA != committedB || !strings.Contains(valueA, `"w":"b"`) {
		t.Fatalf("%s: settled rows disagree: %s %s", mode, valueA, valueB)
	}
	run.Committed = committedA
	return run
}

// TestRF3RecoverySettlesAnAbandonedWriteAndAdmitsTheBlockedOne is the sibling
// of TestRF3UnadmittedWriteWaitsForTheIntentHolder where nobody re-executes
// the abandoned write. For each way in rf3AbandonCases a two-group write is
// abandoned, the production recovery driver alone settles it within the pin
// lease term its gateway last held (initial or full) plus the passes the
// driver needs, the settled rows agree, and a later write its intent refused
// is then admitted.
//
// VIBEDB_RECOVERY_WAIT_RUNS=<n> repeats every case n times (default 1) and
// logs the median and worst time the blocked write waited. Every case of a
// round runs in parallel on its own fresh cluster: a lost gateway's
// execution-pin session is retired only by that gateway, so every run leaves
// session slots the ledger group never reclaims, and the fixture's
// MaxSessions of 32 is exhausted after about eight rounds on one cluster.
// VIBEDB_RECOVERY_SHARED_CLUSTER=1 runs every case one at a time on one
// cluster for every round and shows that exhaustion: every later
// execution-pin acquire is refused with an admission bound.
func TestRF3RecoverySettlesAnAbandonedWriteAndAdmitsTheBlockedOne(t *testing.T) {
	runs := txnHistoryEnvInt(t, "VIBEDB_RECOVERY_WAIT_RUNS", 1)
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(runs)*4*time.Minute+2*time.Minute)
	defer cancel()
	newFixture := func(t *testing.T) *rf3RecoveryFixture {
		fixture := &rf3RecoveryFixture{intentConflictRF3: newIntentConflictRF3(t, ctx)}
		catalog := multiGroupRF3DurableCatalog(t, fixture.cluster)
		fixture.snapshot, fixture.ackKey = catalog.Snapshot, catalog.AckKey
		fixture.recovery = startRF3RecoveryDriver(t, ctx, fixture.cluster, catalog.Snapshot, catalog.AckKey)
		return fixture
	}
	var shared *rf3RecoveryFixture
	if os.Getenv("VIBEDB_RECOVERY_SHARED_CLUSTER") != "" {
		shared = newFixture(t)
	}

	// A failed run does not stop the others: each uses its own rows, and the
	// summary counts the runs that failed. Within a round each case owns its
	// slot of results and failed.
	results := make([][]rf3AbandonedRun, len(rf3AbandonCases))
	failed := make([]int, len(rf3AbandonCases))
	for round := 0; round < runs && ctx.Err() == nil; round++ {
		t.Run(fmt.Sprintf("round-%d", round), func(t *testing.T) {
			for index, mode := range rf3AbandonCases {
				t.Run(mode, func(t *testing.T) {
					fixture := shared
					if fixture == nil {
						// Each case has its own cluster, so cases run in
						// parallel. On the shared cluster they run one at a
						// time: a lost reply cuts a member off, which would
						// stall the other cases' writes.
						t.Parallel()
						fixture = newFixture(t)
					}
					defer func() {
						if t.Failed() {
							failed[index]++
						}
					}()
					results[index] = append(results[index], fixture.abandonAndWait(t, ctx, mode))
				})
			}
		})
	}
	for index, mode := range rf3AbandonCases {
		cases := results[index]
		if len(cases) == 0 {
			t.Logf("%s: no run finished, %d failed", mode, failed[index])
			continue
		}
		admitted := make([]time.Duration, len(cases))
		settled := make([]time.Duration, len(cases))
		committed, renewed := 0, 0
		for i, run := range cases {
			admitted[i], settled[i] = run.Admitted, run.Settled
			if run.Committed {
				committed++
			}
			if run.Renewed {
				renewed++
			}
			if run.Admitted > run.Bound || run.Settled > run.Bound {
				t.Errorf("%s run %d: blocked write admitted after %v, abandoned write settled after %v; bound %v (renewed %t)",
					mode, i, run.Admitted, run.Settled, run.Bound, run.Renewed)
			}
		}
		slices.Sort(admitted)
		slices.Sort(settled)
		t.Logf("%s over %d runs (%d more failed): blocked write admitted after median %v worst %v; abandoned write settled after median %v worst %v; %d committed; %d renewed to the full term",
			mode, len(cases), failed[index], admitted[len(admitted)/2].Round(time.Millisecond), admitted[len(admitted)-1].Round(time.Millisecond),
			settled[len(settled)/2].Round(time.Millisecond), settled[len(settled)-1].Round(time.Millisecond), committed, renewed)
	}
	if shared != nil {
		t.Logf("recovery driver: %+v", shared.recovery.Snapshot())
	}
}
