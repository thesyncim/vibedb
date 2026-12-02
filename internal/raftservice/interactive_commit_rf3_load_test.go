package raftservice_test

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

// interactiveLoadIterationsEnvironment runs every configuration of
// TestInteractiveCommitRF3ConcurrentLoad that many times each.
const interactiveLoadIterationsEnvironment = "VIBEDB_INTERACTIVE_LOAD_ITERATIONS"

// interactiveLoadCommits is the number of concurrent two-group COMMITs one
// iteration runs. Their ids are spaced so the primary keys mix one-, two- and
// three-digit integers in one leaf: the byte order of such keys is not their
// numeric order.
const interactiveLoadCommits = 32

type interactiveLoadOutcome uint8

const (
	// interactiveLoadNotAttempted: the transaction failed before COMMIT.
	interactiveLoadNotAttempted interactiveLoadOutcome = iota
	interactiveLoadCommitted
	interactiveLoadUnknown
	interactiveLoadFailed
)

// TestInteractiveCommitRF3ConcurrentLoad runs concurrent two-group COMMITs
// through one committer and, once recovery has finished every request, checks
// on every replica of both groups, by point reads and by a scan of the
// relation:
//
//   - a COMMIT that returned success has both rows, with its value;
//   - a COMMIT that failed definitely, or a transaction that never reached
//     COMMIT, has neither;
//   - a COMMIT with an unknown outcome has both rows or neither;
//   - the replicas agree, and no other row exists;
//   - every lane's reclamation reaches its admission frontier, so every
//     admitted sequence ended in a terminal, and the number admitted lies
//     between the successes and the COMMITs that may have been admitted.
//
// A fault isolates one voter from its peers while the COMMITs run (the
// gateway still reaches it): either a voter that leads no group, repeatedly,
// or the leader of both groups, once.
func TestInteractiveCommitRF3ConcurrentLoad(t *testing.T) {
	if testing.Short() {
		t.Skip("RF3 concurrent COMMIT load")
	}
	// By default each fault runs once with eight lanes, and the fault-free
	// run uses two; the environment variable runs all nine configurations that
	// many times each.
	iterations, full := 1, false
	if raw := os.Getenv(interactiveLoadIterationsEnvironment); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed <= 0 {
			t.Fatalf("%s=%q: want a positive count", interactiveLoadIterationsEnvironment, raw)
		}
		iterations, full = parsed, true
	}
	for _, lanes := range []int{1, 2, 8} {
		for _, fault := range []interactiveLoadFault{
			interactiveLoadNoFault, interactiveLoadFollowerIsolated, interactiveLoadLeaderIsolated,
		} {
			if !full && !(lanes == 2 && fault == interactiveLoadNoFault ||
				lanes == 8 && fault != interactiveLoadNoFault) {
				continue
			}
			t.Run(fmt.Sprintf("lanes=%d/fault=%s", lanes, fault), func(t *testing.T) {
				for iteration := range iterations {
					t.Run(strconv.Itoa(iteration), func(t *testing.T) {
						runInteractiveCommitRF3Load(t, lanes, fault)
					})
				}
			})
		}
	}
}

type interactiveLoadFault uint8

const (
	interactiveLoadNoFault interactiveLoadFault = iota
	// interactiveLoadFollowerIsolated isolates a voter that leads neither
	// group for 1.5s in every 2.5s while the COMMITs run.
	interactiveLoadFollowerIsolated
	// interactiveLoadLeaderIsolated isolates the voter leading both groups
	// once, for interactiveLoadLeaderIsolation, as the COMMITs start.
	interactiveLoadLeaderIsolated
)

// interactiveLoadCommitDeadline is each COMMIT's deadline.
const interactiveLoadCommitDeadline = 30 * time.Second

// interactiveLoadLeaderIsolation is how long the leader stays isolated: longer
// than an election, shorter than a COMMIT's deadline.
const interactiveLoadLeaderIsolation = 3 * time.Second

// interactiveLoadCommitFloor is the number of COMMITs of one iteration that
// must succeed under fault.
func interactiveLoadCommitFloor(fault interactiveLoadFault) int {
	switch fault {
	case interactiveLoadLeaderIsolated:
		return interactiveLoadCommits
	default:
		return interactiveLoadCommits
	}
}

func (fault interactiveLoadFault) String() string {
	switch fault {
	case interactiveLoadFollowerIsolated:
		return "follower"
	case interactiveLoadLeaderIsolated:
		return "leader"
	default:
		return "none"
	}
}

func interactiveLoadLaneIdentity(t *testing.T) gateway.InteractiveCommitLaneIdentity {
	t.Helper()
	identity := gateway.InteractiveCommitLaneIdentity{
		Scope:        requestledger.ScopeAuthenticated,
		TenantDigest: requestledger.Digest(sha256.Sum256(interactiveRF3Tenant)),
		Principal:    interactiveRF3Principal, IssuerEpoch: 1,
	}
	if _, err := rand.Read(identity.IssuerLane[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := rand.Read(identity.RequestSecret[:]); err != nil {
		t.Fatal(err)
	}
	return identity
}

func interactiveLoadID(index int) string { return fmt.Sprintf("mix-%d", index*13) }

// interactiveLoadKey is the primary-key encoding of id in the fixture tables.
func interactiveLoadKey(id string) string { return "@" + id + "\x00\x00" }

func runInteractiveCommitRF3Load(t *testing.T, lanes int, fault interactiveLoadFault) {
	ctx, a, b, cluster := newInteractiveRF3Pair(t)
	quiesce, cancel := context.WithTimeout(context.WithoutCancel(ctx), 25*time.Minute)
	defer cancel()
	identities := make([]gateway.InteractiveCommitLaneIdentity, lanes)
	for slot := range identities {
		identities[slot] = interactiveLoadLaneIdentity(t)
	}
	reader, err := gateway.NewReplicatedKeyReader(gateway.ReplicatedKeyReaderOptions{
		Catalog: a.catalog, Executor: a.native,
	})
	if err != nil {
		t.Fatal(err)
	}
	committer, err := gateway.NewInteractiveCommitter(gateway.InteractiveCommitterOptions{
		Requests: a.sql, Reader: reader, Tenant: interactiveRF3Tenant, Lanes: lanes,
		OpenLane: func(_ context.Context, slot int) (gateway.InteractiveCommitLaneIdentity, error) {
			return identities[slot], nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(committer.Close)
	a.committer = committer

	// Statements run first; the COMMITs start together, and the faults with
	// them, so every fault lands on the commit path.
	stopFaults, startCommits := make(chan struct{}), make(chan struct{})
	var faultsDone, statementsDone sync.WaitGroup
	// isolated and healed bound the leader's isolation; they are read after
	// faultsDone.
	var isolated, healed time.Time
	var leaders [2]int
	for group := range leaders {
		leaders[group] = waitRF3Leader(t, ctx, cluster.owners[:], nil, cluster.groups[group].key)
	}
	if leaders[0] != leaders[1] {
		t.Fatalf("groups are led by members %d and %d; the faults assume one leader", leaders[0], leaders[1])
	}
	switch fault {
	case interactiveLoadFollowerIsolated:
		follower := (leaders[0] + 1) % multiGroupRF3Voters
		faultsDone.Add(1)
		go func() {
			defer faultsDone.Done()
			<-startCommits
			for {
				cluster.network.isolate(follower)
				select {
				case <-stopFaults:
					cluster.network.heal(follower)
					return
				case <-time.After(1500 * time.Millisecond):
				}
				cluster.network.heal(follower)
				select {
				case <-stopFaults:
					return
				case <-time.After(time.Second):
				}
			}
		}()
	case interactiveLoadLeaderIsolated:
		faultsDone.Add(1)
		go func() {
			defer faultsDone.Done()
			<-startCommits
			isolated = time.Now()
			cluster.network.isolate(leaders[0])
			select {
			case <-stopFaults:
			case <-time.After(interactiveLoadLeaderIsolation):
			}
			cluster.network.heal(leaders[0])
			healed = time.Now()
		}()
	}

	outcomes := make([]interactiveLoadOutcome, interactiveLoadCommits)
	errs := make([]error, interactiveLoadCommits)
	started, finished := make([]time.Time, interactiveLoadCommits), make([]time.Time, interactiveLoadCommits)
	var commits sync.WaitGroup
	for index := range interactiveLoadCommits {
		commits.Add(1)
		statementsDone.Add(1)
		go func() {
			defer commits.Done()
			id := interactiveLoadID(index)
			dtx, err := a.planner.BeginDistributedTx(ctx, a.committer, driver.TxOptions{})
			if err != nil {
				errs[index] = err
				statementsDone.Done()
				return
			}
			for _, table := range []string{"orders_a", "orders_b"} {
				if _, err := dtx.ExecSQL(ctx, fmt.Sprintf(
					`INSERT INTO %s (id, n) VALUES ('%s', %d)`, table, id, index), nil); err != nil {
					_ = dtx.Rollback(ctx)
					errs[index] = err
					statementsDone.Done()
					return
				}
			}
			statementsDone.Done()
			<-startCommits
			commitCtx, cancel := context.WithTimeout(ctx, interactiveLoadCommitDeadline)
			defer cancel()
			started[index] = time.Now()
			err = dtx.Commit(commitCtx)
			finished[index] = time.Now()
			errs[index] = err
			switch {
			case err == nil:
				outcomes[index] = interactiveLoadCommitted
			case errors.Is(err, durable.ErrCommitOutcomeUnknown):
				outcomes[index] = interactiveLoadUnknown
			default:
				outcomes[index] = interactiveLoadFailed
			}
		}()
	}
	statementsDone.Wait()
	close(startCommits)
	commits.Wait()
	close(stopFaults)
	faultsDone.Wait()

	var counts [4]int
	for index, outcome := range outcomes {
		counts[outcome]++
		if outcome != interactiveLoadCommitted {
			t.Logf("%s: outcome %d: %.160v", interactiveLoadID(index), outcome, errs[index])
		}
	}
	t.Logf("lanes=%d fault=%s: committed=%d unknown=%d failed=%d before-commit=%d",
		lanes, fault, counts[interactiveLoadCommitted], counts[interactiveLoadUnknown],
		counts[interactiveLoadFailed], counts[interactiveLoadNotAttempted])
	latencies := make([]time.Duration, 0, interactiveLoadCommits)
	for index := range started {
		if !started[index].IsZero() {
			latencies = append(latencies, finished[index].Sub(started[index]))
		}
	}
	slices.Sort(latencies)
	if len(latencies) != 0 {
		t.Logf("COMMIT latency min=%v p50=%v max=%v", latencies[0], latencies[len(latencies)/2], latencies[len(latencies)-1])
	}
	if fault == interactiveLoadLeaderIsolated {
		t.Logf("leader isolated for %v", healed.Sub(isolated))
		for index, outcome := range outcomes {
			// An unknown outcome is allowed only for a COMMIT that was in
			// flight while the leader was isolated.
			if outcome == interactiveLoadUnknown && (started[index].After(healed) || finished[index].Before(isolated)) {
				t.Errorf("COMMIT %d is unknown but ran outside the isolation (%v..%v, isolated %v..%v)",
					index, started[index], finished[index], isolated, healed)
			}
		}
	} else if counts[interactiveLoadUnknown] != 0 {
		t.Errorf("lanes=%d fault=%s: %d unknown outcomes", lanes, fault, counts[interactiveLoadUnknown])
	}
	if counts[interactiveLoadCommitted] < interactiveLoadCommitFloor(fault) {
		t.Errorf("lanes=%d fault=%s: %d of %d COMMITs succeeded, floor %d",
			lanes, fault, counts[interactiveLoadCommitted], interactiveLoadCommits, interactiveLoadCommitFloor(fault))
	}

	interactiveLoadQuiesce(t, quiesce, b)
	for group, table := range []string{"orders_a", "orders_b"} {
		replicas := interactiveLoadReplicaRows(t, quiesce, cluster, group)
		for member, rows := range replicas {
			for key := range rows.scan {
				found := false
				for index := range interactiveLoadCommits {
					found = found || key == interactiveLoadKey(interactiveLoadID(index))
				}
				if !found {
					t.Errorf("%s member %d: unexpected row %q", table, member, key)
				}
			}
		}
		for index, outcome := range outcomes {
			key := interactiveLoadKey(interactiveLoadID(index))
			for member, rows := range replicas {
				point, scanned := rows.point[key], rows.scan[key]
				if point != scanned {
					t.Errorf("%s member %d %q: point read %q, scan %q", table, member, key, point, scanned)
				}
				present := scanned != ""
				switch outcome {
				case interactiveLoadCommitted:
					if !present {
						t.Errorf("%s member %d: COMMIT %d succeeded but %q is absent", table, member, index, key)
					}
				case interactiveLoadFailed, interactiveLoadNotAttempted:
					if present {
						t.Errorf("%s member %d: transaction %d failed definitely but %q exists", table, member, index, key)
					}
				}
				if replicas[0].scan[key] != scanned {
					t.Errorf("%s %q: member 0 has %q, member %d has %q", table, key, replicas[0].scan[key], member, scanned)
				}
			}
		}
	}
	// An unknown outcome is all or nothing across the two groups.
	groupA := interactiveLoadReplicaRows(t, quiesce, cluster, 0)[0].scan
	groupB := interactiveLoadReplicaRows(t, quiesce, cluster, 1)[0].scan
	for index, outcome := range outcomes {
		key := interactiveLoadKey(interactiveLoadID(index))
		if (groupA[key] != "") != (groupB[key] != "") {
			t.Errorf("transaction %d (outcome %d): orders_a present=%t, orders_b present=%t",
				index, outcome, groupA[key] != "", groupB[key] != "")
		}
	}

	// Every admitted sequence ends in a terminal: reclamation acknowledges and
	// collects terminals only, so it reaches each lane's admission frontier
	// exactly when none is left open.
	admitted := uint64(0)
	deadline := time.Now().Add(2 * time.Minute)
	for {
		err := a.committer.ReclaimLanes(quiesce)
		admitted = 0
		complete := err == nil
		for _, identity := range identities {
			status, statusErr := a.requests.IssuerLaneStatus(quiesce, identity.Key(1))
			if statusErr != nil {
				complete = false
				err = errors.Join(err, statusErr)
				continue
			}
			admitted += status.AdmittedSequence
			complete = complete && status.HighwaterSequence == status.AdmittedSequence
		}
		if complete {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("lanes did not reclaim to their admission frontier: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	mayBeAdmitted := uint64(counts[interactiveLoadCommitted] + counts[interactiveLoadUnknown] + counts[interactiveLoadFailed])
	if admitted < uint64(counts[interactiveLoadCommitted]) || admitted > mayBeAdmitted {
		t.Errorf("lanes admitted %d sequences; %d COMMITs succeeded and at most %d could have been admitted",
			admitted, counts[interactiveLoadCommitted], mayBeAdmitted)
	}
}

// interactiveLoadQuiesce runs gateway g's recovery until the ledger has no
// open request.
func interactiveLoadQuiesce(t *testing.T, ctx context.Context, g *interactiveRF3Gateway) {
	t.Helper()
	// One recovery pass drives open requests one at a time; under -race a
	// load iteration leaves twenty and each can take tens of seconds.
	deadline := time.Now().Add(20 * time.Minute)
	for {
		open, err := interactiveLoadOpenRequests(ctx, g)
		if err == nil && open == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d open requests remain (%v); recovery %+v", open, err, g.recovery.Snapshot())
		}
		_ = g.recovery.Pass(ctx)
		time.Sleep(50 * time.Millisecond)
	}
}

func interactiveLoadOpenRequests(ctx context.Context, g *interactiveRF3Gateway) (int, error) {
	open := 0
	for _, ledgerRange := range g.topology.Current().Ranges {
		page, err := g.native.ScanOpenRequests(ctx, ledgerRange.Route, gateway.ReplicatedOpenRequestScan{
			RangeIdentity: requestledger.Digest(ledgerRange.Identity), Limit: 64, MinimumApplied: 1,
		})
		if err != nil {
			return 0, err
		}
		open += len(page.Requests)
	}
	return open, nil
}

type interactiveLoadRows struct {
	// point and scan map each expected key to its value as one replica's
	// point read and relation scan see it; a missing row is "".
	point map[string]string
	scan  map[string]string
}

// interactiveLoadReplicaRows reads the fixture relation of group on every
// voter at one linearizable floor: a scan of the whole relation and a point
// read of every key the load may have written.
func interactiveLoadReplicaRows(
	t *testing.T, ctx context.Context, cluster *multiGroupTransactionRF3Cluster, group int,
) [multiGroupRF3Voters]interactiveLoadRows {
	t.Helper()
	key := cluster.groups[group].key
	var floor uint64
	for attempt := 0; ; attempt++ {
		leader := waitRF3Leader(t, ctx, cluster.owners[:], nil, key)
		state := mustRF3State(t, ctx, cluster.owners[leader], key)
		barrier, err := cluster.owners[leader].ReadLinearizableBarrier(ctx, raftservice.LinearizableBarrierRequest{
			Fence: state.Fence(), Capability: serviceauthz.CapabilityDataRead,
		})
		if err == nil {
			floor = barrier.MinimumApplied
			break
		}
		if attempt == 20 {
			t.Fatalf("group %d barrier: %v", group, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	var out [multiGroupRF3Voters]interactiveLoadRows
	for member := range multiGroupRF3Voters {
		var cut raftservice.LinearizableDataReadCut
		readAppliedFloor(t, ctx, cluster.owners[member], key, floor, &cut)
		snapshot, ok := cut.Data().Relation(replication.RelationID(1))
		if !ok {
			_ = cut.Close()
			t.Fatalf("group %d member %d: no relation 1 in the cut", group, member)
		}
		rows := interactiveLoadRows{point: map[string]string{}, scan: map[string]string{}}
		if err := snapshot.RangeRaw(func(k, v []byte) error {
			rows.scan[string(k)] = string(v)
			return nil
		}); err != nil {
			_ = cut.Close()
			t.Fatalf("group %d member %d scan: %v", group, member, err)
		}
		for index := range interactiveLoadCommits {
			k := interactiveLoadKey(interactiveLoadID(index))
			value, found, err := snapshot.AppendRaw(nil, []byte(k))
			if err != nil {
				_ = cut.Close()
				t.Fatalf("group %d member %d point %q: %v", group, member, k, err)
			}
			if found {
				rows.point[k] = string(value)
			}
		}
		if err := cut.Close(); err != nil {
			t.Fatal(err)
		}
		out[member] = rows
	}
	return out
}
