package raftservice_test

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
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
// Faults isolate one voter at a time while the COMMITs run.
func TestInteractiveCommitRF3ConcurrentLoad(t *testing.T) {
	if testing.Short() {
		t.Skip("RF3 concurrent COMMIT load")
	}
	// By default one fault-free and one faulted configuration run once; the
	// environment variable runs all six that many times each.
	iterations, full := 1, false
	if raw := os.Getenv(interactiveLoadIterationsEnvironment); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed <= 0 {
			t.Fatalf("%s=%q: want a positive count", interactiveLoadIterationsEnvironment, raw)
		}
		iterations, full = parsed, true
	}
	for _, lanes := range []int{1, 2, 8} {
		for _, faults := range []bool{false, true} {
			if !full && !(lanes == 2 && !faults || lanes == 8 && faults) {
				continue
			}
			t.Run(fmt.Sprintf("lanes=%d/faults=%t", lanes, faults), func(t *testing.T) {
				for iteration := range iterations {
					t.Run(strconv.Itoa(iteration), func(t *testing.T) {
						runInteractiveCommitRF3Load(t, lanes, faults)
					})
				}
			})
		}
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

func runInteractiveCommitRF3Load(t *testing.T, lanes int, faults bool) {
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
	if faults {
		faultsDone.Add(1)
		go func() {
			defer faultsDone.Done()
			<-startCommits
			for member := 1; ; member = (member + 1) % multiGroupRF3Voters {
				cluster.network.isolate(member)
				select {
				case <-stopFaults:
					cluster.network.heal(member)
					return
				case <-time.After(1500 * time.Millisecond):
				}
				cluster.network.heal(member)
				select {
				case <-stopFaults:
					return
				case <-time.After(time.Second):
				}
			}
		}()
	}

	outcomes := make([]interactiveLoadOutcome, interactiveLoadCommits)
	errs := make([]error, interactiveLoadCommits)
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
			commitCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			err = dtx.Commit(commitCtx)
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
	t.Logf("lanes=%d faults=%t: committed=%d unknown=%d failed=%d before-commit=%d",
		lanes, faults, counts[interactiveLoadCommitted], counts[interactiveLoadUnknown],
		counts[interactiveLoadFailed], counts[interactiveLoadNotAttempted])
	if counts[interactiveLoadCommitted] == 0 && !faults {
		t.Fatal("no COMMIT succeeded: the iteration checks nothing")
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
