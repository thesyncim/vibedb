package raftservice_test

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

var (
	interactiveRF3Tenant    = []byte("interactive-rf3-tenant")
	interactiveRF3Principal = requestledger.PrincipalID{0xc7}
)

// interactiveRF3Gateway is one gateway process: its own replicated
// executor, durable request service, committer with its own issuer lanes, and
// recovery driver, sharing only the RF3 cluster with other gateways.
type interactiveRF3Gateway struct {
	multiGroupRF3DurableGateway
	committer      *gateway.InteractiveCommitter
	recovery       *gateway.DurableRequestRecovery
	lanesOpened    atomic.Int64
	laneIdentities [2]gateway.InteractiveCommitLaneIdentity
	reclaimEvery   int
	pinnedTail     int
}

// newCommitter builds a committer over the gateway's lanes, as a gateway
// restart does: the same persisted lanes, sequences read from the ledger.
func (g *interactiveRF3Gateway) newCommitter(t *testing.T, reader gateway.InteractiveReader) *gateway.InteractiveCommitter {
	t.Helper()
	committer, err := gateway.NewInteractiveCommitter(gateway.InteractiveCommitterOptions{
		Requests: g.sql, Reader: reader, Tenant: interactiveRF3Tenant, Lanes: len(g.laneIdentities),
		ReclaimEvery: g.reclaimEvery, PinnedTail: g.pinnedTail,
		OpenLane: func(_ context.Context, slot int) (gateway.InteractiveCommitLaneIdentity, error) {
			g.lanesOpened.Add(1)
			return g.laneIdentities[slot], nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(committer.Close)
	return committer
}

func newInteractiveRF3Gateway(
	t *testing.T, cluster *multiGroupTransactionRF3Cluster, fixtureSnapshot *gateway.Snapshot,
	ackKey gateway.DurableRequestAckDerivationKey, principal serviceauthz.Authority,
) *interactiveRF3Gateway {
	t.Helper()
	g := &interactiveRF3Gateway{multiGroupRF3DurableGateway: newMultiGroupRF3DurableGatewayWithAttempts(
		t, cluster, fixtureSnapshot, ackKey, principal, 3)}
	reader, err := gateway.NewReplicatedKeyReader(gateway.ReplicatedKeyReaderOptions{
		Catalog: g.catalog, Executor: g.native,
	})
	if err != nil {
		t.Fatal(err)
	}
	// The lane identities stand in for the gateway's persisted lane store:
	// every open of a slot returns the same lane.
	for slot := range g.laneIdentities {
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
		g.laneIdentities[slot] = identity
	}
	g.committer = g.newCommitter(t, reader)
	g.recovery, err = gateway.NewDurableRequestRecovery(gateway.DurableRequestRecoveryOptions{
		Topology: g.topology, Requests: g.requests, Scanner: g.native, Pins: g.native,
		RoutingVersion: func() uint64 { return g.catalog.Current().Generation() },
	})
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func (g *interactiveRF3Gateway) begin(t *testing.T, ctx context.Context, opts driver.TxOptions) *gateway.DistributedTxSession {
	t.Helper()
	dtx, err := g.planner.BeginDistributedTx(ctx, g.committer, opts)
	if err != nil {
		t.Fatal(err)
	}
	return dtx
}

func interactiveRF3Exec(t *testing.T, ctx context.Context, dtx *gateway.DistributedTxSession, format string, args ...any) {
	t.Helper()
	if _, err := dtx.ExecSQL(ctx, fmt.Sprintf(format, args...), nil); err != nil {
		t.Fatalf("%s: %v", fmt.Sprintf(format, args...), err)
	}
}

// interactiveRF3Read reads n of one row by primary key inside dtx.
func interactiveRF3Read(t *testing.T, ctx context.Context, dtx *gateway.DistributedTxSession, table, id string) (int64, bool, error) {
	t.Helper()
	text := fmt.Sprintf(`SELECT n FROM %s WHERE id = '%s'`, table, id)
	statement, err := sqlast.ParseStatement(text)
	if err != nil {
		t.Fatal(err)
	}
	compiled, err := query.PrepareParsedStatement(text, statement.Select)
	if err != nil {
		t.Fatal(err)
	}
	cursor, release, err := dtx.QueryPrepared(ctx, compiled, statement.Select, nil, query.ExecOptions{
		ResultRows: -1, ResultBytes: -1, IntermediateBytes: -1,
	})
	if err != nil {
		return 0, false, err
	}
	defer func() { _ = release() }()
	if !cursor.Next() {
		return 0, false, nil
	}
	n, ok := cursor.Cell(0).Int64()
	if !ok {
		t.Fatalf("%s: n is not an integer", text)
	}
	return n, true, nil
}

func mustInteractiveRF3Read(t *testing.T, ctx context.Context, dtx *gateway.DistributedTxSession, table, id string) int64 {
	t.Helper()
	n, found, err := interactiveRF3Read(t, ctx, dtx, table, id)
	if err != nil || !found {
		t.Fatalf("read %s/%s found=%v err=%v", table, id, found, err)
	}
	return n
}

// committedValue reads one row in its own read-only transaction.
func (g *interactiveRF3Gateway) committedValue(t *testing.T, ctx context.Context, table, id string) (int64, bool) {
	t.Helper()
	dtx := g.begin(t, ctx, driver.TxOptions{ReadOnly: true})
	defer func() { _ = dtx.Rollback(ctx) }()
	n, found, err := interactiveRF3Read(t, ctx, dtx, table, id)
	if err != nil {
		t.Fatalf("read %s/%s: %v", table, id, err)
	}
	return n, found
}

func requireConflict(t *testing.T, what string, err error) {
	t.Helper()
	if !errors.Is(err, driver.ErrTransactionConflict) || errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("%s: err=%v, want a definite serialization failure (40001)", what, err)
	}
}

func newInteractiveRF3Pair(t *testing.T) (context.Context, *interactiveRF3Gateway, *interactiveRF3Gateway, *multiGroupTransactionRF3Cluster) {
	t.Helper()
	cluster := newMultiGroupRF3Cluster(t, multiGroupRF3MaxGroups)
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	t.Cleanup(cancel)
	for group := 0; group < cluster.groupCount; group++ {
		if err := cluster.owners[0].Campaign(ctx, cluster.groups[group].key); err != nil {
			t.Fatalf("campaign group %d: %v", group, err)
		}
		waitRF3Leader(t, ctx, cluster.owners[:], nil, cluster.groups[group].key)
	}
	fixture := multiGroupRF3DurableCatalog(t, cluster)
	a := newInteractiveRF3Gateway(t, cluster, fixture.Snapshot, fixture.AckKey,
		serviceauthz.Authority{Node: [16]byte{0xa7}, Generation: 1})
	b := newInteractiveRF3Gateway(t, cluster, fixture.Snapshot, fixture.AckKey,
		serviceauthz.Authority{Node: [16]byte{0xb7}, Generation: 1})
	caller, err := serviceauthz.WithAuthority(ctx, serviceauthz.Authority{
		Node: [16]byte(interactiveRF3Principal), Generation: cluster.route(0).Command.ActivePolicyGeneration,
	})
	if err != nil {
		t.Fatal(err)
	}
	return caller, a, b, cluster
}

func (g *interactiveRF3Gateway) requireNoOpenRequests(t *testing.T, ctx context.Context) {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for {
		open := g.openRequests(t, ctx)
		if open == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d open requests remain; recovery %+v", open, g.recovery.Snapshot())
		}
		if err := g.recovery.Pass(ctx); err != nil && ctx.Err() != nil {
			t.Fatalf("recovery pass: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// openRequests counts the ledger's open-request index across every range.
func (g *interactiveRF3Gateway) openRequests(t *testing.T, ctx context.Context) int {
	t.Helper()
	open := 0
	for _, ledgerRange := range g.topology.Current().Ranges {
		page, err := g.native.ScanOpenRequests(ctx, ledgerRange.Route, gateway.ReplicatedOpenRequestScan{
			RangeIdentity: requestledger.Digest(ledgerRange.Identity), Limit: 64, MinimumApplied: 1,
		})
		if err != nil {
			t.Fatalf("scan open requests: %v", err)
		}
		open += len(page.Requests)
	}
	return open
}

// TestInteractiveCommitRF3IsolationAcrossGateways runs interactive
// transactions through two independent gateways on one real RF3 cluster with
// a replicated request ledger, and pins what each isolation level gives.
func TestInteractiveCommitRF3IsolationAcrossGateways(t *testing.T) {
	ctx, a, b, _ := newInteractiveRF3Pair(t)

	seed := a.begin(t, ctx, driver.TxOptions{})
	interactiveRF3Exec(t, ctx, seed, `INSERT INTO orders_a (id, n) VALUES ('acct', 100)`)
	interactiveRF3Exec(t, ctx, seed, `INSERT INTO orders_b (id, n) VALUES ('acct', 100)`)
	if err := seed.Commit(ctx); err != nil {
		t.Fatalf("seed commit across two groups: %v", err)
	}
	if n, ok := b.committedValue(t, ctx, "orders_a", "acct"); !ok || n != 100 {
		t.Fatalf("gateway B reads orders_a=%d found=%v", n, ok)
	}

	t.Run("ReadCommittedLostUpdateAborts", func(t *testing.T) {
		txA := a.begin(t, ctx, driver.TxOptions{})
		interactiveRF3Exec(t, ctx, txA, `UPDATE orders_a SET n = n + 1 WHERE id = 'acct'`)
		txB := b.begin(t, ctx, driver.TxOptions{})
		interactiveRF3Exec(t, ctx, txB, `UPDATE orders_a SET n = n + 10 WHERE id = 'acct'`)
		if err := txB.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		requireConflict(t, "gateway A commit over gateway B's update", txA.Commit(ctx))
		if n, _ := a.committedValue(t, ctx, "orders_a", "acct"); n != 110 {
			t.Fatalf("orders_a = %d, want 110", n)
		}
	})

	t.Run("ConcurrentInsertOfOneKeyIsAUniqueViolation", func(t *testing.T) {
		// Both inserts see the key absent; the loser's PutAbsent is refused by
		// the shard as a duplicate key (23505), not a serialization failure.
		txA := a.begin(t, ctx, driver.TxOptions{})
		interactiveRF3Exec(t, ctx, txA, `INSERT INTO orders_a (id, n) VALUES ('dup', 1)`)
		interactiveRF3Exec(t, ctx, txA, `INSERT INTO orders_b (id, n) VALUES ('dup', 1)`)
		txB := b.begin(t, ctx, driver.TxOptions{})
		interactiveRF3Exec(t, ctx, txB, `INSERT INTO orders_b (id, n) VALUES ('dup', 2)`)
		if err := txB.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		err := txA.Commit(ctx)
		var refusal *gateway.ReplicatedDataRefusalError
		if !errors.As(err, &refusal) || refusal.SQLState() != "23505" ||
			errors.Is(err, driver.ErrTransactionConflict) {
			t.Fatalf("commit over a concurrently inserted key: err=%v, want 23505", err)
		}
		if _, found := b.committedValue(t, ctx, "orders_a", "dup"); found {
			t.Fatal("the refused commit wrote its other group")
		}
		// A changed digest of a written row stays a serialization failure;
		// ReadCommittedLostUpdateAborts pins that case.
	})

	t.Run("ReadCommittedStatementReadsLatest", func(t *testing.T) {
		txA := a.begin(t, ctx, driver.TxOptions{})
		if n := mustInteractiveRF3Read(t, ctx, txA, "orders_a", "acct"); n != 110 {
			t.Fatalf("first read = %d", n)
		}
		txB := b.begin(t, ctx, driver.TxOptions{})
		interactiveRF3Exec(t, ctx, txB, `UPDATE orders_a SET n = n + 10 WHERE id = 'acct'`)
		if err := txB.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if n := mustInteractiveRF3Read(t, ctx, txA, "orders_a", "acct"); n != 120 {
			t.Fatalf("READ COMMITTED re-read = %d, want 120", n)
		}
		interactiveRF3Exec(t, ctx, txA, `UPDATE orders_a SET n = n + 1 WHERE id = 'acct'`)
		if err := txA.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if n, _ := b.committedValue(t, ctx, "orders_a", "acct"); n != 121 {
			t.Fatalf("orders_a = %d, want 121", n)
		}
	})

	t.Run("SerializableWriteSkewAcrossGroupsNeverCommitsBoth", func(t *testing.T) {
		t1 := a.begin(t, ctx, driver.TxOptions{Isolation: driver.IsolationSerializable})
		t2 := b.begin(t, ctx, driver.TxOptions{Isolation: driver.IsolationSerializable})
		_ = mustInteractiveRF3Read(t, ctx, t1, "orders_a", "acct")
		_ = mustInteractiveRF3Read(t, ctx, t2, "orders_b", "acct")
		interactiveRF3Exec(t, ctx, t1, `UPDATE orders_b SET n = 99 WHERE id = 'acct'`)
		interactiveRF3Exec(t, ctx, t2, `UPDATE orders_a SET n = 88 WHERE id = 'acct'`)
		if err := t1.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		requireConflict(t, "second write-skew commit", t2.Commit(ctx))
		na, _ := b.committedValue(t, ctx, "orders_a", "acct")
		nb, _ := b.committedValue(t, ctx, "orders_b", "acct")
		if na != 121 || nb != 99 {
			t.Fatalf("after write skew orders_a=%d orders_b=%d, want 121 and 99", na, nb)
		}
	})

	t.Run("ReadCommittedWriteSkewCommitsBoth", func(t *testing.T) {
		t1 := a.begin(t, ctx, driver.TxOptions{})
		t2 := b.begin(t, ctx, driver.TxOptions{})
		_ = mustInteractiveRF3Read(t, ctx, t1, "orders_a", "acct")
		_ = mustInteractiveRF3Read(t, ctx, t2, "orders_b", "acct")
		interactiveRF3Exec(t, ctx, t1, `UPDATE orders_b SET n = 98 WHERE id = 'acct'`)
		interactiveRF3Exec(t, ctx, t2, `UPDATE orders_a SET n = 87 WHERE id = 'acct'`)
		if err := t1.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if err := t2.Commit(ctx); err != nil {
			t.Fatalf("READ COMMITTED write skew: %v", err)
		}
	})

	t.Run("ReadOnlyReadCommittedCommitTouchesNoShard", func(t *testing.T) {
		tx := a.begin(t, ctx, driver.TxOptions{})
		_ = mustInteractiveRF3Read(t, ctx, tx, "orders_a", "acct")
		before := len(a.client.proposalTrace())
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if after := len(a.client.proposalTrace()); after != before {
			t.Fatalf("read-only READ COMMITTED COMMIT made %d ledger proposals", after-before)
		}
	})

	t.Run("SerializableReadOnlyCommitValidates", func(t *testing.T) {
		unchanged := a.begin(t, ctx, driver.TxOptions{Isolation: driver.IsolationSerializable, ReadOnly: true})
		_ = mustInteractiveRF3Read(t, ctx, unchanged, "orders_a", "acct")
		_ = mustInteractiveRF3Read(t, ctx, unchanged, "orders_b", "acct")
		before := len(a.client.proposalTrace())
		if err := unchanged.Commit(ctx); err != nil {
			t.Fatalf("check-only commit over unchanged reads: %v", err)
		}
		if len(a.client.proposalTrace()) == before {
			t.Fatal("read-only SERIALIZABLE COMMIT submitted no request")
		}

		tx := a.begin(t, ctx, driver.TxOptions{Isolation: driver.IsolationSerializable, ReadOnly: true})
		_ = mustInteractiveRF3Read(t, ctx, tx, "orders_a", "acct")
		_, found, err := interactiveRF3Read(t, ctx, tx, "orders_b", "missing")
		if err != nil || found {
			t.Fatalf("absent read found=%v err=%v", found, err)
		}
		writer := b.begin(t, ctx, driver.TxOptions{})
		interactiveRF3Exec(t, ctx, writer, `INSERT INTO orders_b (id, n) VALUES ('missing', 1)`)
		if err := writer.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		requireConflict(t, "check-only commit over a changed read", tx.Commit(ctx))
	})

	a.requireNoOpenRequests(t, ctx)
	b.requireNoOpenRequests(t, ctx)
	if a.lanesOpened.Load() > 2 || b.lanesOpened.Load() > 2 {
		t.Fatalf("lanes opened: A=%d B=%d, want at most the pool size", a.lanesOpened.Load(), b.lanesOpened.Load())
	}
}

// TestInteractiveCommitRF3AbandonedCoordinatorIsFinishedByAnotherGateway
// stops the coordinating gateway after its COMMIT's ledger request exists.
// Nothing on that gateway ever runs again; another gateway's recovery driver
// brings the request to its terminal, leaves no open request and no held
// intent, and the transaction is all-or-nothing.
func TestInteractiveCommitRF3AbandonedCoordinatorIsFinishedByAnotherGateway(t *testing.T) {
	for _, stop := range []struct {
		name      string
		operation requestledger.Operation
	}{
		{"AfterCreate", requestledger.OperationCreate},
		{"AfterFirstWaveApplied", requestledger.OperationAdvanceBeginRoutePinRelease},
	} {
		t.Run(stop.name, func(t *testing.T) {
			ctx, a, b, _ := newInteractiveRF3Pair(t)
			tx := a.begin(t, ctx, driver.TxOptions{})
			interactiveRF3Exec(t, ctx, tx, `INSERT INTO orders_a (id, n) VALUES ('moved', 1)`)
			interactiveRF3Exec(t, ctx, tx, `INSERT INTO orders_b (id, n) VALUES ('moved', 2)`)
			a.client.armCallerStop(stop.operation)
			commitCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
			err := tx.Commit(commitCtx)
			cancel()
			if !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
				t.Fatalf("COMMIT on the stopped gateway: err=%v, want an unknown outcome (40003)", err)
			}
			if !a.client.callerDisconnected() {
				t.Fatalf("gateway A never reached ledger operation %d", stop.operation)
			}
			if stop.operation == requestledger.OperationAdvanceBeginRoutePinRelease {
				// The first wave left intents nobody drives until recovery
				// runs: a read inside a block that meets one waits briefly
				// and then fails as a serialization conflict (40001).
				reader := b.begin(t, ctx, driver.TxOptions{})
				conflicts := 0
				for _, table := range []string{"orders_a", "orders_b"} {
					_, _, err := interactiveRF3Read(t, ctx, reader, table, "moved")
					if errors.Is(err, distributedtxn.ErrWriteConflict) {
						conflicts++
					} else if err != nil {
						t.Fatalf("read of %s under an intent: %v", table, err)
					}
				}
				_ = reader.Rollback(ctx)
				if conflicts == 0 {
					t.Fatal("no read met the abandoned request's intents")
				}
			}

			b.requireNoOpenRequests(t, ctx)
			na, foundA := b.committedValue(t, ctx, "orders_a", "moved")
			nb, foundB := b.committedValue(t, ctx, "orders_b", "moved")
			if foundA != foundB || (foundA && (na != 1 || nb != 2)) {
				t.Fatalf("recovered transaction is not all-or-nothing: orders_a=%d/%v orders_b=%d/%v", na, foundA, nb, foundB)
			}
			t.Logf("recovery settled the abandoned COMMIT as committed=%v", foundA)
			// No intent survives: gateway B writes both keys.
			after := b.begin(t, ctx, driver.TxOptions{})
			for _, table := range []string{"orders_a", "orders_b"} {
				if foundA {
					interactiveRF3Exec(t, ctx, after, `UPDATE %s SET n = 7 WHERE id = 'moved'`, table)
				} else {
					interactiveRF3Exec(t, ctx, after, `INSERT INTO %s (id, n) VALUES ('moved', 7)`, table)
				}
			}
			if err := after.Commit(ctx); err != nil {
				t.Fatalf("write over the recovered request's keys: %v", err)
			}
			b.requireNoOpenRequests(t, ctx)
		})
	}
}

// ledgerResidentBytes is the request ledger's resident bytes on the ledger
// group, once every replica has applied the same state.
func ledgerResidentBytes(t *testing.T, cluster *multiGroupTransactionRF3Cluster) uint64 {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		var resident, applied [multiGroupRF3Voters]uint64
		for member := range multiGroupRF3Voters {
			apply := cluster.groups[multiGroupRF3LedgerGroup].reads[member]
			usage, err := apply.RequestLedgerUsage()
			if err != nil {
				t.Fatal(err)
			}
			resident[member], applied[member] = usage.ResidentBytes, apply.Applied()
		}
		if applied[0] == applied[1] && applied[1] == applied[2] && resident[0] == resident[1] &&
			resident[1] == resident[2] {
			return resident[0]
		}
		if time.Now().After(deadline) {
			t.Fatalf("ledger replicas did not converge: applied=%v resident=%v", applied, resident)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestInteractiveCommitRF3LaneReclaimLeavesNoResidue runs COMMITs on one
// gateway's lanes, some with the ACK cut off after it applied, some
// abandoned after their Create and finished by another gateway's recovery
// (which acknowledges nothing), and then reclaims the lanes. The ledger's
// resident bytes return exactly to their value before those COMMITs: an
// interactive COMMIT leaves no permanent ledger residue once its lane
// advances, and a lost ACK or an unknown outcome costs nothing permanent.
// A restarted committer over the same persisted lanes resumes each lane at
// its ledger high-water and opens no new lane.
func TestInteractiveCommitRF3LaneReclaimLeavesNoResidue(t *testing.T) {
	ctx, a, b, cluster := newInteractiveRF3Pair(t)
	commit := func(id string, n int) error {
		t.Helper()
		tx := a.begin(t, ctx, driver.TxOptions{})
		interactiveRF3Exec(t, ctx, tx, `INSERT INTO orders_a (id, n) VALUES ('%s', %d)`, id, n)
		interactiveRF3Exec(t, ctx, tx, `INSERT INTO orders_b (id, n) VALUES ('%s', %d)`, id, n)
		commitCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		return tx.Commit(commitCtx)
	}
	// Open both lanes and reclaim them: the baseline holds their high-water
	// rows, which a lane keeps for its lifetime.
	for index := range 4 {
		if err := commit(fmt.Sprintf("warm-%d", index), index); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.committer.ReclaimLanes(ctx); err != nil {
		t.Fatal(err)
	}
	baseline := ledgerResidentBytes(t, cluster)

	faults := []struct {
		name string
		arm  func()
		// unknown is set when the fault stops the COMMIT before its
		// outcome: it reports 40003.
		unknown bool
	}{
		{"plain", func() {}, false},
		{"AckAppliedReplyLost", func() { a.client.armCallerStop(requestledger.OperationAck) }, false},
		{"plain", func() {}, false},
		{"AckCollectionCut", func() { a.client.armCallerStop(requestledger.OperationGC) }, false},
		{"AbandonedAfterCreate", func() { a.client.armCallerStop(requestledger.OperationCreate) }, true},
		{"plain", func() {}, false},
		{"AbandonedAfterFirstWave", func() {
			a.client.armCallerStop(requestledger.OperationAdvanceBeginRoutePinRelease)
		}, true},
		{"plain", func() {}, false},
	}
	for index, fault := range faults {
		fault.arm()
		err := commit(fmt.Sprintf("k-%d", index), index)
		a.client.reconnectCaller()
		switch {
		case fault.unknown && !errors.Is(err, durable.ErrCommitOutcomeUnknown):
			t.Fatalf("%s: err=%v, want an unknown outcome", fault.name, err)
		case !fault.unknown && err != nil:
			t.Fatalf("%s: %v", fault.name, err)
		}
	}
	b.requireNoOpenRequests(t, ctx)
	if residue := ledgerResidentBytes(t, cluster); residue <= baseline {
		t.Fatalf("faulted COMMITs left %d resident bytes, baseline %d: the test exercises nothing", residue, baseline)
	}
	// Reclaim until every lane's high-water reaches its admission frontier.
	deadline := time.Now().Add(60 * time.Second)
	for {
		err := a.committer.ReclaimLanes(ctx)
		if err == nil && ledgerResidentBytes(t, cluster) == baseline {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("ledger residue after reclamation: %d bytes, baseline %d (last err %v)",
				ledgerResidentBytes(t, cluster), baseline, err)
		}
		time.Sleep(50 * time.Millisecond)
	}

	// A restarted committer over the same lanes: it reopens them (no new
	// installation) and continues each at its ledger high-water.
	reader, err := gateway.NewReplicatedKeyReader(gateway.ReplicatedKeyReaderOptions{
		Catalog: a.catalog, Executor: a.native,
	})
	if err != nil {
		t.Fatal(err)
	}
	opened := a.lanesOpened.Load()
	a.committer = a.newCommitter(t, reader)
	for index := range 4 {
		if err := commit(fmt.Sprintf("after-restart-%d", index), index); err != nil {
			t.Fatalf("COMMIT after restart: %v", err)
		}
	}
	if reopened := a.lanesOpened.Load() - opened; reopened != 2 {
		t.Fatalf("restart opened %d lanes, want each of the 2 persisted lanes once", reopened)
	}
	if err := a.committer.ReclaimLanes(ctx); err != nil {
		t.Fatal(err)
	}
	if residue := ledgerResidentBytes(t, cluster); residue != baseline {
		t.Fatalf("after restart and reclamation: %d resident bytes, baseline %d", residue, baseline)
	}
}

// TestInteractiveCommitRF3LanesReclaimAutomatically runs COMMITs with no
// explicit reclamation pass: the lanes' own passes keep the ledger within
// one window per lane.
func TestInteractiveCommitRF3LanesReclaimAutomatically(t *testing.T) {
	ctx, a, _, cluster := newInteractiveRF3Pair(t)
	// A two-COMMIT window makes every lane cross several windows in eight
	// COMMITs; each COMMIT is a full two-group request (seconds in-process),
	// so the workload, not reclamation, sets the run time. The production
	// window is 16.
	const window = 2
	reader, err := gateway.NewReplicatedKeyReader(gateway.ReplicatedKeyReaderOptions{
		Catalog: a.catalog, Executor: a.native,
	})
	if err != nil {
		t.Fatal(err)
	}
	a.reclaimEvery = window
	a.committer = a.newCommitter(t, reader)
	commit := func(id string, n int) error {
		t.Helper()
		tx := a.begin(t, ctx, driver.TxOptions{})
		interactiveRF3Exec(t, ctx, tx, `INSERT INTO orders_a (id, n) VALUES ('%s', %d)`, id, n)
		interactiveRF3Exec(t, ctx, tx, `INSERT INTO orders_b (id, n) VALUES ('%s', %d)`, id, n)
		commitCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		return tx.Commit(commitCtx)
	}
	for index := range 2 {
		if err := commit(fmt.Sprintf("warm-%d", index), index); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.committer.ReclaimLanes(ctx); err != nil {
		t.Fatal(err)
	}
	baseline := ledgerResidentBytes(t, cluster)

	// Without any explicit pass, a lane reclaims by itself every window
	// admissions, so residue stays within one window per lane: at most
	// window acknowledged requests' sequence row and ACK tombstone (393 +
	// 706 bytes) and the one request in flight when the pass ran.
	const automatic = 4 * window
	for index := range automatic {
		if err := commit(fmt.Sprintf("auto-%d", index), index); err != nil {
			t.Fatalf("COMMIT %d: %v", index, err)
		}
	}
	a.committer.Close()
	const perAcknowledged = 393 + 706
	residue := ledgerResidentBytes(t, cluster)
	if bound := baseline + 2*(window+1)*perAcknowledged; residue > bound {
		t.Fatalf("%d COMMITs without an explicit pass left %d resident bytes, more than one window per lane (%d)",
			automatic, residue, bound)
	}
	if unreclaimed := baseline + automatic*perAcknowledged; residue >= unreclaimed {
		t.Fatalf("no automatic reclamation: %d resident bytes after %d COMMITs", residue, automatic)
	}
}

// commitTwoRows commits one row into each of two groups through a.
func (g *interactiveRF3Gateway) commitTwoRows(t *testing.T, ctx context.Context, id string, n int) error {
	t.Helper()
	tx := g.begin(t, ctx, driver.TxOptions{})
	interactiveRF3Exec(t, ctx, tx, `INSERT INTO orders_a (id, n) VALUES ('%s', %d)`, id, n)
	interactiveRF3Exec(t, ctx, tx, `INSERT INTO orders_b (id, n) VALUES ('%s', %d)`, id, n)
	commitCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	return tx.Commit(commitCtx)
}

// TestInteractiveCommitRF3PinnedLanesStopAdmitting holds one request per lane
// unfinished (its coordinator stopped after the Create and no recovery runs
// yet). Each lane keeps admitting until its unreclaimed tail reaches its
// bound, then admits nothing new; with every lane pinned a COMMIT is refused
// with a named resource error instead of growing the ledger. Once recovery
// finishes the held requests, the lanes reclaim back to the baseline and
// admit again.
func TestInteractiveCommitRF3PinnedLanesStopAdmitting(t *testing.T) {
	ctx, a, b, cluster := newInteractiveRF3Pair(t)
	reader, err := gateway.NewReplicatedKeyReader(gateway.ReplicatedKeyReaderOptions{
		Catalog: a.catalog, Executor: a.native,
	})
	if err != nil {
		t.Fatal(err)
	}
	const tail = 3
	a.reclaimEvery, a.pinnedTail = 1, tail
	a.committer = a.newCommitter(t, reader)
	for index := range 2 {
		if err := a.commitTwoRows(t, ctx, fmt.Sprintf("warm-%d", index), index); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.committer.ReclaimLanes(ctx); err != nil {
		t.Fatal(err)
	}
	baseline := ledgerResidentBytes(t, cluster)

	// One unfinished request on each lane.
	for index := range 2 {
		a.client.armCallerStop(requestledger.OperationCreate)
		err := a.commitTwoRows(t, ctx, fmt.Sprintf("held-%d", index), index)
		a.client.reconnectCaller()
		if !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
			t.Fatalf("held COMMIT %d: err=%v, want an unknown outcome", index, err)
		}
	}
	refused := false
	for index := range 4 * tail {
		err := a.commitTwoRows(t, ctx, fmt.Sprintf("behind-%d", index), index)
		if errors.Is(err, gateway.ErrInteractiveLanesPinned) {
			refused = true
			break
		}
		if err != nil {
			t.Fatalf("COMMIT %d behind the held requests: %v", index, err)
		}
	}
	if !refused {
		t.Fatalf("no COMMIT was refused with every lane past its tail bound; stats %+v", a.committer.LaneStats())
	}
	a.committer.Close()
	if stats := a.committer.LaneStats(); stats.Pinned != 2 || stats.Unreclaimed < 2*tail {
		t.Fatalf("lane stats with both lanes held: %+v", stats)
	}

	// Recovery finishes the held requests; the lanes then reclaim everything
	// and admit again.
	b.requireNoOpenRequests(t, ctx)
	if err := a.committer.ReclaimLanes(ctx); err != nil {
		t.Fatal(err)
	}
	if stats := a.committer.LaneStats(); stats.Pinned != 0 || stats.Unreclaimed != 0 {
		t.Fatalf("lane stats after recovery and reclamation: %+v", stats)
	}
	if err := a.commitTwoRows(t, ctx, "after", 1); err != nil {
		t.Fatalf("COMMIT after the pins cleared: %v", err)
	}
	if err := a.committer.ReclaimLanes(ctx); err != nil {
		t.Fatal(err)
	}
	if residue := ledgerResidentBytes(t, cluster); residue != baseline {
		t.Fatalf("resident bytes %d after the pins cleared, baseline %d", residue, baseline)
	}
}

// TestInteractiveCommitRF3ReclaimSkipsALiveCommit: a pass never
// acknowledges the terminal of a COMMIT still running in its gateway, since
// that would retire the terminal before the client reads it.
func TestInteractiveCommitRF3ReclaimSkipsALiveCommit(t *testing.T) {
	ctx, a, b, cluster := newInteractiveRF3Pair(t)
	// The first COMMIT takes lane slot 0, sequence 1; it stops after its
	// first wave, and the other gateway's recovery brings it to a terminal
	// nobody acknowledged.
	a.client.armCallerStop(requestledger.OperationAdvanceBeginRoutePinRelease)
	err := a.commitTwoRows(t, ctx, "live", 1)
	a.client.reconnectCaller()
	if !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("COMMIT: err=%v, want an unknown outcome", err)
	}
	b.requireNoOpenRequests(t, ctx)
	identity := a.laneIdentities[0]
	pinned := identity.Key(1)
	before := ledgerResidentBytes(t, cluster)
	live := func(key requestledger.RequestKey) bool { return key == pinned }
	result, err := a.requests.ReclaimIssuerLane(ctx, identity.Key, live, 8, 0)
	if err != nil || !result.Waiting || result.Pin != pinned || result.Acknowledged != 0 || result.Advances != 0 {
		t.Fatalf("pass over a live COMMIT: %+v err=%v", result, err)
	}
	if after := ledgerResidentBytes(t, cluster); after != before {
		t.Fatalf("a pass changed the ledger behind a live COMMIT: %d -> %d bytes", before, after)
	}
	result, err = a.requests.ReclaimIssuerLane(ctx, identity.Key, nil, 8, 0)
	if err != nil || result.Waiting || result.Acknowledged != 1 || result.Advances != 1 {
		t.Fatalf("pass once the COMMIT returned: %+v err=%v", result, err)
	}
}
