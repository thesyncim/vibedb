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
	committer   *gateway.InteractiveCommitter
	recovery    *gateway.DurableRequestRecovery
	lanesOpened atomic.Int64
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
	g.committer, err = gateway.NewInteractiveCommitter(gateway.InteractiveCommitterOptions{
		Requests: g.sql, Reader: reader, Tenant: interactiveRF3Tenant, Lanes: 2,
		OpenLane: func(context.Context) (gateway.InteractiveCommitLaneIdentity, error) {
			g.lanesOpened.Add(1)
			identity := gateway.InteractiveCommitLaneIdentity{
				Scope:        requestledger.ScopeAuthenticated,
				TenantDigest: requestledger.Digest(sha256.Sum256(interactiveRF3Tenant)),
				Principal:    interactiveRF3Principal, IssuerEpoch: 1,
			}
			_, err := rand.Read(identity.IssuerLane[:])
			return identity, err
		},
	})
	if err != nil {
		t.Fatal(err)
	}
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
