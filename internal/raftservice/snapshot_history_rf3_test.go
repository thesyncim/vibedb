package raftservice_test

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/histcheck"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

// readLegHold delays one leg of a cross-group read_batch. While armed, the
// group of the first batch read passes; every batch read for any other
// group, including retries and hedges, waits before it is sent until the
// test releases it. It models the network delay or retry a real leg can
// suffer; nothing on main bounds the spread between a read's group legs.
type readLegHold struct {
	inner gateway.ReplicatedRoundTripper

	mu        sync.Mutex
	armed     bool
	passGroup *raftmember.GroupKey
	firstDone chan struct{}
	firstOnce sync.Once
	waiting   chan struct{}
	waitOnce  sync.Once
	release   chan struct{}
}

func (hold *readLegHold) arm() {
	hold.mu.Lock()
	defer hold.mu.Unlock()
	hold.armed, hold.passGroup = true, nil
	hold.firstDone, hold.firstOnce = make(chan struct{}), sync.Once{}
	hold.waiting, hold.waitOnce = make(chan struct{}), sync.Once{}
	hold.release = make(chan struct{})
}

func (hold *readLegHold) DoReplicated(
	ctx context.Context,
	endpoint gateway.ReplicatedEndpoint,
	request *shardservice.ReplicatedRequest,
) (*shardservice.ReplicatedResponse, error) {
	if request.Operation != shardservice.ReplicatedReadBatchLeader {
		return hold.inner.DoReplicated(ctx, endpoint, request)
	}
	hold.mu.Lock()
	armed := hold.armed
	if armed && hold.passGroup == nil {
		group := request.Fence.Group
		hold.passGroup = &group
	}
	passes := !armed || *hold.passGroup == request.Fence.Group
	release := hold.release
	hold.mu.Unlock()
	if passes {
		response, err := hold.inner.DoReplicated(ctx, endpoint, request)
		if armed && err == nil && response != nil && response.Kind == shardservice.ReplicatedReadBatchResult {
			hold.firstOnce.Do(func() { close(hold.firstDone) })
		}
		return response, err
	}
	hold.waitOnce.Do(func() { close(hold.waiting) })
	select {
	case <-release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return hold.inner.DoReplicated(ctx, endpoint, request)
}

func (hold *readLegHold) disarm() {
	hold.mu.Lock()
	defer hold.mu.Unlock()
	hold.armed = false
	close(hold.release)
}

// TestRF3CrossGroupReadBatchFracturesADurableWrite records a real history
// from two RF3 groups: durable multi-group writes through the request
// ledger and the full SQL runner, and cross-group read_batch reads through
// the gateway reader. It runs histcheck on it. read_batch documents
// independent per-group cuts, not a snapshot. The test injects a delay on
// one read leg, spanning a whole transaction; nothing on main bounds that
// spread, so the schedule is legal. The read then observes the transaction
// on one group and not on the other, and the checker must name that a
// fractured read. This is the documented current limitation; the
// snapshot-read work turns this assertion around. The history stays at four
// operations: without commit timestamps the snapshot-consistency search is
// exponential.
func TestRF3CrossGroupReadBatchFracturesADurableWrite(t *testing.T) {
	cluster := newMultiGroupRF3Cluster(t, multiGroupRF3MaxGroups)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	for group := 0; group < cluster.groupCount; group++ {
		if err := cluster.owners[0].Campaign(ctx, cluster.groups[group].key); err != nil {
			t.Fatalf("campaign group %d: %v", group, err)
		}
		waitRF3Leader(t, ctx, cluster.owners[:], nil, cluster.groups[group].key)
	}
	fixture := multiGroupRF3DurableCatalog(t, cluster)
	principal := serviceauthz.Authority{Node: [16]byte{0xa7}, Generation: 1}
	writer := newMultiGroupRF3DurableGateway(t, cluster, fixture.Snapshot, fixture.AckKey, principal)

	hold := &readLegHold{inner: newMultiGroupRequestLedgerRF3RoundTripper(t, cluster)}
	executor, err := gateway.NewReplicatedExecutor(hold, 4, 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := gateway.NewReplicatedDataReaderWithOptions(gateway.ReplicatedDataReaderOptions{
		Catalog: gateway.NewCatalogHolder(fixture.Snapshot), Executor: executor, MaxScatterConcurrency: 2,
	})
	if err != nil {
		t.Fatal(err)
	}

	tenant := []byte("tenant")
	baseKey := requestledger.RequestKey{
		Scope:        requestledger.ScopeAuthenticated,
		TenantDigest: requestledger.Digest(sha256.Sum256(tenant)),
		Principal:    requestledger.PrincipalID{0xc7}, Request: requestledger.RequestID{0xd7, 1},
		IssuerEpoch: 3, IssuerSequence: 1, IssuerLane: requestledger.IssuerLane{0xe7},
	}
	ctx = multiGroupRF3DurableCallerContext(t, ctx, baseKey, cluster.route(0).Command.ActivePolicyGeneration)
	point, err := requestledger.Home(baseKey)
	if err != nil {
		t.Fatal(err)
	}
	home, _, ok := writer.topology.Lookup(point)
	if !ok {
		t.Fatal("durable catalog has no request home")
	}
	highwater, err := requestledger.NewIssuerHighwater(baseKey)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := writer.ledger.ApplyCAS(ctx, home, baseKey, gateway.DurableRequestLifecycleCAS{
		Operation: requestledger.OperationOpenIssuerLane, Revision: 1, IssuerOpen: highwater,
	})
	if err != nil || opened.Ledger.ResultCode != replicatedstate.ResultApplied {
		t.Fatalf("open issuer=%+v err=%v", opened, err)
	}

	start := time.Now()
	now := func() int64 { return int64(time.Since(start)) + 1 }
	var history histcheck.History
	nextID := uint64(0)
	document := func(id string, group int) string {
		return `{"group":` + string(rune('0'+group)) + `,"id":"` + id + `"}`
	}
	durableWrite := func(sequence uint64, id string) {
		key := baseKey
		key.Request = requestledger.RequestID{0xd7, byte(sequence)}
		key.IssuerSequence = sequence
		op := histcheck.Op{ID: nextID, Kind: histcheck.KindWrite, Invoke: now()}
		nextID++
		for group, table := range []string{"orders_a", "orders_b"} {
			op.Writes = append(op.Writes, histcheck.Mutation{Key: table + "/" + id, Value: document(id, group)})
		}
		terminal, err := writer.sql.Execute(ctx, key, tenant, []gateway.Query{
			{SQL: `INSERT INTO orders_a VALUES (?)`, Class: gateway.ClassInteractive,
				Params: []shardservice.Param{shardservice.DocumentParam(document(id, 0))}},
			{SQL: `INSERT INTO orders_b VALUES (?)`, Class: gateway.ClassInteractive,
				Params: []shardservice.Param{shardservice.DocumentParam(document(id, 1))}},
		})
		op.Complete = now()
		if err != nil || terminal.Result == nil || terminal.Result.RowsAffected != 2 {
			writer.client.logRecentSettlements(t)
			t.Fatalf("durable write %s=%+v err=%v", id, terminal, err)
		}
		op.Outcome = histcheck.OK
		history.Ops = append(history.Ops, op)
	}
	crossGroupRead := func(id string) (histcheck.Op, error) {
		op := histcheck.Op{ID: nextID, Kind: histcheck.KindSnapshotRead, Invoke: now()}
		nextID++
		result, err := reader.ReadSQLBatch(ctx, gateway.ReplicatedSQLBatchReadRequest{
			MaxResultBytes: 1 << 20,
			Queries: []gateway.Query{
				{SQL: `SELECT "$doc" FROM orders_a WHERE id = ?`, Class: gateway.ClassInteractive,
					Params: []shardservice.Param{shardservice.StringParam(id)}},
				{SQL: `SELECT "$doc" FROM orders_b WHERE id = ?`, Class: gateway.ClassInteractive,
					Params: []shardservice.Param{shardservice.StringParam(id)}},
			},
		})
		op.Complete = now()
		if err != nil {
			return op, fmt.Errorf("read_batch %s: %w", id, err)
		}
		defer result.Release()
		if len(result.Observations) != 2 {
			return op, fmt.Errorf("read_batch %s spanned %d groups, want 2", id, len(result.Observations))
		}
		op.Outcome = histcheck.OK
		for index, table := range []string{"orders_a", "orders_b"} {
			value, found, ok := result.Lookup(index)
			if !ok {
				return op, fmt.Errorf("read_batch %s position %d is missing", id, index)
			}
			observation := histcheck.Observation{Key: table + "/" + id, Absent: !found}
			if found {
				observation.Value = string(value)
			}
			op.Reads = append(op.Reads, observation)
		}
		return op, nil
	}
	check := func(label string) histcheck.Result {
		result, err := histcheck.CheckHistory(&history, histcheck.Options{})
		if err != nil {
			t.Fatalf("%s history: %v", label, err)
		}
		var lines strings.Builder
		_ = histcheck.WriteJSONLines(&lines, &history)
		t.Logf("%s history:\n%s", label, lines.String())
		return result
	}

	// Control: with no delay the read follows the completed write on both
	// groups, and the history is clean.
	durableWrite(1, "control")
	control, err := crossGroupRead("control")
	if err != nil {
		t.Fatal(err)
	}
	history.Ops = append(history.Ops, control)
	if result := check("control"); len(result.Violations) != 0 || len(result.Inconclusive) != 0 {
		t.Fatalf("control history: %v %v", result.Violations, result.Inconclusive)
	}

	// Injected, legal delay: one leg answers before the write is invoked,
	// the other is sent only after the write completed.
	type readOutcome struct {
		op  histcheck.Op
		err error
	}
	hold.arm()
	readDone := make(chan readOutcome, 1)
	go func() {
		op, err := crossGroupRead("held")
		readDone <- readOutcome{op, err}
	}()
	for _, stage := range []struct {
		name string
		ch   <-chan struct{}
	}{{"first read leg answered", hold.firstDone}, {"second read leg reached the hold", hold.waiting}} {
		select {
		case <-stage.ch:
		case out := <-readDone:
			t.Fatalf("read finished before %s: %+v %v", stage.name, out.op, out.err)
		case <-ctx.Done():
			t.Fatalf("%s: %v", stage.name, ctx.Err())
		}
	}
	durableWrite(2, "held")
	hold.disarm()
	var held readOutcome
	select {
	case held = <-readDone:
	case <-ctx.Done():
		t.Fatalf("held read never finished: %v", ctx.Err())
	}
	if held.err != nil {
		t.Fatal(held.err)
	}
	history.Ops = append(history.Ops, held.op)

	result := check("delayed-leg")
	fractured, found := result.First(histcheck.FracturedRead)
	if !found {
		t.Fatalf("per-group read_batch cuts did not fracture: %v", result.Violations)
	}
	t.Logf("documented limitation of per-group cuts, under an injected legal leg delay:\n%s", history.Witness(fractured))
	// Op 2 is the read whose leg was delayed, op 3 the write it straddled.
	if len(fractured.Ops) != 2 || fractured.Ops[0] != 3 || fractured.Ops[1] != 2 {
		t.Fatalf("fractured witness %v, want write 3 and read 2", fractured.Ops)
	}
	for _, v := range result.Violations {
		if v.Check != histcheck.FracturedRead {
			t.Fatalf("unexpected violation %v", v)
		}
	}
}
