package raftservice_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

// The multi-group transaction history harness runs concurrent clients against
// real RF3 owners through the full durable SQL runner. Each client issues
// single-group and two-group updates and reads over a few keys, so conflicts
// are common, while a seeded schedule loses a gateway before its commit
// decision, after it, or between the decision and the terminal (the reply
// to the terminal prepare is lost and the member that sent it is cut off),
// and each round either moves leadership or cuts a leader off with no
// election while every write of the round carries a deadline shorter than
// the outage. Every operation is recorded with its logical invocation and
// completion order. After the round every fault is healed, every group has a
// leader, and each write whose outcome is unknown is resolved by
// re-executing the same request identity through a recovery gateway; one
// still unknown after that stays unknown in the history. Then every member
// of every group is read, and the history and those quiescent states are
// checked by txnHistoryCheck.
//
// The seed fixes the workload and the fault schedule, not the goroutine
// interleaving or the Raft timing. Assertions use only the recorded logical
// order, never wall time.
//
// VIBEDB_TXN_HISTORY_SEEDS=<n> runs seeds 1..n (default 2),
// VIBEDB_TXN_HISTORY_SEED=<s> runs only seed s, and
// VIBEDB_TXN_HISTORY_ROUNDS=<n> sets the rounds per seed (default 1).

// txnHistoryStallDeadline bounds each write of a round whose leader is cut
// off with no election: shorter than the outage, so the write's outcome is
// unknown when its deadline passes.
const txnHistoryStallDeadline = 2 * time.Second

const (
	txnHistoryClients      = 3
	txnHistoryKeys         = 2
	txnHistoryOpsPerRound  = 2
	txnHistoryInitialValue = "init"
)

var txnHistoryTables = [multiGroupRF3Groups]string{"orders_a", "orders_b"}

type txnHistoryOutcome uint8

const (
	txnHistoryOK txnHistoryOutcome = iota + 1
	txnHistoryFail
	txnHistoryUnknown
	txnHistoryRefused
)

func (outcome txnHistoryOutcome) String() string {
	return [...]string{"invalid", "ok", "fail", "unknown", "refused"}[outcome]
}

// txnHistoryNever is the completion of an operation that never completed.
const txnHistoryNever = int64(1) << 62

// txnHistoryCell names one row: a table and its primary key.
type txnHistoryCell struct {
	Table string
	Key   string
}

func (cell txnHistoryCell) String() string { return cell.Table + "/" + cell.Key }

// txnHistoryObservation is one read row; Value is the document's v field.
type txnHistoryObservation struct {
	Cell   txnHistoryCell
	Value  string
	Absent bool
}

type txnHistoryOp struct {
	ID       int
	Client   int
	Round    int
	Write    bool
	Writes   []txnHistoryCell // every cell a write sets to Value
	Value    string
	Reads    []txnHistoryObservation
	Invoke   int64
	Complete int64
	Outcome  txnHistoryOutcome
	Fault    string
	Resolved bool
	Err      string
}

func (op txnHistoryOp) String() string {
	var cells []string
	for _, cell := range op.Writes {
		cells = append(cells, cell.String())
	}
	var reads []string
	for _, read := range op.Reads {
		value := read.Value
		if read.Absent {
			value = "<absent>"
		}
		reads = append(reads, read.Cell.String()+"="+value)
	}
	kind := "read"
	if op.Write {
		kind = fmt.Sprintf("write %s=%s", strings.Join(cells, ","), op.Value)
	} else {
		kind += " " + strings.Join(reads, ",")
	}
	complete := strconv.FormatInt(op.Complete, 10)
	if op.Complete == txnHistoryNever {
		complete = "never"
	}
	errText, _, _ := strings.Cut(op.Err, "\n")
	return fmt.Sprintf("op %d client %d round %d [%d,%s] %s %s fault=%q resolved=%v err=%.160q",
		op.ID, op.Client, op.Round, op.Invoke, complete, kind, op.Outcome, op.Fault, op.Resolved, errText)
}

// txnHistoryQuiescent is the state every member reported at the end of a
// round, after every operation of that round finished; At is its logical
// instant.
type txnHistoryQuiescent struct {
	Round  int
	At     int64
	Values map[txnHistoryCell]string // absent cells are missing
}

// txnHistoryCheck checks a history and its quiescent states:
//   - every observed value was put by a write that is acknowledged or of
//     unknown outcome (or is the initial value): a value no write put, or
//     one only a failed write put, is a violation;
//   - no read observes a value whose write was invoked after the read
//     completed, or one that an acknowledged write had already replaced
//     before the read was invoked;
//   - at a quiescent point, no acknowledged write is lost: the final value of
//     a cell was not written before an acknowledged write of that cell began;
//   - at a quiescent point, a two-group write is atomic: when one of its
//     cells shows its value, the other shows it too or a value written by an
//     operation not finished before it began.
//
// Every write of a history puts a value unique to it.
func txnHistoryCheck(ops []txnHistoryOp, quiescent []txnHistoryQuiescent) []string {
	writer := make(map[string]*txnHistoryOp)
	byCell := make(map[txnHistoryCell][]*txnHistoryOp)
	for index := range ops {
		op := &ops[index]
		if !op.Write {
			continue
		}
		writer[op.Value] = op
		for _, cell := range op.Writes {
			byCell[cell] = append(byCell[cell], op)
		}
	}
	var violations []string
	// explained returns the writer of value at cell, or a violation.
	explained := func(where string, cell txnHistoryCell, value string) (*txnHistoryOp, bool) {
		if value == txnHistoryInitialValue {
			return nil, true
		}
		op, ok := writer[value]
		if !ok || !slices.Contains(op.Writes, cell) {
			violations = append(violations, fmt.Sprintf("%s: %s = %q, which no write of that cell put", where, cell, value))
			return nil, false
		}
		if op.Outcome == txnHistoryFail {
			violations = append(violations, fmt.Sprintf("%s: %s = %q, put only by a failed write: %s", where, cell, value, op))
			return nil, false
		}
		return op, true
	}
	// precedes reports a completing before b began.
	precedes := func(a, b *txnHistoryOp) bool { return a.Complete != txnHistoryNever && a.Complete < b.Invoke }
	for index := range ops {
		read := &ops[index]
		if read.Write || read.Outcome != txnHistoryOK {
			continue
		}
		for _, observation := range read.Reads {
			if observation.Absent {
				violations = append(violations, fmt.Sprintf("read: %s absent after setup: %s", observation.Cell, read))
				continue
			}
			source, ok := explained("read", observation.Cell, observation.Value)
			if !ok {
				continue
			}
			if source != nil && source.Invoke > read.Complete {
				violations = append(violations, fmt.Sprintf("read %s from a write invoked after it completed: %s; %s",
					observation.Cell, read, source))
			}
			for _, later := range byCell[observation.Cell] {
				if later == source || later.Outcome != txnHistoryOK || !precedes(later, read) {
					continue
				}
				if source == nil || precedes(source, later) {
					violations = append(violations, fmt.Sprintf("stale read of %s: %s; acknowledged %s replaced it first",
						observation.Cell, read, later))
				}
			}
		}
	}
	for _, state := range quiescent {
		where := fmt.Sprintf("quiescent round %d", state.Round)
		cells := make([]txnHistoryCell, 0, len(state.Values))
		for cell := range state.Values {
			cells = append(cells, cell)
		}
		slices.SortFunc(cells, func(a, b txnHistoryCell) int { return strings.Compare(a.String(), b.String()) })
		final := make(map[txnHistoryCell]*txnHistoryOp)
		for _, cell := range cells {
			source, ok := explained(where, cell, state.Values[cell])
			if !ok {
				continue
			}
			final[cell] = source
			for _, acknowledged := range byCell[cell] {
				if acknowledged == source || acknowledged.Outcome != txnHistoryOK || acknowledged.Complete > state.At {
					continue
				}
				if source == nil || precedes(source, acknowledged) {
					violations = append(violations, fmt.Sprintf("%s: acknowledged write lost at %s = %q: %s",
						where, cell, state.Values[cell], acknowledged))
				}
			}
		}
		for index := range ops {
			op := &ops[index]
			if !op.Write || len(op.Writes) < 2 || op.Invoke > state.At {
				continue
			}
			var shown, hidden []txnHistoryCell
			for _, cell := range op.Writes {
				if state.Values[cell] == op.Value {
					shown = append(shown, cell)
				} else {
					hidden = append(hidden, cell)
				}
			}
			if len(shown) == 0 || len(hidden) == 0 {
				continue
			}
			for _, cell := range hidden {
				if other := final[cell]; other == nil || precedes(other, op) {
					violations = append(violations, fmt.Sprintf("%s: two-group write half visible: %v show it, %s = %q: %s",
						where, shown, cell, state.Values[cell], op))
				}
			}
		}
	}
	return violations
}

func txnHistoryEnvInt(t *testing.T, name string, fallback int) int {
	raw := os.Getenv(name)
	if raw == "" {
		return fallback
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value <= 0 {
		t.Fatalf("%s=%q is not a positive integer", name, raw)
	}
	return value
}

// TestTxnHistoryCheckerCatchesEachViolation proves every check fires on a
// small hand-made history.
func TestTxnHistoryCheckerCatchesEachViolation(t *testing.T) {
	a := txnHistoryCell{"orders_a", "k0"}
	b := txnHistoryCell{"orders_b", "k0"}
	write := func(id int, value string, outcome txnHistoryOutcome, invoke, complete int64, cells ...txnHistoryCell) txnHistoryOp {
		return txnHistoryOp{ID: id, Write: true, Writes: cells, Value: value, Invoke: invoke, Complete: complete, Outcome: outcome}
	}
	read := func(id int, invoke, complete int64, cell txnHistoryCell, value string) txnHistoryOp {
		return txnHistoryOp{ID: id, Reads: []txnHistoryObservation{{Cell: cell, Value: value}},
			Invoke: invoke, Complete: complete, Outcome: txnHistoryOK}
	}
	state := func(at int64, va, vb string) []txnHistoryQuiescent {
		return []txnHistoryQuiescent{{At: at, Values: map[txnHistoryCell]string{a: va, b: vb}}}
	}
	clean := []txnHistoryOp{
		write(0, "w0", txnHistoryOK, 1, 2, a, b),
		write(1, "w1", txnHistoryFail, 3, 4, a),
		write(2, "w2", txnHistoryUnknown, 5, txnHistoryNever, b),
		read(3, 6, 7, a, "w0"),
	}
	if violations := txnHistoryCheck(clean, state(8, "w0", "w2")); len(violations) != 0 {
		t.Fatalf("clean history: %v", violations)
	}
	for _, test := range []struct {
		name      string
		ops       []txnHistoryOp
		quiescent []txnHistoryQuiescent
		want      string
	}{
		{"never written", []txnHistoryOp{read(0, 1, 2, a, "ghost")}, nil, "no write of that cell put"},
		{"failed write visible", []txnHistoryOp{write(0, "w0", txnHistoryFail, 1, 2, a), read(1, 3, 4, a, "w0")}, nil, "failed write"},
		{"read from the future", []txnHistoryOp{read(0, 1, 2, a, "w1"), write(1, "w1", txnHistoryOK, 3, 4, a)}, nil, "invoked after it completed"},
		{"stale read", []txnHistoryOp{write(0, "w0", txnHistoryOK, 1, 2, a), write(1, "w1", txnHistoryOK, 3, 4, a),
			read(2, 5, 6, a, "w0")}, nil, "stale read"},
		{"lost write", []txnHistoryOp{write(0, "w0", txnHistoryOK, 1, 2, a)}, state(3, txnHistoryInitialValue, txnHistoryInitialValue), "acknowledged write lost"},
		{"half visible", []txnHistoryOp{write(0, "w0", txnHistoryUnknown, 1, txnHistoryNever, a, b)}, state(3, "w0", txnHistoryInitialValue), "half visible"},
		{"half visible after an older write", []txnHistoryOp{write(0, "w0", txnHistoryOK, 1, 2, b),
			write(1, "w1", txnHistoryOK, 3, 4, a, b)}, state(5, "w1", "w0"), "half visible"},
	} {
		violations := txnHistoryCheck(test.ops, test.quiescent)
		if !slices.ContainsFunc(violations, func(v string) bool { return strings.Contains(v, test.want) }) {
			t.Errorf("%s: violations %v, want one naming %q", test.name, violations, test.want)
		}
	}

	// The generation check: one schema change on group 0, drained over
	// entries 10..20.
	drains := [][]txnHistoryDrain{{{Begin: 10, Release: 20}}, nil}
	txn := func(id byte, prepare, publish uint64) []txnHistoryApply {
		applies := []txnHistoryApply{{Group: 0, Transaction: distributedtxn.ID{id}, Index: prepare, Prepare: true}}
		if publish != 0 {
			applies = append(applies, txnHistoryApply{Group: 0, Transaction: distributedtxn.ID{id}, Index: publish, Publish: true})
		}
		return applies
	}
	cleanApplies := slices.Concat(
		txn(1, 5, 15),  // prepared before the drain; its release lets the drain activate
		txn(2, 21, 22), // prepared and published after the change
		txn(3, 8, 0),   // prepared, then aborted
		[]txnHistoryApply{{Group: 0, Transaction: distributedtxn.ID{4}, Index: 9, Publish: true}},
	)
	if violations := txnHistoryGenerationCheck(cleanApplies, drains); len(violations) != 0 {
		t.Fatalf("clean generation history: %v", violations)
	}
	for _, test := range []struct {
		name    string
		applies []txnHistoryApply
		want    string
	}{
		{"published under a later generation", txn(5, 5, 25), "across the schema change"},
		{"prepared during the drain", txn(6, 12, 14), "pending or active"},
		{"direct apply during the drain", []txnHistoryApply{{Group: 0, Transaction: distributedtxn.ID{7}, Index: 13, Publish: true}}, "pending or active"},
	} {
		violations := txnHistoryGenerationCheck(test.applies, drains)
		if !slices.ContainsFunc(violations, func(v string) bool { return strings.Contains(v, test.want) }) {
			t.Errorf("%s: violations %v, want one naming %q", test.name, violations, test.want)
		}
	}
}

// txnHistoryRun is one seed's cluster, gateways and recorded history.
type txnHistoryRun struct {
	t        *testing.T
	ctx      context.Context
	readCtx  context.Context // carries the reading caller's authority
	seed     int64
	cluster  *multiGroupTransactionRF3Cluster
	catalog  *gateway.Snapshot
	ackKey   gateway.DurableRequestAckDerivationKey
	recovery multiGroupRF3DurableGateway
	reader   *gateway.ReplicatedDataReader
	tenant   []byte

	clock    atomic.Int64
	lanes    atomic.Uint32
	gateways atomic.Uint32

	mu        sync.Mutex
	ops       []txnHistoryOp
	quiescent []txnHistoryQuiescent
	problems  []string
	// unresolved are the round's unknown writes; isolated are members a
	// lost-reply fault cut off during the round.
	unresolved []txnHistoryUnresolved
	isolated   []int
	// keyOps names the write each request identity belongs to.
	keyOps map[requestledger.RequestID]int
}

func TestRF3MultiGroupTransactionHistory(t *testing.T) {
	rounds := txnHistoryEnvInt(t, "VIBEDB_TXN_HISTORY_ROUNDS", 1)
	var seeds []int64
	if raw := os.Getenv("VIBEDB_TXN_HISTORY_SEED"); raw != "" {
		seed, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			t.Fatalf("VIBEDB_TXN_HISTORY_SEED=%q", raw)
		}
		seeds = []int64{seed}
	} else {
		for seed := 1; seed <= txnHistoryEnvInt(t, "VIBEDB_TXN_HISTORY_SEEDS", 2); seed++ {
			seeds = append(seeds, int64(seed))
		}
	}
	for _, seed := range seeds {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Duration(rounds)*150*time.Second+120*time.Second)
			defer cancel()
			run := newTxnHistoryRun(t, ctx, seed)
			random := rand.New(rand.NewSource(seed))
			for round := 0; round < rounds; round++ {
				run.round(round, random)
				if t.Failed() {
					return
				}
			}
			run.finish()
		})
	}
}

func newTxnHistoryRun(t *testing.T, ctx context.Context, seed int64) *txnHistoryRun {
	cluster := newMultiGroupRF3Cluster(t, multiGroupRF3MaxGroups)
	for group := 0; group < cluster.groupCount; group++ {
		if err := cluster.owners[0].Campaign(ctx, cluster.groups[group].key); err != nil {
			t.Fatalf("campaign group %d: %v", group, err)
		}
		waitRF3Leader(t, ctx, cluster.owners[:], nil, cluster.groups[group].key)
	}
	fixture := multiGroupRF3DurableCatalog(t, cluster)
	run := &txnHistoryRun{
		t: t, ctx: ctx, seed: seed, cluster: cluster, catalog: fixture.Snapshot, ackKey: fixture.AckKey,
		tenant: []byte("tenant"),
	}
	run.recovery = run.newGateway()
	run.readCtx = multiGroupRF3DurableCallerContext(t, ctx, requestledger.RequestKey{
		Scope: requestledger.ScopeAuthenticated, Principal: requestledger.PrincipalID{0xc9},
	}, cluster.route(0).Command.ActivePolicyGeneration)
	executor, err := gateway.NewReplicatedExecutor(newMultiGroupRequestLedgerRF3RoundTripper(t, cluster), 8, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	run.reader, err = gateway.NewReplicatedDataReaderWithOptions(gateway.ReplicatedDataReaderOptions{
		Catalog: gateway.NewCatalogHolder(fixture.Snapshot), Executor: executor, MaxScatterConcurrency: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Setup: every cell holds the initial value before the first round.
	var queries []gateway.Query
	for _, table := range txnHistoryTables {
		var values []string
		var params []shardservice.Param
		for key := 0; key < txnHistoryKeys; key++ {
			values = append(values, "(?)")
			params = append(params, shardservice.DocumentParam(txnHistoryDocument(fmt.Sprintf("k%d", key), txnHistoryInitialValue)))
		}
		queries = append(queries, gateway.Query{SQL: `INSERT INTO ` + table + ` VALUES ` + strings.Join(values, ","),
			Class: gateway.ClassInteractive, Params: params})
	}
	callerCtx, key, err := run.openLane(run.recovery)
	if err != nil {
		t.Fatalf("seed %d: setup lane: %v", seed, err)
	}
	if _, err := run.recovery.sql.Execute(callerCtx, key, run.tenant, queries); err != nil {
		run.recovery.client.logRecentSettlements(t)
		t.Fatalf("seed %d: setup insert: %v", seed, err)
	}
	run.clock.Add(1)
	return run
}

func txnHistoryDocument(id, value string) string {
	return `{"id":"` + id + `","v":"` + value + `"}`
}

func (run *txnHistoryRun) newGateway() multiGroupRF3DurableGateway {
	index := run.gateways.Add(1)
	principal := serviceauthz.Authority{Node: [16]byte{0xa0, byte(index)}, Generation: 1}
	return newMultiGroupRF3DurableGatewayWithAttempts(run.t, run.cluster, run.catalog, run.ackKey, principal, 8)
}

// openLane opens a fresh issuer lane for one request: an unresolved request
// never holds up another operation's issuer sequence.
// It runs on client goroutines, so it reports failure instead of failing t.
func (run *txnHistoryRun) openLane(through multiGroupRF3DurableGateway) (context.Context, requestledger.RequestKey, error) {
	lane := run.lanes.Add(1)
	key := requestledger.RequestKey{
		Scope:        requestledger.ScopeAuthenticated,
		TenantDigest: requestledger.Digest(sha256.Sum256(run.tenant)),
		Principal:    requestledger.PrincipalID{0xc9}, Request: requestledger.RequestID{byte(lane >> 8), byte(lane)},
		IssuerEpoch: 13, IssuerSequence: 1, IssuerLane: requestledger.IssuerLane{0x71, byte(lane >> 8), byte(lane)},
	}
	callerCtx, err := serviceauthz.WithAuthority(run.ctx, serviceauthz.Authority{
		Node: [16]byte(key.Principal), Generation: run.cluster.route(0).Command.ActivePolicyGeneration,
	})
	if err != nil {
		return nil, key, err
	}
	point, err := requestledger.Home(key)
	if err != nil {
		return nil, key, err
	}
	home, _, ok := through.topology.Lookup(point)
	if !ok {
		return nil, key, errors.New("request home is outside the ledger topology")
	}
	highwater, err := requestledger.NewIssuerHighwater(key)
	if err != nil {
		return nil, key, err
	}
	for attempt := 0; ; attempt++ {
		opened, err := through.ledger.ApplyCAS(callerCtx, home, key, gateway.DurableRequestLifecycleCAS{
			Operation: requestledger.OperationOpenIssuerLane, Revision: 1, IssuerOpen: highwater,
		})
		if err == nil && opened.Ledger.ResultCode == replicatedstate.ResultApplied {
			return callerCtx, key, nil
		}
		if attempt == 8 || run.ctx.Err() != nil {
			return nil, key, fmt.Errorf("open issuer lane %d: %+v %w", lane, opened, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (run *txnHistoryRun) problem(format string, args ...any) {
	run.mu.Lock()
	defer run.mu.Unlock()
	run.problems = append(run.problems, fmt.Sprintf(format, args...))
}

func (run *txnHistoryRun) record(op txnHistoryOp) int {
	run.mu.Lock()
	defer run.mu.Unlock()
	op.ID = len(run.ops)
	run.ops = append(run.ops, op)
	return op.ID
}

// txnHistoryPlan is one client operation drawn from the seed.
type txnHistoryPlan struct {
	write bool
	cells []txnHistoryCell
	fault string
	// A write's issuer lane is opened before the round's fault.
	ctx context.Context
	key requestledger.RequestKey
}

func (plan txnHistoryPlan) String() string {
	var cells []string
	for _, cell := range plan.cells {
		cells = append(cells, cell.String())
	}
	kind := "read"
	if plan.write {
		kind = "write"
	}
	if plan.fault != "" {
		kind += "/" + plan.fault
	}
	return kind + " " + strings.Join(cells, ",")
}

func (run *txnHistoryRun) plan(random *rand.Rand) txnHistoryPlan {
	cell := func(group int) txnHistoryCell {
		return txnHistoryCell{txnHistoryTables[group], fmt.Sprintf("k%d", random.Intn(txnHistoryKeys))}
	}
	switch roll := random.Intn(10); {
	case roll < 3:
		return txnHistoryPlan{write: true, cells: []txnHistoryCell{cell(random.Intn(multiGroupRF3Groups))}}
	case roll < 7:
		plan := txnHistoryPlan{write: true, cells: []txnHistoryCell{cell(0), cell(1)}}
		switch random.Intn(5) {
		case 0:
			plan.fault = "lost-before-decision"
		case 1:
			plan.fault = "lost-after-decision"
		case 2:
			plan.fault = "lost-before-terminal"
		}
		return plan
	case roll < 9:
		return txnHistoryPlan{cells: []txnHistoryCell{cell(random.Intn(multiGroupRF3Groups))}}
	default:
		return txnHistoryPlan{cells: []txnHistoryCell{cell(0), cell(1)}}
	}
}

// round runs every client's operations concurrently, optionally after a
// leader change, then records the quiescent state of every member.
func (run *txnHistoryRun) round(round int, random *rand.Rand) {
	t := run.t
	plans := make([][]txnHistoryPlan, txnHistoryClients)
	for client := range plans {
		for op := 0; op < txnHistoryOpsPerRound; op++ {
			plans[client] = append(plans[client], run.plan(random))
		}
	}
	for client := range plans {
		for index := range plans[client] {
			if plans[client][index].write {
				ctx, key, err := run.openLane(run.recovery)
				if err != nil {
					t.Fatalf("seed %d round %d: %v", run.seed, round, err)
				}
				plans[client][index].ctx, plans[client][index].key = ctx, key
			}
		}
	}
	// The round's leadership fault: none; the leader of a group is isolated
	// and another member elected; or the leader is isolated with no election
	// and every write of the round has a deadline shorter than the outage,
	// so writes end unknown and are resolved after the heal.
	isolated, deadline, mode := -1, time.Duration(0), "none"
	switch random.Intn(3) {
	case 0:
		isolated, mode = run.moveLeadership(random.Intn(multiGroupRF3Groups)), "move-leader"
	case 1:
		group := random.Intn(multiGroupRF3Groups)
		isolated = waitRF3Leader(t, run.ctx, run.cluster.owners[:], nil, run.cluster.groups[group].key)
		run.cluster.network.isolate(isolated)
		deadline, mode = txnHistoryStallDeadline, "stall"
	}
	t.Logf("seed %d round %d: %s isolated=%d plans %v", run.seed, round, mode, isolated, plans)
	// Gateways are built here, on the test goroutine: one per client, and a
	// replacement for each gateway a planned fault may lose.
	gateways := make([][]multiGroupRF3DurableGateway, len(plans))
	for client := range plans {
		gateways[client] = append(gateways[client], run.newGateway())
		for _, plan := range plans[client] {
			if plan.fault != "" {
				gateways[client] = append(gateways[client], run.newGateway())
			}
		}
	}
	var wait sync.WaitGroup
	for client := range plans {
		wait.Add(1)
		go func(client int) {
			defer wait.Done()
			pool := gateways[client]
			current := pool[0]
			pool = pool[1:]
			for index, plan := range plans[client] {
				value := fmt.Sprintf("s%dr%dc%do%d", run.seed, round, client, index)
				if plan.write {
					if run.write(round, client, &current, plan, value, deadline) {
						current, pool = pool[0], pool[1:]
					}
				} else {
					run.read(round, client, plan)
				}
			}
		}(client)
	}
	wait.Wait()
	run.mu.Lock()
	cut := append(run.isolated, isolated)
	run.isolated = nil
	run.mu.Unlock()
	for _, member := range cut {
		if member >= 0 {
			run.cluster.network.heal(member)
		}
	}
	// Every group gets a leader again before unknown writes are resolved.
	for group := 0; group < run.cluster.groupCount; group++ {
		key := run.cluster.groups[group].key
		if len(cut) > 1 || isolated >= 0 {
			candidate := (isolated + 1 + multiGroupRF3Voters) % multiGroupRF3Voters
			if err := run.cluster.owners[candidate].Campaign(run.ctx, key); err != nil {
				t.Fatalf("seed %d round %d: campaign group %d: %v", run.seed, round, group, err)
			}
		}
		waitRF3Leader(t, run.ctx, run.cluster.owners[:], nil, key)
	}
	run.resolve()
	run.recordQuiescent(round)
}

// moveLeadership isolates the current leader of group and elects another
// member for every group that node led; it returns the isolated member.
func (run *txnHistoryRun) moveLeadership(group int) int {
	t, ctx, cluster := run.t, run.ctx, run.cluster
	leader := waitRF3Leader(t, ctx, cluster.owners[:], nil, cluster.groups[group].key)
	cluster.network.isolate(leader)
	removed := map[int]bool{leader: true}
	candidate := (leader + 1) % multiGroupRF3Voters
	for index := 0; index < cluster.groupCount; index++ {
		if err := cluster.owners[candidate].Campaign(ctx, cluster.groups[index].key); err != nil {
			t.Fatalf("campaign group %d on member %d: %v", index, candidate, err)
		}
	}
	for index := 0; index < cluster.groupCount; index++ {
		waitRF3Leader(t, ctx, cluster.owners[:], removed, cluster.groups[index].key)
	}
	return leader
}

func (run *txnHistoryRun) queries(plan txnHistoryPlan, value string) []gateway.Query {
	queries := make([]gateway.Query, 0, len(plan.cells))
	for _, cell := range plan.cells {
		queries = append(queries, gateway.Query{
			SQL: `UPDATE ` + cell.Table + ` SET v = ? WHERE id = ?`, Class: gateway.ClassInteractive,
			Params: []shardservice.Param{shardservice.StringParam(value), shardservice.StringParam(cell.Key)},
		})
	}
	return queries
}

// txnHistoryClassify maps one invocation's error to its outcome, in the
// order the durable SQL collision test uses. An outcome-unknown or leader
// error is unknown even when it is also reported as not admitted: the
// not-admitted marker is joined onto every error before admission, a lost
// reply included. Not admitted is definite only when planning met another
// request's intent and no earlier invocation of the same identity may have
// admitted it.
func txnHistoryClassify(err error, mayBeAdmitted bool) txnHistoryOutcome {
	switch {
	case err == nil:
		return txnHistoryOK
	case errors.Is(err, raftservice.ErrOutcomeUnknown), errors.Is(err, gateway.ErrReplicatedLeader):
		return txnHistoryUnknown
	case errors.Is(err, gateway.ErrDurableSQLAborted):
		return txnHistoryFail
	case errors.Is(err, gateway.ErrDurableSQLNotAdmitted) &&
		errors.Is(err, gateway.ErrReplicatedReadIntentActive) && !mayBeAdmitted:
		return txnHistoryFail
	default:
		return txnHistoryUnknown
	}
}

// write runs one update request; it reports whether the client's gateway
// was lost and must be replaced.
func (run *txnHistoryRun) write(
	round, client int, current *multiGroupRF3DurableGateway, plan txnHistoryPlan, value string, deadline time.Duration,
) bool {
	queries := run.queries(plan, value)
	callerCtx, key := plan.ctx, plan.key
	switch plan.fault {
	case "lost-before-decision":
		current.client.armLostBeforeDecision()
	case "lost-after-decision":
		current.client.armLostAfterDecision()
	case "lost-before-terminal":
		// The decision is durable; the reply to the terminal prepare is lost
		// and the member that answered it is cut off.
		current.client.armLostResponse(requestledger.OperationPrepareTerminal)
	}
	op := txnHistoryOp{Client: client, Round: round, Write: true, Writes: plan.cells, Value: value, Fault: plan.fault}
	invokeCtx := callerCtx
	if deadline > 0 {
		var cancel context.CancelFunc
		invokeCtx, cancel = context.WithTimeout(callerCtx, deadline)
		defer cancel()
		op.Fault = strings.TrimPrefix(op.Fault+",deadline", ",")
	}
	op.Invoke = run.clock.Add(1)
	result, err := current.sql.Execute(invokeCtx, key, run.tenant, queries)
	op.Complete = run.clock.Add(1)
	// A loss fault fires only on a commit decision: a plan whose transaction
	// never reached one leaves the gateway connected, and the flag is cleared.
	current.client.mu.Lock()
	lost := current.client.disconnected
	current.client.dropBeforeDecision, current.client.dropAfterDecision = false, false
	current.client.mu.Unlock()
	op.Outcome = txnHistoryClassify(err, false)
	if err != nil {
		op.Err = err.Error()
	}
	if op.Outcome == txnHistoryOK && (result.Result == nil || result.Result.RowsAffected != int64(len(plan.cells))) {
		run.problem("seed %d round %d client %d: write %s acknowledged with result %+v", run.seed, round, client, value, result.Result)
	}
	current.client.mu.Lock()
	current.client.hideOperation = requestledger.OperationInvalid
	if current.client.hidden && current.client.hiddenMember >= 0 {
		run.mu.Lock()
		run.isolated = append(run.isolated, current.client.hiddenMember)
		run.mu.Unlock()
	}
	current.client.mu.Unlock()
	if op.Outcome == txnHistoryUnknown {
		// Resolved after the round, once every fault is healed.
		op.Complete = txnHistoryNever
	}
	id := run.record(op)
	run.mu.Lock()
	if run.keyOps == nil {
		run.keyOps = make(map[requestledger.RequestID]int)
	}
	run.keyOps[key.Request] = id
	run.mu.Unlock()
	if op.Outcome == txnHistoryUnknown {
		run.mu.Lock()
		run.unresolved = append(run.unresolved, txnHistoryUnresolved{
			op: id, ctx: callerCtx, key: key, queries: queries,
		})
		run.mu.Unlock()
	}
	return lost
}

// txnHistoryUnresolved is a write whose outcome its invocation did not
// learn, with the identity that re-executes it.
type txnHistoryUnresolved struct {
	op      int
	ctx     context.Context
	key     requestledger.RequestKey
	queries []gateway.Query
}

// resolve re-executes every unknown write by its own request identity
// through the recovery gateway until the ledger gives a definite outcome.
//
// A write that was never admitted re-plans on every re-execution, and its
// planning read refuses on another unknown write's prepared intent until that
// write is itself re-executed: no recovery driver runs here. So resolution
// goes in passes, each re-executing every still-unknown write a few times,
// until a pass resolves nothing. A write that needed a later pass, or never
// resolves, has its state dumped.
func (run *txnHistoryRun) resolve() {
	run.mu.Lock()
	pending := run.unresolved
	run.unresolved = nil
	run.mu.Unlock()
	for pass := 1; len(pending) != 0 && run.ctx.Err() == nil; pass++ {
		var still []txnHistoryUnresolved
		for _, unknown := range pending {
			var outcome txnHistoryOutcome
			var err error
			for attempt := 0; attempt < 8 && run.ctx.Err() == nil; attempt++ {
				_, err = run.recovery.sql.Execute(unknown.ctx, unknown.key, run.tenant, unknown.queries)
				if outcome = txnHistoryClassify(err, true); outcome != txnHistoryUnknown {
					break
				}
				time.Sleep(250 * time.Millisecond)
			}
			run.mu.Lock()
			op := &run.ops[unknown.op]
			op.Err = fmt.Sprint(err)
			if outcome != txnHistoryUnknown {
				op.Outcome, op.Resolved, op.Complete = outcome, true, run.clock.Add(1)
			}
			run.mu.Unlock()
			if outcome != txnHistoryUnknown {
				if pass > 1 {
					run.t.Logf("seed %d: op %d resolved %s in pass %d", run.seed, unknown.op, outcome, pass)
				}
				continue
			}
			if pass == 1 {
				run.diagnose(unknown, err)
			}
			still = append(still, unknown)
		}
		if len(still) == len(pending) {
			for _, unknown := range still {
				run.t.Logf("seed %d: op %d stays unknown after %d passes", run.seed, unknown.op, pass)
				run.diagnose(unknown, nil)
			}
			return
		}
		pending = still
	}
}

// diagnose logs, through existing read APIs, why a write's re-execution
// did not resolve it: the full error chain; the ledger head, outstanding
// route gate and execution pin (holder, epoch, lease expiry against the
// ledger-home commit clock) of the write and of every open request in the
// ledger range, named by the write they belong to; each written cell's intent
// and committed value on its group leader; and every member's leader, term,
// applied and commit index for each group.
func (run *txnHistoryRun) diagnose(unknown txnHistoryUnresolved, err error) {
	t, ctx, cluster := run.t, run.ctx, run.cluster
	var lines []string
	if err != nil {
		lines = append(lines, fmt.Sprintf("error chain %q", err.Error()))
	}
	ledgerGroup := cluster.groups[multiGroupRF3LedgerGroup].key
	lines = append(lines, "this write: "+run.describeRequest(unknown.key))
	leader := waitRF3Leader(t, ctx, cluster.owners[:], nil, ledgerGroup)
	state := mustRF3State(t, ctx, cluster.owners[leader], ledgerGroup)
	scan := raftservice.OpenRequestScanRequest{
		Fence: state.Fence(), Capability: serviceauthz.CapabilityTransactionRecovery,
		RangeIdentity: requestledger.Digest(cluster.route(multiGroupRF3LedgerGroup).RangeIdentity),
		Limit:         replicatedstate.MaxOpenRequestScanRows, MinimumApplied: state.Status.Applied,
	}
	if result, lease, scanErr := cluster.owners[leader].ScanOpenRequests(ctx, scan); scanErr != nil {
		lines = append(lines, fmt.Sprintf("open requests: %v", scanErr))
	} else {
		lease.Release()
		var open []string
		run.mu.Lock()
		for _, request := range result.Requests {
			owner, known := run.keyOps[request.Key.Request]
			name := "setup or lane"
			if known {
				name = fmt.Sprintf("op %d", owner)
			}
			open = append(open, name)
		}
		run.mu.Unlock()
		for i, request := range result.Requests {
			lines = append(lines, fmt.Sprintf("open request %s: %s", open[i], run.describeRequest(request.Key)))
		}
	}
	run.mu.Lock()
	cells := run.ops[unknown.op].Writes
	run.mu.Unlock()
	for _, cell := range cells {
		group := slices.Index(txnHistoryTables[:], cell.Table)
		key, _ := orderedkey.AppendString(nil, []byte(cell.Key), orderedkey.Ascending)
		groupKey := cluster.groups[group].key
		member := waitRF3Leader(t, ctx, cluster.owners[:], nil, groupKey)
		groupState := mustRF3State(t, ctx, cluster.owners[member], groupKey)
		row, lease, readErr := cluster.owners[member].ReadPoint(ctx, raftservice.PointReadRequest{
			Fence: groupState.Fence(), Relation: 1, Key: key, MinimumApplied: groupState.Status.Applied,
			MaxValueBytes: replication.MaxMutationValueBytes,
		})
		if lease != nil {
			lease.Release()
		}
		lines = append(lines, fmt.Sprintf("%s: intent=%t found=%t value=%q err=%v", cell,
			errors.Is(readErr, replicatedstate.ErrTransactionIntentActive), row.Found, row.Value, readErr))
	}
	for group := 0; group < cluster.groupCount; group++ {
		groupKey := cluster.groups[group].key
		for member := 0; member < multiGroupRF3Voters; member++ {
			probe, probeErr := cluster.owners[member].Probe(ctx, groupKey)
			lines = append(lines, fmt.Sprintf("group %d member %d leader=%d term=%d applied=%d commit=%d err=%v",
				group, member, probe.Status.LeaderID, probe.Status.Term, probe.Status.Applied, probe.Status.Commit, probeErr))
		}
	}
	t.Logf("seed %d: op %d unresolved by its identity:\n  %s", run.seed, unknown.op, strings.Join(lines, "\n  "))
}

// describeRequest reads one request's ledger head, its outstanding route-gate
// pin, and its execution pin with the lease measured against the ledger-home
// group's commit clock, all through the read APIs recovery uses.
func (run *txnHistoryRun) describeRequest(key requestledger.RequestKey) string {
	t, ctx, cluster := run.t, run.ctx, run.cluster
	point, err := requestledger.Home(key)
	if err != nil {
		return fmt.Sprintf("home: %v", err)
	}
	home, _, ok := run.recovery.topology.Lookup(point)
	if !ok {
		return "home: no ledger range"
	}
	ledgerGroup := cluster.groups[multiGroupRF3LedgerGroup].key
	leader := waitRF3Leader(t, ctx, cluster.owners[:], nil, ledgerGroup)
	state := mustRF3State(t, ctx, cluster.owners[leader], ledgerGroup)
	row, err := run.recovery.ledger.ReadRow(ctx, home, gateway.DurableRequestLifecycleRead{
		Key: key, Kind: replicatedstate.RequestLedgerReadHead, MinimumApplied: state.Status.Applied,
	})
	if err != nil || !row.Found {
		return fmt.Sprintf("no ledger head (found=%t err=%v): never admitted", row.Found, err)
	}
	head := row.Head
	out := fmt.Sprintf("head phase=%d revision=%d next-step=%d planning-lease-expiry=%d at applied %d",
		head.Phase, head.Revision, head.NextStepOrdinal, head.PlanningLeaseExpiryIndex, row.Applied)
	if head.OutstandingRoutePinDigest != (requestledger.Digest{}) {
		gate, gateErr := run.recovery.ledger.ReadRow(ctx, home, gateway.DurableRequestLifecycleRead{
			Key: key, Kind: replicatedstate.RequestLedgerReadRoutePin,
			ContentRoot: head.OutstandingRoutePinDigest, MinimumApplied: state.Status.Applied,
		})
		out += fmt.Sprintf("; route gate found=%t phase=%d wave=%d err=%v",
			gate.Found, gate.RoutePin.Phase, gate.RoutePin.WaveOrdinal, gateErr)
	} else {
		out += "; no outstanding route gate"
	}
	pinID, err := executionpin.DerivePinIDFromBindingDigest(executionpin.Digest(head.PinDigest))
	if err != nil {
		return out + fmt.Sprintf("; execution pin: %v", err)
	}
	pin, lease, err := cluster.owners[leader].ReadExecutionPin(ctx, raftservice.ExecutionPinReadRequest{
		Fence: state.Fence(), Capability: serviceauthz.CapabilityExecutionPin,
		Pin: pinID, MinimumApplied: state.Status.Applied,
	})
	if lease != nil {
		lease.Release()
	}
	if err != nil || !pin.Found {
		return out + fmt.Sprintf("; execution pin found=%t err=%v", pin.Found, err)
	}
	record := pin.Record
	return out + fmt.Sprintf("; execution pin status=%d controller=%x epoch=%d lease-expiry=%d commit-clock=%d live=%t",
		record.Status, record.Controller[:4], record.ControllerEpoch, record.LeaseExpiry,
		pin.CommitClock.WallTime, executionpin.LeaseLive(pin.CommitClock, record.LeaseExpiry))
}

// read reads one or two cells through the gateway reader. A two-group read
// is two independent per-group cuts, so each cell is checked on its own.
func (run *txnHistoryRun) read(round, client int, plan txnHistoryPlan) {
	request := gateway.ReplicatedSQLBatchReadRequest{MaxResultBytes: 1 << 20}
	for _, cell := range plan.cells {
		request.Queries = append(request.Queries, gateway.Query{
			SQL: `SELECT * FROM ` + cell.Table + ` WHERE id = ?`, Class: gateway.ClassInteractive,
			Params: []shardservice.Param{shardservice.StringParam(cell.Key)},
		})
	}
	op := txnHistoryOp{Client: client, Round: round}
	var result gateway.ReplicatedTableScatterReadResult
	var err error
	// A read that meets a transaction intent is refused, not answered;
	// retry it a few times so concurrent writes still leave observations.
	// Only the last attempt is recorded.
	for attempt := 0; ; attempt++ {
		op.Invoke = run.clock.Add(1)
		result, err = run.reader.ReadSQLBatch(run.readCtx, request)
		op.Complete = run.clock.Add(1)
		if !errors.Is(err, gateway.ErrReplicatedReadIntentActive) || attempt == 4 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil {
		op.Outcome, op.Err = txnHistoryRefused, err.Error()
		run.record(op)
		return
	}
	defer result.Release()
	op.Outcome = txnHistoryOK
	for index, cell := range plan.cells {
		raw, found, ok := result.Lookup(index)
		if !ok {
			run.problem("seed %d round %d client %d: read position %d missing", run.seed, round, client, index)
			return
		}
		observation := txnHistoryObservation{Cell: cell, Absent: !found}
		if found {
			observation.Value = txnHistoryValue(run, raw)
		}
		op.Reads = append(op.Reads, observation)
	}
	run.record(op)
}

func txnHistoryValue(run *txnHistoryRun, raw []byte) string {
	var document struct {
		V string `json:"v"`
	}
	if err := json.Unmarshal(raw, &document); err != nil {
		run.problem("seed %d: undecodable row %q: %v", run.seed, raw, err)
	}
	return document.V
}

// recordQuiescent reads every cell on every member once each group's members
// applied through its leader's cut; the members must agree.
func (run *txnHistoryRun) recordQuiescent(round int) {
	t, ctx, cluster := run.t, run.ctx, run.cluster
	state := txnHistoryQuiescent{Round: round, Values: make(map[txnHistoryCell]string)}
	for group, table := range txnHistoryTables {
		leader := waitRF3Leader(t, ctx, cluster.owners[:], nil, cluster.groups[group].key)
		cut := mustRF3State(t, ctx, cluster.owners[leader], cluster.groups[group].key).Status.Applied
		waitRF3Applied(t, ctx, cluster.owners[:], nil, cluster.groups[group].key, cut)
		for key := 0; key < txnHistoryKeys; key++ {
			cell := txnHistoryCell{table, fmt.Sprintf("k%d", key)}
			encoded, ok := orderedkey.AppendString(nil, []byte(cell.Key), orderedkey.Ascending)
			if !ok {
				t.Fatalf("encode key %q", cell.Key)
			}
			var agreed *string
			for member := 0; member < multiGroupRF3Voters; member++ {
				value, found := run.readMember(member, group, encoded, cut)
				if agreed != nil && (found != (*agreed != "") || found && value != *agreed) {
					t.Fatalf("seed %d round %d: members disagree on %s: %q vs %q", run.seed, round, cell, value, *agreed)
				}
				if !found {
					value = ""
				}
				agreed = &value
			}
			if *agreed != "" {
				state.Values[cell] = *agreed
			}
		}
	}
	state.At = run.clock.Add(1)
	run.quiescent = append(run.quiescent, state)
}

func (run *txnHistoryRun) readMember(member, group int, key []byte, cut uint64) (string, bool) {
	t, ctx, cluster := run.t, run.ctx, run.cluster
	for {
		state := mustRF3State(t, ctx, cluster.owners[member], cluster.groups[group].key)
		row, lease, err := cluster.owners[member].ReadPoint(ctx, raftservice.PointReadRequest{
			Fence: state.Fence(), Relation: 1, Key: key, MinimumApplied: cut,
			MaxValueBytes: replication.MaxMutationValueBytes,
		})
		var value string
		if err == nil && row.Found {
			value = txnHistoryValue(run, row.Value)
		}
		if lease != nil {
			lease.Release()
		}
		switch {
		case errors.Is(err, raftmodel.ErrNotLeader) && ctx.Err() == nil:
			continue
		case errors.Is(err, replicatedstate.ErrTransactionIntentActive):
			t.Fatalf("seed %d: member %d group %d still holds an intent at a quiescent point", run.seed, member, group)
		case err != nil:
			t.Fatalf("seed %d: member %d group %d point read: %v", run.seed, member, group, err)
		}
		return value, row.Found
	}
}

func (run *txnHistoryRun) finish() {
	t := run.t
	run.mu.Lock()
	defer run.mu.Unlock()
	counts := make(map[string]int)
	for _, op := range run.ops {
		kind := "read"
		if op.Write {
			kind = fmt.Sprintf("write%d", len(op.Writes))
		}
		counts[kind+"-"+op.Outcome.String()]++
		if op.Resolved {
			counts["resolved"]++
		}
		if op.Fault != "" {
			counts[op.Fault]++
		}
	}
	// Problems outside the history (a lane that would not open, a result of
	// the wrong shape) are labelled apart from history violations, so a
	// flaky environment never reads as a consistency finding.
	var violations []string
	for _, problem := range run.problems {
		violations = append(violations, "not a history violation: "+problem)
	}
	for _, violation := range txnHistoryCheck(run.ops, run.quiescent) {
		violations = append(violations, "history violation: "+violation)
	}
	var history strings.Builder
	for _, op := range run.ops {
		history.WriteString("  " + op.String() + "\n")
	}
	for _, state := range run.quiescent {
		fmt.Fprintf(&history, "  quiescent round %d at %d: %v\n", state.Round, state.At, state.Values)
	}
	if len(violations) == 0 {
		t.Logf("seed %d: %d operations %v\n%s", run.seed, len(run.ops), counts, history.String())
		return
	}
	t.Fatalf("seed %d (VIBEDB_TXN_HISTORY_SEED=%d reproduces the schedule): %d violations:\n  %s\nhistory:\n%s",
		run.seed, run.seed, len(violations), strings.Join(violations, "\n  "), history.String())
}

// TestRF3UnadmittedWriteWaitsForTheIntentHolder is the smallest schedule
// behind an unknown write that its own identity could not resolve in the
// history harness. Write A updates a row in each data group and its gateway
// is lost with the commit decision staged, so A's prepared intents stay.
// Write B updates one of those rows. B is never admitted: an UPDATE plans
// against the current row before the ledger Create, its planning read is
// refused by A's intent, and with no ledger record for B there is nothing to
// replay. Every re-execution of B is refused the same way, for as long as A
// is not driven on. Re-executing A by its own identity commits it and
// releases the intents; B's next re-execution is admitted and applies.
func TestRF3UnadmittedWriteWaitsForTheIntentHolder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	fixture := newIntentConflictRF3(t, ctx)
	seedKey := fixture.requestKey(0x90, 1)
	fixture.openLane(t, ctx, seedKey)
	if _, err := fixture.insertBoth(t, ctx, seedKey, "held-a", "held-b"); err != nil {
		t.Fatalf("seed rows: %v", err)
	}
	update := func(table, id, value string) gateway.Query {
		return gateway.Query{SQL: `UPDATE ` + table + ` SET v = ? WHERE id = ?`, Class: gateway.ClassInteractive,
			Params: []shardservice.Param{shardservice.StringParam(value), shardservice.StringParam(id)}}
	}
	queriesA := []gateway.Query{update("orders_a", "held-a", "a"), update("orders_b", "held-b", "a")}
	queriesB := []gateway.Query{update("orders_a", "held-a", "b")}
	keyA, keyB := fixture.requestKey(0x91, 1), fixture.requestKey(0x92, 1)
	fixture.openLane(t, ctx, keyA)
	fixture.openLane(t, ctx, keyB)
	cluster := fixture.cluster
	snapshot := multiGroupRF3DurableCatalog(t, cluster)
	newGateway := func(node byte) multiGroupRF3DurableGateway {
		return newMultiGroupRF3DurableGatewayWithAttempts(t, cluster, snapshot.Snapshot, snapshot.AckKey,
			serviceauthz.Authority{Node: [16]byte{node}, Generation: 1}, 8)
	}

	lost := newGateway(0xa1)
	lost.client.armLostBeforeDecision()
	if _, err := lost.sql.Execute(fixture.callerContext(t, ctx, keyA), keyA, fixture.tenant, queriesA); err == nil {
		t.Fatal("write A finished although its gateway was lost before the decision")
	}
	if intent, _ := fixture.pointIntent(t, ctx, 0, "held-a"); !intent {
		t.Fatal("write A left no intent on held-a")
	}

	other := newGateway(0xa2)
	for attempt := 0; attempt < 3; attempt++ {
		_, err := other.sql.Execute(fixture.callerContext(t, ctx, keyB), keyB, fixture.tenant, queriesB)
		if !errors.Is(err, gateway.ErrDurableSQLNotAdmitted) || !errors.Is(err, gateway.ErrReplicatedReadIntentActive) {
			t.Fatalf("write B attempt %d while A holds its intent: %v", attempt, err)
		}
	}

	if _, err := other.sql.Execute(fixture.callerContext(t, ctx, keyA), keyA, fixture.tenant, queriesA); err != nil {
		t.Fatalf("re-executing write A by its identity: %v", err)
	}
	if intent, _ := fixture.pointIntent(t, ctx, 0, "held-a"); intent {
		t.Fatal("write A kept its intent after it was driven on")
	}
	result, err := other.sql.Execute(fixture.callerContext(t, ctx, keyB), keyB, fixture.tenant, queriesB)
	if err != nil || result.Result == nil || result.Result.RowsAffected != 1 {
		t.Fatalf("write B after A was driven on: %+v %v", result, err)
	}
}
