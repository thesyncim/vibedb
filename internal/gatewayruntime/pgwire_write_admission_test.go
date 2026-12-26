package gatewayruntime

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

// barrierDeadlineRefusal is what the durable SQL executor returns when the
// route-convergence barrier reaches its deadline before admission: the
// invocation proposed nothing (ErrDurableSQLNotAdmitted).
func barrierDeadlineRefusal() error {
	lowering := fmt.Errorf("gateway: durable SQL lowering: %w", errors.Join(
		errors.Join(gateway.ErrReplicatedRouteNotConverged, raftservice.ErrServingFence, context.DeadlineExceeded),
		gateway.ErrDurableSQLRequest))
	return errors.Join(gateway.ErrDurableSQLNotAdmitted, lowering)
}

// admissionScriptStub is a mode-aware, prepared-direct durable service whose
// coordinated executions follow a script, and which records every identity
// it executes and applies. An applied identity replays its outcome.
type admissionScriptStub struct {
	postgresWriteServiceStub
	// directRefusal, when set, is PrepareDirectBatch's error; otherwise the
	// statement is direct-ineligible and takes the coordinated path, unless
	// directPlans is set.
	directRefusal error
	// directPlans makes PrepareDirectBatch return a direct plan, whose
	// executions follow script. The plans carry no route, so a retained plan
	// never rebinds to the current one, as after a split.
	directPlans bool
	// script answers executions in order; past its end every execution
	// applies.
	script   []error
	executed []replication.ID128
	applied  []replication.ID128
	prepares int
}

func (s *admissionScriptStub) PrepareDirectBatch(_ context.Context, _ serviceauthz.Authority, id durableExecBatchIdentity, _ []gateway.Query) (*gateway.DurableSQLDirectPlan, error) {
	s.prepares++
	if s.directRefusal != nil {
		return nil, s.directRefusal
	}
	if s.directPlans {
		return &gateway.DurableSQLDirectPlan{
			Key:           requestledger.RequestKey{Request: requestledger.RequestID(id.RequestID), IssuerSequence: id.IssuerSequence},
			RequestDigest: replication.Digest{7}, CatalogGeneration: 1,
			Target: gateway.ReplicatedTransactionTarget{Batches: []replication.RelationMutationBatch{{Relation: 1,
				Mutations: []replication.Mutation{{Kind: replication.MutationPut, Key: []byte("a"), Value: []byte(`{"id":"a"}`)}}}}},
		}, nil
	}
	return nil, errors.Join(gateway.ErrDurableSQLNotAdmitted, gateway.ErrDurableSQLDirectIneligible)
}

func (s *admissionScriptStub) ExecutePreparedDirectBatch(_ context.Context, _ serviceauthz.Authority, id durableExecBatchIdentity, _ []gateway.Query, plan *gateway.DurableSQLDirectPlan, _ bool) (durableExecBatchExecuteResult, error) {
	if !s.directPlans || plan == nil {
		return durableExecBatchExecuteResult{}, errors.New("no direct plan was prepared")
	}
	s.executed = append(s.executed, id.RequestID)
	s.identity = id
	if len(s.script) != 0 {
		err := s.script[0]
		s.script = s.script[1:]
		return durableExecBatchExecuteResult{}, err
	}
	for _, applied := range s.applied {
		if applied == id.RequestID {
			return durableExecBatchExecuteResult{Result: &gateway.Result{Kind: shardservice.ResponseCompletion, RowsAffected: 2}, Direct: true}, nil
		}
	}
	s.applied = append(s.applied, id.RequestID)
	return durableExecBatchExecuteResult{Result: &gateway.Result{Kind: shardservice.ResponseCompletion, RowsAffected: 2}, Direct: true}, nil
}

func (s *admissionScriptStub) ExecBatchMode(_ context.Context, _ serviceauthz.Authority, id durableExecBatchIdentity, q []gateway.Query, mode gateway.DurableSQLExecutionMode) (durableExecBatchExecuteResult, error) {
	if mode != gateway.DurableSQLCoordinated {
		return durableExecBatchExecuteResult{}, errors.New("direct-ineligible statement executed outside the coordinated mode")
	}
	s.executed = append(s.executed, id.RequestID)
	s.identity, s.queries = id, q
	if len(s.script) != 0 {
		err := s.script[0]
		s.script = s.script[1:]
		return durableExecBatchExecuteResult{}, err
	}
	s.applied = append(s.applied, id.RequestID)
	return s.result(), nil
}

func (s *admissionScriptStub) ReplayBatchMode(_ context.Context, _ serviceauthz.Authority, id durableExecBatchIdentity, _ []gateway.Query, _ gateway.DurableSQLExecutionMode) (durableExecBatchExecuteResult, bool, error) {
	for _, applied := range s.applied {
		if applied == id.RequestID {
			s.identity = id
			return s.result(), true, nil
		}
	}
	return durableExecBatchExecuteResult{}, false, nil
}

// admissionTestEndpoint serves a PostgreSQL endpoint whose writes go through
// the writer *current points at, so a test can reopen the outbox between
// statements. mu establishes a Go memory-model happens-before edge between the
// test goroutine and the server reactor goroutine across the loopback socket.
func admissionTestEndpoint(t *testing.T, authority serviceauthz.Authority, mu *sync.Mutex, current **postgresDurableWriter) (func(string) map[byte]string, func(string)) {
	t.Helper()
	conn, r := startAvailabilityTestEndpoint(t, authority, func(ctx context.Context, a serviceauthz.Authority, q gateway.Query) (*gateway.Result, error) {
		mu.Lock()
		defer mu.Unlock()
		return (*current).Write(ctx, a, q)
	})
	fails := func(sql string) map[byte]string { return simpleQueryError(t, conn, r, sql) }
	succeeds := func(sql string) {
		t.Helper()
		query := append([]byte(sql), 0)
		message := binary.BigEndian.AppendUint32([]byte{'Q'}, uint32(len(query)+4))
		if _, err := conn.Write(append(message, query...)); err != nil {
			t.Fatal(err)
		}
		if fields := readErrorUntilReady(t, conn, r); fields != nil {
			t.Fatalf("%s failed: %q", sql, fields)
		}
	}
	return fails, succeeds
}

func openAdmissionWriter(t *testing.T, path string, authority serviceauthz.Authority, service postgresDurableService) *postgresDurableWriter {
	t.Helper()
	writer, err := openPostgresDurableWriter(path, authority, service)
	if err != nil {
		t.Fatal(err)
	}
	// The refusal outlasts the statement's pre-admission retries.
	writer.recoveryWindow = 30 * time.Millisecond
	return writer
}

const admissionTestInsert = `INSERT INTO messages (tenant_id, id) VALUES ('t', 'a')`

// A statement whose every execution the convergence barrier refused at its
// deadline is SQLSTATE 40001, on the direct and on the coordinated path, and
// the outbox keeps no recipe for it (also after a reopen). The next statement
// executes only its own identity, so the client's retry applies once.
func TestPostgreSQLBarrierDeadlineRefusalRetainsNoRecipe(t *testing.T) {
	for _, tc := range []struct {
		name string
		stub *admissionScriptStub
	}{
		{"direct", &admissionScriptStub{directRefusal: barrierDeadlineRefusal()}},
		{"coordinated", &admissionScriptStub{script: []error{
			barrierDeadlineRefusal(), barrierDeadlineRefusal(), barrierDeadlineRefusal(), barrierDeadlineRefusal(),
			barrierDeadlineRefusal(), barrierDeadlineRefusal(), barrierDeadlineRefusal(), barrierDeadlineRefusal(),
		}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			authority := serviceauthz.Authority{Generation: 1}
			authority.Node[0] = 7
			path := filepath.Join(t.TempDir(), "writes")
			stub := tc.stub
			var mu sync.Mutex
			writer := openAdmissionWriter(t, path, authority, stub)
			t.Cleanup(func() {
				mu.Lock()
				w := writer
				mu.Unlock()
				_ = w.Close()
			})
			fails, succeeds := admissionTestEndpoint(t, authority, &mu, &writer)

			if fields := fails(admissionTestInsert); fields['C'] != "40001" {
				t.Fatalf("barrier deadline: fields=%q, want SQLSTATE 40001", fields)
			}
			mu.Lock()
			if writer.record.Query != nil || len(stub.applied) != 0 {
				q, applied := writer.record.Query, len(stub.applied)
				mu.Unlock()
				t.Fatalf("40001 left a retained recipe %+v or an application %d", q, applied)
			}
			if err := writer.Close(); err != nil {
				mu.Unlock()
				t.Fatal(err)
			}
			writer = openAdmissionWriter(t, path, authority, stub)
			if writer.record.Query != nil {
				rec := writer.record
				mu.Unlock()
				t.Fatalf("reopened outbox retains the refused recipe %+v", rec)
			}

			refused := len(stub.executed)
			if (stub.directRefusal == nil) != (refused != 0) {
				mu.Unlock()
				t.Fatalf("%d coordinated executions refused on the %s path", refused, tc.name)
			}
			stub.script, stub.directRefusal = nil, nil
			mu.Unlock()
			succeeds(admissionTestInsert) // the client's retry after 40001
			mu.Lock()
			defer mu.Unlock()
			if len(stub.applied) != 1 || len(stub.executed) != refused+1 ||
				stub.executed[refused] != stub.applied[0] {
				t.Fatalf("retry executed %d identities (%d before), applied %d", len(stub.executed), refused, len(stub.applied))
			}
			for _, earlier := range stub.executed[:refused] {
				if earlier == stub.applied[0] {
					t.Fatal("the retry re-drove a refused identity")
				}
			}
		})
	}
}

// A statement whose first execution may have been admitted (it returned
// without ErrDurableSQLNotAdmitted) is not proven unapplied by a later
// barrier refusal of the same identity: it is SQLSTATE 40003 and the outbox
// keeps the recipe, which the next statement settles first, exactly once.
func TestPostgreSQLRefusalAfterPossibleAdmissionIsUnknownAndRetained(t *testing.T) {
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 7
	path := filepath.Join(t.TempDir(), "writes")
	stub := &admissionScriptStub{script: []error{gateway.ErrReplicatedLeader}}
	for range 16 {
		stub.script = append(stub.script, barrierDeadlineRefusal())
	}
	var mu sync.Mutex
	writer := openAdmissionWriter(t, path, authority, stub)
	t.Cleanup(func() {
		mu.Lock()
		w := writer
		mu.Unlock()
		_ = w.Close()
	})
	fails, succeeds := admissionTestEndpoint(t, authority, &mu, &writer)
	if fields := fails(admissionTestInsert); fields['C'] != "40003" {
		t.Fatalf("possibly admitted statement: fields=%q, want SQLSTATE 40003", fields)
	}
	mu.Lock()
	retained := writer.record.Identity.RequestID
	if writer.record.Query == nil || retained != stub.executed[0] {
		rec := writer.record
		mu.Unlock()
		t.Fatalf("40003 without the statement's retained recipe: %+v", rec)
	}
	stub.script = nil
	mu.Unlock()
	succeeds(`INSERT INTO messages (tenant_id, id) VALUES ('t', 'b')`)
	mu.Lock()
	defer mu.Unlock()
	if len(stub.applied) != 2 || stub.applied[0] != retained || stub.applied[1] == retained {
		t.Fatalf("applied %x, want the retained identity once and then the new statement", stub.applied)
	}
}

// A direct recipe whose plan no longer rebinds (its group changed) is
// re-planned under a new identity only when every execution of the old one
// proved it admitted nothing. Here the first execution may have been
// admitted (it returned a leader change, not ErrDurableSQLNotAdmitted), so a
// later pre-admission refusal of the same identity ends the statement as
// SQLSTATE 40003 with the recipe retained; a new identity could apply the
// write a second time. The next statement settles the retained identity
// first, exactly once.
func TestPostgreSQLUnrebindableDirectRecipeAfterPossibleAdmissionIsNotReplanned(t *testing.T) {
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 7
	path := filepath.Join(t.TempDir(), "writes")
	stub := &admissionScriptStub{directPlans: true,
		script: []error{gateway.ErrReplicatedLeader, barrierDeadlineRefusal()}}
	var mu sync.Mutex
	writer := openAdmissionWriter(t, path, authority, stub)
	t.Cleanup(func() {
		mu.Lock()
		w := writer
		mu.Unlock()
		_ = w.Close()
	})
	fails, succeeds := admissionTestEndpoint(t, authority, &mu, &writer)
	if fields := fails(admissionTestInsert); fields['C'] != "40003" {
		t.Fatalf("possibly admitted direct statement: fields=%q, want SQLSTATE 40003", fields)
	}
	mu.Lock()
	if len(stub.executed) != 2 || stub.executed[0] != stub.executed[1] || len(stub.applied) != 0 {
		execd, appl := stub.executed, stub.applied
		mu.Unlock()
		t.Fatalf("executed %x and applied %x, want the one identity twice and nothing applied", execd, appl)
	}
	retained := writer.record.Identity.RequestID
	if writer.record.Query == nil || writer.record.DirectPlan == nil || retained != stub.executed[0] {
		rec := writer.record
		mu.Unlock()
		t.Fatalf("40003 without the statement's retained direct recipe: %+v", rec)
	}
	mu.Unlock()
	succeeds(`INSERT INTO messages (tenant_id, id) VALUES ('t', 'b')`)
	mu.Lock()
	defer mu.Unlock()
	if len(stub.applied) != 2 || stub.applied[0] != retained || stub.applied[1] == retained {
		t.Fatalf("applied %x, want the retained identity once and then the new statement", stub.applied)
	}
}

// A recipe reopened from the journal has an unknown history: an execution
// before the restart may have been admitted. A refusal of its re-drive is
// therefore not proof that it never applies: the statement that found it
// answers SQLSTATE 40003 and the outbox keeps the recipe, which a later
// statement settles exactly once. The writer's previous-recipe gate answers
// that statement before its own exit reads the reopened recipe's admission
// state, so the state is asserted on the reopened writer directly too.
func TestPostgreSQLReopenedRecipeRefusalIsUnknownAndRetained(t *testing.T) {
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 7
	path := filepath.Join(t.TempDir(), "writes")
	// Before the restart: the statement's execution returns without a
	// definite outcome, and the recipe stays in the journal.
	stub := &admissionScriptStub{script: []error{errors.New("connection lost after the proposal")}}
	var mu sync.Mutex
	writer := openAdmissionWriter(t, path, authority, stub)
	t.Cleanup(func() {
		mu.Lock()
		w := writer
		mu.Unlock()
		_ = w.Close()
	})
	fails, succeeds := admissionTestEndpoint(t, authority, &mu, &writer)
	if fields := fails(admissionTestInsert); fields['C'] != "40003" {
		t.Fatalf("unknown outcome: fields=%q, want SQLSTATE 40003", fields)
	}
	mu.Lock()
	retained := writer.record.Identity.RequestID
	if writer.record.Query == nil {
		mu.Unlock()
		t.Fatal("unknown outcome left no recipe")
	}
	if err := writer.Close(); err != nil {
		mu.Unlock()
		t.Fatal(err)
	}
	writer = openAdmissionWriter(t, path, authority, stub)
	if writer.record.Identity.RequestID != retained || !writer.recipeMayBeAdmitted {
		gotID, may := writer.record.Identity.RequestID, writer.recipeMayBeAdmitted
		mu.Unlock()
		t.Fatalf("reopened recipe %x may-be-admitted=%v, want %x treated as possibly admitted",
			gotID, may, retained)
	}

	// After the restart every re-drive is refused before admission.
	for range 16 {
		stub.script = append(stub.script, barrierDeadlineRefusal())
	}
	mu.Unlock()
	if fields := fails(`INSERT INTO messages (tenant_id, id) VALUES ('t', 'b')`); fields['C'] != "40003" {
		t.Fatalf("refused re-drive of a reopened recipe: fields=%q, want SQLSTATE 40003", fields)
	}
	mu.Lock()
	if writer.record.Query == nil || writer.record.Identity.RequestID != retained || len(stub.applied) != 0 {
		rec, appl := writer.record, stub.applied
		mu.Unlock()
		t.Fatalf("refused re-drive dropped the reopened recipe %+v or applied %x", rec, appl)
	}
	stub.script = nil
	mu.Unlock()
	succeeds(`INSERT INTO messages (tenant_id, id) VALUES ('t', 'c')`)
	mu.Lock()
	defer mu.Unlock()
	if len(stub.applied) != 2 || stub.applied[0] != retained || stub.applied[1] == retained {
		t.Fatalf("applied %x, want the retained identity once and then the new statement", stub.applied)
	}
}

type retainedParentStub struct{ *admissionScriptStub }

func (*retainedParentStub) retainsDirectPlan(*gateway.DurableSQLDirectPlan) bool { return true }

func TestPostgreSQLDirectRetryUsesRetainedParent(t *testing.T) {
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 7
	stub := &retainedParentStub{&admissionScriptStub{directPlans: true, script: []error{gateway.ErrReplicatedLeader, barrierDeadlineRefusal()}}}
	var mu sync.Mutex
	writer := openAdmissionWriter(t, filepath.Join(t.TempDir(), "writes"), authority, stub)
	t.Cleanup(func() {
		mu.Lock()
		w := writer
		mu.Unlock()
		_ = w.Close()
	})
	_, succeeds := admissionTestEndpoint(t, authority, &mu, &writer)
	succeeds(admissionTestInsert)
	mu.Lock()
	defer mu.Unlock()
	if stub.prepares != 1 || len(stub.executed) != 3 || len(stub.applied) != 1 || stub.executed[0] != stub.applied[0] || stub.executed[1] != stub.applied[0] {
		t.Fatalf("prepared %d, executed %x, applied %x", stub.prepares, stub.executed, stub.applied)
	}
}
