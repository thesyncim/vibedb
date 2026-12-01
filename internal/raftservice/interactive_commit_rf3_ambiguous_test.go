package raftservice_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/shardservice"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

// TestInteractiveCommitRF3AmbiguousCreateThenNextCommitOnTheLane makes a
// COMMIT's ledger Create ambiguous (the proposal is held unsent and the
// caller sees a transport failure), then runs the next COMMIT on the same
// lane, which must re-read the lane's next sequence. The held Create reaches
// the cluster either between that re-read and the next COMMIT's own Create
// (so both claim one sequence) or after the next COMMIT has finished. Either
// way each request ends with one outcome under its own key and digest: the
// next COMMIT commits exactly its own rows, the held one writes nothing, and
// every admitted sequence ends in a terminal.
func TestInteractiveCommitRF3AmbiguousCreateThenNextCommitOnTheLane(t *testing.T) {
	for _, tc := range []struct {
		name string
		// heldFirst sends the held Create just before the next COMMIT's
		// Create; otherwise it is sent after the next COMMIT returns.
		heldFirst bool
	}{
		{name: "held Create applies first", heldFirst: true},
		{name: "held Create applies last", heldFirst: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, a, b, _ := newInteractiveRF3Pair(t)
			identity := interactiveLoadLaneIdentity(t)
			reader, err := gateway.NewReplicatedKeyReader(gateway.ReplicatedKeyReaderOptions{
				Catalog: a.catalog, Executor: a.native,
			})
			if err != nil {
				t.Fatal(err)
			}
			committer, err := gateway.NewInteractiveCommitter(gateway.InteractiveCommitterOptions{
				Requests: a.sql, Reader: reader, Tenant: interactiveRF3Tenant, Lanes: 1,
				OpenLane: func(context.Context, int) (gateway.InteractiveCommitLaneIdentity, error) {
					return identity, nil
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(committer.Close)
			a.committer = committer
			commit := func(id string, n int) error {
				t.Helper()
				tx := a.begin(t, ctx, driver.TxOptions{})
				interactiveRF3Exec(t, ctx, tx, `INSERT INTO orders_a (id, n) VALUES ('%s', %d)`, id, n)
				interactiveRF3Exec(t, ctx, tx, `INSERT INTO orders_b (id, n) VALUES ('%s', %d)`, id, n)
				commitCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
				defer cancel()
				return tx.Commit(commitCtx)
			}
			if err := commit("warm", 0); err != nil {
				t.Fatal(err)
			}

			a.client.armDeferredCreate(tc.heldFirst)
			heldErr := commit("held", 1)
			if !errors.Is(heldErr, durable.ErrCommitOutcomeUnknown) {
				t.Fatalf("COMMIT with a held Create: err=%v, want an unknown outcome", heldErr)
			}
			if err := commit("next", 2); err != nil {
				t.Fatalf("next COMMIT on the lane: %v", err)
			}
			held := a.client.releaseDeferred(ctx)
			if held == nil || !held.sent {
				t.Fatal("the Create was never held")
			}
			if held.err != nil || held.response == nil {
				t.Fatalf("held Create settlement: response=%+v err=%v", held.response, held.err)
			}
			// A late Create either applies or is refused; a refusal at
			// admission (the response is not a completion) applies nothing.
			heldAdmitted, settlement := false, fmt.Sprintf("response kind %d refusal %d",
				held.response.Kind, held.response.Refusal)
			if held.response.Kind == shardservice.ReplicatedCompletion {
				completion, err := replication.OpenCompletion(held.response.Completion)
				if err != nil {
					t.Fatal(err)
				}
				result, err := replicatedstate.OpenRequestLedgerCompletionResult(completion.ResultCode, completion.InlineResult)
				if err != nil {
					t.Fatal(err)
				}
				heldAdmitted = result.ResultCode == replicatedstate.ResultApplied
				settlement = fmt.Sprintf("ledger result code %d", result.ResultCode)
			}
			// Sent first, the held Create owns the sequence; sent last, the
			// sequence already belongs to the next COMMIT and it is refused.
			if heldAdmitted != tc.heldFirst {
				t.Fatalf("held Create %s (admitted=%t), want admitted=%t", settlement, heldAdmitted, tc.heldFirst)
			}
			// Applied first, the held Create took the sequence the next COMMIT
			// had just read: that COMMIT's own Create of it was refused, and it
			// was admitted at the following sequence.
			refusedCreates := 0
			for _, trace := range a.client.proposalTrace() {
				if trace.operation == requestledger.OperationCreate && !bytes.Equal(trace.inner, held.inner) &&
					trace.result.ResultCode != replicatedstate.ResultApplied {
					refusedCreates++
				}
			}
			if wantRefused := map[bool]int{true: 1, false: 0}[tc.heldFirst]; refusedCreates != wantRefused {
				t.Fatalf("%d Create proposals were refused, want %d", refusedCreates, wantRefused)
			}

			quiesce, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Minute)
			defer cancel()
			interactiveLoadQuiesce(t, quiesce, b)
			// The next COMMIT has exactly its own rows. The held COMMIT's
			// outcome was unknown to its client: once admitted, recovery may
			// finish it either way, but never in one table only; refused, it
			// wrote nothing.
			for _, row := range []struct{ id string }{{"warm"}, {"held"}, {"next"}} {
				var present [2]bool
				for index, table := range []string{"orders_a", "orders_b"} {
					value, found := a.committedValue(t, quiesce, table, row.id)
					want := map[string]int64{"warm": 0, "held": 1, "next": 2}[row.id]
					if found && value != want {
						t.Errorf("%s/%s: n=%d, want %d", table, row.id, value, want)
					}
					present[index] = found
				}
				switch {
				case present[0] != present[1]:
					t.Errorf("%s: orders_a present=%t orders_b present=%t", row.id, present[0], present[1])
				case row.id != "held" && !present[0]:
					t.Errorf("%s committed but its rows are absent", row.id)
				case row.id == "held" && !heldAdmitted && present[0]:
					t.Error("the held COMMIT was never admitted but its rows exist")
				}
				if row.id == "held" {
					t.Logf("held COMMIT rows present=%t", present[0])
				}
			}
			// Every admitted sequence ends in a terminal: reclamation reaches
			// the frontier only over terminal sequences.
			wantAdmitted := uint64(2)
			if heldAdmitted {
				wantAdmitted = 3
			}
			deadline := time.Now().Add(2 * time.Minute)
			for {
				reclaimErr := a.committer.ReclaimLanes(quiesce)
				status, statusErr := a.requests.IssuerLaneStatus(quiesce, identity.Key(1))
				if reclaimErr == nil && statusErr == nil && status.HighwaterSequence == status.AdmittedSequence {
					if status.AdmittedSequence != wantAdmitted {
						t.Fatalf("lane admitted %d sequences, want %d", status.AdmittedSequence, wantAdmitted)
					}
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("lane did not reclaim to its frontier: status=%+v reclaim=%v status=%v",
						status, reclaimErr, statusErr)
				}
				time.Sleep(100 * time.Millisecond)
			}
			if open, err := interactiveLoadOpenRequests(quiesce, b); err != nil || open != 0 {
				t.Fatalf("open requests after reclamation: %d (%v)", open, err)
			}
			t.Logf("held Create %s; lane admitted %d", settlement, wantAdmitted)
		})
	}
}

// TestInteractiveCommitRF3SessionCleanupUnknownKeepsTheOutcome reports the
// session Retire that cleans up after a wave as outcome unknown on every
// attempt of one proposal, as a leader that steps down after committing it
// does. The cleanup replays exactly; it must not turn a COMMIT whose waves
// all settled into an unknown outcome.
func TestInteractiveCommitRF3SessionCleanupUnknownKeepsTheOutcome(t *testing.T) {
	ctx, a, b, _ := newInteractiveRF3Pair(t)
	commit := func(id string, n int) error {
		t.Helper()
		tx := a.begin(t, ctx, driver.TxOptions{})
		interactiveRF3Exec(t, ctx, tx, `INSERT INTO orders_a (id, n) VALUES ('%s', %d)`, id, n)
		interactiveRF3Exec(t, ctx, tx, `INSERT INTO orders_b (id, n) VALUES ('%s', %d)`, id, n)
		commitCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		return tx.Commit(commitCtx)
	}
	if err := commit("warm", 0); err != nil {
		t.Fatal(err)
	}
	a.client.armUnknownSessionRetires(9)
	if err := commit("cleanup", 1); err != nil {
		t.Fatalf("COMMIT whose session cleanup met an unknown outcome: %v", err)
	}
	a.client.mu.Lock()
	left := a.client.unknownSessionRetires
	a.client.mu.Unlock()
	if left != 0 {
		t.Fatalf("%d armed unknown session Retires were never met: the fault exercised nothing", left)
	}
	for _, table := range []string{"orders_a", "orders_b"} {
		if value, found := a.committedValue(t, ctx, table, "cleanup"); !found || value != 1 {
			t.Fatalf("%s/cleanup: found=%t n=%d", table, found, value)
		}
	}
	b.requireNoOpenRequests(t, ctx)
}
