package gateway

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/shardservice"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// mergeGateway is one gateway wired as the runtime wires it: an autocommit
// Write, interactive transactions, and transaction records on the shards.
type mergeGateway struct {
	data         *ReplicatedExecutor
	participants *ReplicatedShardParticipantStore
	server       *pgwire.Server
	writes       atomic.Int64
	beforeWrite  func()
	// refuse sends every UPDATE and DELETE into its own transaction, as the
	// one-request path does with a condition it does not cover.
	refuse bool
}

func openMergeGateway(t *testing.T, h *liveRF3ParityHarness, lease time.Duration) *mergeGateway {
	t.Helper()
	_, data, executor, participants, _, _ := h.openGateway(t)
	return wireMergeGateway(t, h.userAuth, data, executor, participants, lease)
}

func wireMergeGateway(
	t *testing.T, authority serviceauthz.Authority, data *ReplicatedExecutor, executor *Executor,
	participants *ReplicatedShardParticipantStore, lease time.Duration,
) *mergeGateway {
	t.Helper()
	gw := &mergeGateway{data: data, participants: participants}
	decisions, err := NewReplicatedDecisionStore(ReplicatedDecisionStoreOptions{Participants: participants, Lease: lease})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = decisions.Close() })
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock: hlc.NewClock(nil, 0), Participants: participants, Decisions: decisions,
		Isolation: distributedtxn.IsolationSerializable, PendingTxnTTL: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	gw.server, err = pgwire.NewServerWithBackend(&PostgreSQLBackend{
		Executor:  executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
		Write: func(ctx context.Context, _ serviceauthz.Authority, q Query) (*Result, error) {
			gw.writes.Add(1)
			if gw.refuse {
				return nil, ErrReplicatedSQLTransactionUnsupported
			}
			if gw.beforeWrite != nil {
				gw.beforeWrite()
			}
			dtx, err := executor.BeginDistributedTx(ctx, coord, sqldriver.TxOptions{})
			if err != nil {
				return nil, err
			}
			res, err := dtx.ExecSQL(ctx, q.SQL, decodeShardParamsToArgs(q.Params))
			if err != nil {
				return nil, errors.Join(err, dtx.Rollback(ctx))
			}
			if _, err := dtx.Commit(ctx); err != nil {
				return nil, err
			}
			return &Result{Kind: shardservice.ResponseCompletion, RowsAffected: res.RowsAffected}, nil
		},
		DistributedTxn: coord,
	}, pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = gw.server.Close() })
	return gw
}

func (gw *mergeGateway) rows(t *testing.T, sql string) string {
	t.Helper()
	return fmt.Sprint(wireRows(t, openSQLDiagnosticWireSession(t, gw.server).query(t, sql)))
}

// A MERGE decides from the rows it read. On a target with a global index, a
// write another gateway commits before the MERGE does must fail the MERGE,
// both in autocommit and in a transaction block.
func TestLiveRF3MergeGlobalIndexConcurrentWrite(t *testing.T) {
	h := newLiveRF3ParityHarness(t)
	a := openMergeGateway(t, h, 10*time.Second)
	b := openMergeGateway(t, h, 10*time.Second)
	merging := openSQLDiagnosticWireSession(t, a.server)
	other := openSQLDiagnosticWireSession(t, b.server)

	next := 0
	for _, action := range []struct{ name, when string }{
		{"update", `WHEN MATCHED THEN UPDATE SET score = u.score + 1`},
		{"delete", `WHEN MATCHED AND u.score = 10 THEN DELETE`},
	} {
		for _, rows := range []int{1, 2} {
			for _, block := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/rows=%d/block=%t", action.name, rows, block), func(t *testing.T) {
					left, right := h.leftIDs[next], h.rightIDs[next]
					wireRequireOK(t, other.query(t, fmt.Sprintf(
						`INSERT INTO users (id, email, score) VALUES (%d, '%s', 10), (%d, '%s', 10)`,
						left, h.rightEmails[next], right, h.leftEmails[next])), 'I')
					next++
					source := fmt.Sprintf(`(%d)`, left)
					if rows == 2 {
						source += fmt.Sprintf(`, (%d)`, right)
					}
					merge := fmt.Sprintf(`MERGE INTO users u USING (VALUES %s) s(id) ON u.id = s.id %s`, source, action.when)
					concurrent := func() {
						wireRequireOK(t, other.query(t, fmt.Sprintf(`UPDATE users SET score = 500 WHERE id = %d`, left)), 'I')
					}

					var got map[byte][][]byte
					if block {
						wireRequireOK(t, merging.query(t, `BEGIN`), 'T')
						wireRequireOK(t, merging.query(t, merge), 'T')
						concurrent()
						got = merging.query(t, `COMMIT`)
					} else {
						var once sync.Once
						var ran atomic.Bool
						inject := func() { once.Do(func() { concurrent(); ran.Store(true) }) }
						a.beforeWrite = inject
						a.participants.setBeforeProposeHook(func(distributedtxn.ReplicatedOperation, uint64, []byte) { inject() })
						got = merging.query(t, merge)
						a.participants.setBeforeProposeHook(nil)
						a.beforeWrite = nil
						if !ran.Load() {
							t.Fatal("the concurrent write did not run")
						}
					}
					if len(got['E']) == 0 {
						t.Errorf("MERGE succeeded over a concurrent write")
					} else if state := wireErrorSQLState(t, got); state != "40001" {
						t.Errorf("SQLSTATE = %s, want 40001", state)
					}
					if got, want := b.rows(t, fmt.Sprintf(`SELECT score FROM users WHERE id = %d`, left)), "[[500]]"; got != want {
						t.Errorf("concurrently updated row = %s, want %s", got, want)
					}
					if got, want := b.rows(t, fmt.Sprintf(`SELECT score FROM users WHERE id = %d`, right)), "[[10]]"; got != want {
						t.Errorf("other row = %s, want %s", got, want)
					}
				})
			}
		}
	}
	if n := a.writes.Load(); n != 0 {
		t.Fatalf("MERGE sent %d single-row writes", n)
	}
}

// Concurrent increments through MERGE and UPDATE on two gateways: every
// success is counted once, every conflict is reported.
func TestLiveRF3MergeGlobalIndexConcurrentIncrements(t *testing.T) {
	h := newLiveRF3ParityHarness(t)
	a := openMergeGateway(t, h, 10*time.Second)
	b := openMergeGateway(t, h, 10*time.Second)
	left, right := h.leftIDs[0], h.rightIDs[0]
	wireRequireOK(t, openSQLDiagnosticWireSession(t, a.server).query(t, fmt.Sprintf(
		`INSERT INTO users (id, email, score) VALUES (%d, '%s', 0), (%d, '%s', 0)`,
		left, h.rightEmails[0], right, h.leftEmails[0])), 'I')

	merge := fmt.Sprintf(`MERGE INTO users u USING (VALUES (%d), (%d)) s(id) ON u.id = s.id WHEN MATCHED THEN UPDATE SET score = u.score + 1`, left, right)
	update := fmt.Sprintf(`UPDATE users SET score = score + 1 WHERE id IN (%d, %d)`, left, right)
	var applied, conflicts atomic.Int64
	var wg sync.WaitGroup
	for _, worker := range []struct {
		gw  *mergeGateway
		sql string
	}{{a, merge}, {b, merge}, {b, update}} {
		c := openSQLDiagnosticWireSession(t, worker.gw.server)
		wg.Go(func() {
			for range 15 {
				got := c.query(t, worker.sql)
				if len(got['E']) == 0 {
					applied.Add(1)
				} else if state := wireErrorSQLState(t, got); state == "40001" || state == "40P01" {
					conflicts.Add(1)
				} else {
					t.Errorf("%s: SQLSTATE %s: %q", worker.sql, state, got['E'])
				}
			}
		})
	}
	wg.Wait()
	want := fmt.Sprintf("[[%d] [%d]]", applied.Load(), applied.Load())
	if got := a.rows(t, `SELECT score FROM users ORDER BY id`); got != want {
		t.Fatalf("scores = %s after %d successes and %d conflicts, want %s", got, applied.Load(), conflicts.Load(), want)
	}
	t.Logf("%d successes, %d conflicts", applied.Load(), conflicts.Load())
}

// The gateway is lost before its nth proposal of a two-shard MERGE. Another
// gateway then sees every row action or none, and index entries that agree.
func TestLiveRF3MergeGlobalIndexGatewayLoss(t *testing.T) {
	h := newLiveRF3ParityHarness(t)
	left, right := h.leftIDs[0], h.rightIDs[0]
	b := openMergeGateway(t, h, time.Second)
	c := openSQLDiagnosticWireSession(t, b.server)
	wireRequireOK(t, c.query(t, fmt.Sprintf(
		`INSERT INTO users (id, email, score) VALUES (%d, '%s', 0), (%d, '%s', 0)`,
		left, h.rightEmails[0], right, h.leftEmails[0])), 'I')

	score, done, undone := 0, 0, 0
	for lost := int64(1); ; lost++ {
		if lost > 32 {
			t.Fatal("the MERGE never completed")
		}
		a := openMergeGateway(t, h, time.Second)
		var proposals atomic.Int64
		a.participants.setBeforeProposeHook(func(distributedtxn.ReplicatedOperation, uint64, []byte) {
			if proposals.Add(1) == lost {
				_ = a.data.client.(io.Closer).Close()
			}
		})
		oldEmails := [2]string{h.rightEmails[score], h.leftEmails[score]}
		newEmails := [2]string{h.rightEmails[score+1], h.leftEmails[score+1]}
		got := openSQLDiagnosticWireSession(t, a.server).query(t, fmt.Sprintf(
			`MERGE INTO users u USING (VALUES (%d, '%s'), (%d, '%s')) s(id, email) ON u.id = s.id
			 WHEN MATCHED THEN UPDATE SET score = u.score + 1, email = s.email`,
			left, newEmails[0], right, newEmails[1]))
		reported := len(got['E']) == 0
		survived := proposals.Load() < lost
		time.Sleep(1200 * time.Millisecond) // the lost gateway's lease
		if _, err := b.participants.RecoverInteractiveRecords(t.Context()); err != nil {
			t.Fatalf("loss before proposal %d: recovery: %v", lost, err)
		}

		row := func(score int) string { return fmt.Sprintf("[[%d] [%d]]", score, score) }
		scores := b.rows(t, `SELECT score FROM users ORDER BY id`)
		applied := scores == row(score+1)
		if !applied && scores != row(score) {
			t.Fatalf("loss before proposal %d: scores = %s, want both %d or both %d", lost, scores, score, score+1)
		}
		if reported && !applied {
			t.Fatalf("loss before proposal %d: reported success, scores = %s", lost, scores)
		}
		present, absent := oldEmails, newEmails
		if applied {
			present, absent = newEmails, oldEmails
			score++
			done++
		} else {
			undone++
		}
		for i, id := range []int{left, right} {
			if got, want := b.rows(t, fmt.Sprintf(`SELECT id FROM users WHERE email = '%s'`, present[i])), fmt.Sprintf("[[%d]]", id); got != want {
				t.Fatalf("loss before proposal %d: email %s finds %s, want %s", lost, present[i], got, want)
			}
			// The other address is free: a stale index entry would refuse it.
			free := h.leftIDs[11]
			wireRequireOK(t, c.query(t, fmt.Sprintf(`INSERT INTO users (id, email, score) VALUES (%d, '%s', 0)`, free, absent[i])), 'I')
			wireRequireOK(t, c.query(t, fmt.Sprintf(`DELETE FROM users WHERE id = %d`, free)), 'I')
		}
		t.Logf("loss before proposal %d: reported=%t applied=%t", lost, reported, applied)
		if survived {
			if !reported {
				t.Fatalf("MERGE failed without a loss: %q", got['E'])
			}
			break
		}
	}
	if done < 2 || undone == 0 {
		t.Fatalf("losses covered %d applied and %d undone statements", done, undone)
	}
}

// A gateway cut off from the shards reports 40001 only for a statement that
// changed nothing, because a client then sends it again. Cut off before the
// statement reads, that is certain. From the first proposal of its COMMIT on
// it is 40001 or 40003, and never 40001 for a statement that was applied.
func TestLiveRF3WriteClassAroundCommit(t *testing.T) {
	h := newLiveRF3ParityHarness(t)
	left, right := h.leftIDs[0], h.rightIDs[0]
	b := openMergeGateway(t, h, time.Second)
	c := openSQLDiagnosticWireSession(t, b.server)
	reset := func() {
		wireRequireOK(t, c.query(t, `DELETE FROM users WHERE score < 100`), 'I')
		wireRequireOK(t, c.query(t, fmt.Sprintf(
			`INSERT INTO users (id, email, score) VALUES (%d, '%s', 0), (%d, '%s', 0)`,
			left, h.rightEmails[0], right, h.leftEmails[0])), 'I')
	}
	const before = "[[0] [0]]"
	update := `UPDATE users SET score = score + 1 WHERE score < 100`
	for _, tc := range []struct {
		name, sql, after string
		block            bool
	}{
		{name: "UPDATE", sql: update, after: "[[1] [1]]"},
		{name: "UPDATE in a block", sql: update, after: "[[1] [1]]", block: true},
		{name: "DELETE", sql: `DELETE FROM users WHERE score < 100`, after: "[]"},
		{name: "MERGE", after: "[[1] [1]]", sql: fmt.Sprintf(
			`MERGE INTO users u USING (VALUES (%d), (%d)) s(id) ON u.id = s.id WHEN MATCHED THEN UPDATE SET score = u.score + 1`, left, right)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			unknown := 0
			for lost := int64(0); ; lost++ {
				if lost > 32 {
					t.Fatal("the statement never completed")
				}
				reset()
				a := openMergeGateway(t, h, time.Second)
				a.refuse = true
				session := openSQLDiagnosticWireSession(t, a.server)
				var proposals atomic.Int64
				a.participants.setBeforeProposeHook(func(distributedtxn.ReplicatedOperation, uint64, []byte) {
					if proposals.Add(1) == lost {
						_ = a.data.client.(io.Closer).Close()
					}
				})
				if tc.block {
					wireRequireOK(t, session.query(t, `BEGIN`), 'T')
				}
				if lost == 0 {
					_ = a.data.client.(io.Closer).Close()
				}
				got := session.query(t, tc.sql)
				if tc.block && len(got['E']) == 0 {
					got = session.query(t, `COMMIT`)
				}
				completed := lost > 0 && proposals.Load() < lost
				time.Sleep(1200 * time.Millisecond) // the lost gateway's lease
				if _, err := b.participants.RecoverInteractiveRecords(t.Context()); err != nil {
					t.Fatalf("loss before proposal %d: recovery: %v", lost, err)
				}
				rows := b.rows(t, `SELECT score FROM users ORDER BY id`)
				if rows != before && rows != tc.after {
					t.Fatalf("loss before proposal %d: scores = %s, want %s or %s", lost, rows, before, tc.after)
				}
				if len(got['E']) == 0 {
					if rows != tc.after {
						t.Fatalf("loss before proposal %d: reported success, scores = %s", lost, rows)
					}
				} else {
					state := wireErrorSQLState(t, got)
					t.Logf("loss before proposal %d: %s, scores = %s", lost, state, rows)
					switch {
					case state == "40001" && rows == before:
					case state == "40003" && lost > 0:
						unknown++
					default:
						t.Fatalf("loss before proposal %d: %q, scores = %s", lost, got['E'], rows)
					}
				}
				if completed {
					if len(got['E']) != 0 {
						t.Fatalf("failed without a loss: %q", got['E'])
					}
					break
				}
			}
			if unknown == 0 {
				t.Fatal("no loss during COMMIT left the outcome unknown")
			}
		})
	}
}
