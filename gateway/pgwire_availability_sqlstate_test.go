package gateway

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/shardservice"
)

// A read admits nothing, so a read that fails because its group has no
// reachable leader, or because every replica refuses it with a stale serving
// fence, must reach a PostgreSQL client as a retryable 40001 once the
// gateway's own retries are spent, never as XX000.
func TestPostgreSQLReadAvailabilityFailureIsRetryable(t *testing.T) {
	for _, tc := range []struct {
		name    string
		arrange func(*followerReadTestTransport)
		message string
	}{
		{"no reachable leader", func(c *followerReadTestTransport) { c.leader = 0 }, ErrReplicatedLeader.Error()},
		// A refused fence sends the gateway to rediscover the leader; once
		// that is spent the read reports no reachable leader.
		{"stale serving fence", func(c *followerReadTestTransport) {
			c.queryRefusal = shardservice.ReplicatedRefusalStaleFence
		}, ErrReplicatedLeader.Error()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, _, client, _ := newReadPolicyPGServer(t, DefaultProfiles())
			session := openSQLDiagnosticWireSession(t, server)
			client.mu.Lock()
			tc.arrange(client)
			client.mu.Unlock()
			for _, sql := range []string{readPolicyPointSQL, readPolicyScatterSQL} {
				fields := sqlDiagnosticErrorFields(t, session.query(t, sql))
				if fields['C'] != "40001" || !strings.Contains(fields['M'], tc.message) {
					t.Fatalf("%s: %s error fields=%q, want 40001 naming %q", tc.name, sql, fields, tc.message)
				}
			}
			// The session survives the refusal and serves the next statement.
			client.mu.Lock()
			client.leader, client.queryRefusal = 2, shardservice.ReplicatedRefusalNone
			client.mu.Unlock()
			if rows := readPolicyRows(t, session, readPolicyPointSQL); len(rows) != 1 {
				t.Fatalf("read after recovery rows=%v", rows)
			}
		})
	}
}

// Eight sessions issue point reads while the table's group loses its leader
// and elects another in a later term. Every read either succeeds or fails
// with the retryable 40001; none sees XX000 or a closed connection.
func TestPostgreSQLPointReadsAcrossLeaderChange(t *testing.T) {
	server, _, client, _ := newReadPolicyPGServer(t, DefaultProfiles())
	client.mu.Lock()
	client.strongNeedsLeader = true
	client.mu.Unlock()
	const sessions = 8
	wire := make([]sqlDiagnosticWireSession, sessions)
	for i := range wire {
		wire[i] = openSQLDiagnosticWireSession(t, server)
	}
	// Reads run before, during and after the change: the group is leaderless
	// for 300 ms, then member 3 leads in term 4.
	changed := make(chan struct{})
	go func() {
		defer close(changed)
		time.Sleep(100 * time.Millisecond)
		client.mu.Lock()
		client.leader = 0
		client.mu.Unlock()
		time.Sleep(300 * time.Millisecond)
		client.mu.Lock()
		client.leader, client.terms = 3, map[uint64]uint64{1: 4, 2: 4, 3: 4}
		client.mu.Unlock()
	}()
	until := time.Now().Add(700 * time.Millisecond)
	type outcome struct{ ok, retryable, other int }
	results := make([]outcome, sessions)
	failures := make([]string, sessions)
	var wg sync.WaitGroup
	for i := range wire {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for time.Now().Before(until) {
				messages := wire[i].query(t, readPolicyPointSQL)
				if len(messages['E']) == 0 {
					if len(messages['D']) != 1 {
						failures[i] = fmt.Sprintf("read returned %d rows", len(messages['D']))
						return
					}
					results[i].ok++
					continue
				}
				code := errorCode(messages['E'][0])
				if code == "40001" {
					results[i].retryable++
					continue
				}
				results[i].other++
				failures[i] = fmt.Sprintf("SQLSTATE %s: %q", code, messages['E'][0])
				return
			}
		}(i)
	}
	wg.Wait()
	<-changed
	var total outcome
	for i := range results {
		if failures[i] != "" {
			t.Fatalf("session %d: %s", i, failures[i])
		}
		total.ok += results[i].ok
		total.retryable += results[i].retryable
	}
	t.Logf("reads ok=%d retryable=%d", total.ok, total.retryable)
	client.mu.Lock()
	served := map[uint64]int{}
	for _, leg := range client.queries {
		served[leg.member]++
	}
	client.mu.Unlock()
	if served[2] == 0 || served[3] == 0 {
		t.Fatalf("query legs by member=%v, want reads served by both the old and the new leader", served)
	}
	if total.ok == 0 {
		t.Fatal("no read succeeded across the leader change")
	}
	// After the change every session is served by the new leader.
	for i := range wire {
		if rows := readPolicyRows(t, wire[i], readPolicyPointSQL); len(rows) != 1 {
			t.Fatalf("session %d after the leader change rows=%v", i, rows)
		}
	}
}

func errorCode(body []byte) string {
	for _, field := range strings.Split(string(body), "\x00") {
		if strings.HasPrefix(field, "C") {
			return field[1:]
		}
	}
	return ""
}

// newWriteClassPGServer serves the read-policy test catalog with a write
// function under the test's control.
func newWriteClassPGServer(t *testing.T, write func(Query) error, batch, transactions bool) (*pgwire.Server, *followerReadTestTransport) {
	t.Helper()
	executor, _, client := newTwoGroupFollowerReadExecutor(t, DefaultProfiles())
	client.value = `{"id":"a"}`
	authority := serviceauthz.Authority{Node: [16]byte{0x71}, Generation: 1}
	backend := &PostgreSQLBackend{
		Executor: executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return authority, nil
		},
		Write: func(_ context.Context, _ serviceauthz.Authority, q Query) (*Result, error) {
			if err := write(q); err != nil {
				return nil, err
			}
			return &Result{Kind: shardservice.ResponseCompletion, RowsAffected: 1}, nil
		},
	}
	if transactions {
		backend.DistributedTxn = newTransactionLegs(t, executor, client)
	}
	if batch {
		// A block's buffered writes are committed as one batch. With a batch
		// writer every write, autocommit or not, is buffered to COMMIT.
		backend.WriteBatch = func(_ context.Context, _ serviceauthz.Authority, queries []Query) (*Result, error) {
			for _, q := range queries {
				if err := write(q); err != nil {
					return nil, err
				}
			}
			return &Result{Kind: shardservice.ResponseCompletion, RowsAffected: int64(len(queries))}, nil
		}
	}
	server, err := pgwire.NewServerWithBackend(backend, pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	return server, client
}

// A write is 40001 only with positive proof that nothing was admitted;
// an unavailable group without that proof is 40003, because the write may
// have applied. A transaction that fails before its COMMIT is such proof.
// Data refusals keep their own class.
func TestPostgreSQLWriteAvailabilityClassRequiresProof(t *testing.T) {
	const direct = `UPDATE messages SET body = 'x' WHERE id = 'a'`
	const general = `UPDATE messages SET body = 'x' WHERE body = 'y'`
	const fromSelect = `INSERT INTO messages SELECT id FROM messages`
	notAdmitted := errors.Join(ErrDurableSQLNotAdmitted, ErrReplicatedLeader)
	for _, tc := range []struct {
		name    string
		sql     string
		leader  uint64
		write   func(Query) error
		code    string
		inBlock bool
		ownTx   bool // refused as one request, so it runs in its own transaction
	}{
		{name: "unavailable after admission, untagged", sql: direct, leader: 2,
			write: func(Query) error { return ErrReplicatedLeader }, code: "40003"},
		{name: "stale fence, untagged", sql: direct, leader: 2,
			write: func(Query) error { return raftservice.ErrServingFence }, code: "40003"},
		{name: "not admitted and unavailable", sql: direct, leader: 2,
			write: func(Query) error { return notAdmitted }, code: "40001"},
		// Without a transaction coordinator, no path rereads and rewrites
		// the rows one request at a time.
		{name: "too general for one request", sql: general, leader: 2,
			write: func(Query) error { return ErrReplicatedSQLTransactionUnsupported }, code: "0A000"},
		{name: "INSERT SELECT: proof from one of its requests is not proof", sql: fromSelect, leader: 2,
			write: func(q Query) error {
				if q.SQL == fromSelect {
					return ErrReplicatedSQLTransactionUnsupported
				}
				return notAdmitted
			}, code: "40003"},
		{name: "own transaction: its read finds no leader", sql: general, leader: 0, ownTx: true,
			write: func(q Query) error {
				if q.SQL == general {
					return ErrReplicatedSQLTransactionUnsupported
				}
				return nil
			}, code: "40001"},
		{name: "data refusal keeps its class", sql: direct, leader: 2,
			write: func(Query) error {
				return &ReplicatedDataRefusalError{Code: replicatedstate.ResultKeyExists, Table: "messages"}
			}, code: "23505"},
		{name: "COMMIT of a block is never proof", sql: direct, leader: 2, inBlock: true,
			write: func(Query) error { return notAdmitted }, code: "40003"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, client := newWriteClassPGServer(t, tc.write, tc.inBlock, tc.ownTx)
			client.mu.Lock()
			client.leader = tc.leader
			client.mu.Unlock()
			session := openSQLDiagnosticWireSession(t, server)
			statement := tc.sql
			if tc.inBlock {
				readPolicyCommand(t, session, "BEGIN")
				readPolicyCommand(t, session, tc.sql)
				statement = "COMMIT"
			}
			fields := sqlDiagnosticErrorFields(t, session.query(t, statement))
			if fields['C'] != tc.code {
				t.Fatalf("%s: error fields=%q, want SQLSTATE %s", statement, fields, tc.code)
			}
		})
	}
}
