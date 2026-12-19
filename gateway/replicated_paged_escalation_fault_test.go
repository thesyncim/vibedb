package gateway

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
)

// TestLiveRF3EscalatedWriteSurvivesGatewayCrash kills the gateway in the
// middle of an escalated autocommit INSERT, once before the commit decision
// and once between release pages after it. A replacement gateway recovering
// the same decision journal settles the statement all or nothing, and a
// client retry applies it at most once.
func TestLiveRF3EscalatedWriteSurvivesGatewayCrash(t *testing.T) {
	for _, tc := range []struct {
		name      string
		crashOp   distributedtxn.ReplicatedOperation
		crashAt   int32
		committed bool
	}{
		{name: "before decision", crashOp: distributedtxn.ReplicatedStagePrepareTargetPage, crashAt: 2},
		{name: "between release pages", crashOp: distributedtxn.ReplicatedApplyReleaseTargetPage, crashAt: 2, committed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testEscalatedWriteCrash(t, tc.crashOp, tc.crashAt, tc.committed)
		})
	}
}

func testEscalatedWriteCrash(t *testing.T, crashOp distributedtxn.ReplicatedOperation, crashAt int32, wantCommitted bool) {
	h := newLiveRF3MultiShardHarness(t)
	journalPath := filepath.Join(t.TempDir(), "gateway.txn-decisions")
	salt := [16]byte{0xe5, 0xca, 0x1a, 0x7e}

	openGateway := func() (*distributedtxn.Journal, *ReplicatedShardParticipantStore, *distributedtxn.InteractiveCoordinator, *pgwire.Server) {
		t.Helper()
		journal, err := distributedtxn.OpenJournal(journalPath)
		if err != nil {
			t.Fatal(err)
		}
		store, err := NewReplicatedShardParticipantStore(ReplicatedShardParticipantStoreOptions{
			Catalog: h.holder, Executor: h.replicated, Authority: h.userAuth,
			RecoveryAuthority: h.internalAuth, InstanceSalt: salt,
		})
		if err != nil {
			t.Fatal(err)
		}
		coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
			Clock: hlc.NewClock(nil, 50*time.Millisecond), Decisions: journal,
			Participants: store, Isolation: distributedtxn.IsolationSerializable,
		})
		if err != nil {
			t.Fatal(err)
		}
		server, err := pgwire.NewServerWithBackend(&PostgreSQLBackend{
			Executor: h.executor,
			Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
				return h.userAuth, nil
			},
			// The one-request lane refuses the statement for its size, so it
			// escalates to an interactive transaction.
			Write: func(context.Context, serviceauthz.Authority, Query) (*Result, error) {
				return nil, ErrTransactionMutationLimit
			},
			DistributedTxn: coord,
		}, pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = server.Close() })
		return journal, store, coord, server
	}

	journalA, storeA, _, serverA := openGateway()
	crashed := make(chan struct{})
	// Gateway A stops at the crash point and stays silent until the test
	// has recovered and checked everything; then it resumes as a zombie,
	// whose late commands must change nothing.
	zombie := make(chan struct{})
	var seen atomic.Int32
	storeA.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, groupID uint64, cmd []byte) {
		if op == crashOp && seen.Add(1) == crashAt {
			close(crashed)
		}
		select {
		case <-crashed:
			<-zombie
		default:
		}
	})

	const rows = 3*256 + 9
	var insert strings.Builder
	insert.WriteString(`INSERT INTO messages (id, n) VALUES `)
	for i := 0; i < rows; i++ {
		if i > 0 {
			insert.WriteString(", ")
		}
		fmt.Fprintf(&insert, "('crash-%05d', %d)", i, i)
	}
	clientA := openSQLDiagnosticWireSession(t, serverA)
	doneA := make(chan struct{})
	go func() {
		defer close(doneA)
		typedProtocolPipeline(clientA.conn, typedProtocolFrame('Q', typedProtocolCString(nil, insert.String())))
	}()
	select {
	case <-crashed:
	case <-time.After(5 * time.Minute):
		t.Fatal("the escalated statement never reached the crash point")
	}
	<-doneA
	_ = journalA.Close()
	zombieReleased := false
	releaseZombie := func() {
		if !zombieReleased {
			zombieReleased = true
			close(zombie)
			// Gateway A wakes up and finishes its stale attempt; read its
			// late answer so its session can close.
			_ = sqlDiagnosticProtocolMessages(t, clientA.conn, clientA.reader)
		}
	}
	defer releaseZombie()

	journalB, _, coordB, serverB := openGateway()
	t.Cleanup(func() { _ = journalB.Close() })
	if err := coordB.Recover(context.Background()); err != nil {
		t.Fatalf("recover: %v", err)
	}
	unresolved, err := journalB.ListUnresolvedDecisions(context.Background())
	if err != nil || len(unresolved) != 0 {
		t.Fatalf("unresolved decisions after recovery: %d, %v", len(unresolved), err)
	}

	client := openSQLDiagnosticWireSession(t, serverB)
	count := func() int {
		t.Helper()
		got := wireRows(t, client.query(t, `SELECT count(*) FROM messages WHERE n >= 0`))
		var n int
		if _, err := fmt.Sscan(got[0][0], &n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	want := 0
	if wantCommitted {
		want = rows
	}
	if got := count(); got != want {
		t.Fatalf("after recovery %d rows are visible, want %d", got, want)
	}
	// The client retries the statement it never saw answered.
	retry := client.query(t, insert.String())
	if wantCommitted {
		if got := wireErrorSQLState(t, retry); got != "23505" {
			t.Fatalf("retry of a committed statement: SQLSTATE %s, want 23505", got)
		}
	} else {
		wireRequireOK(t, retry, 'I')
	}
	if got := count(); got != rows {
		t.Fatalf("after the retry %d rows are visible, want exactly %d", got, rows)
	}
	// The crashed gateway's delayed commands land last and change nothing.
	releaseZombie()
	if got := count(); got != rows {
		t.Fatalf("after the stale gateway resumed %d rows are visible, want exactly %d", got, rows)
	}
}
