package gateway

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
)

// openRoutedReadSession opens a session whose statements outside a
// transaction are routed reads, as on a gateway that serves durable writes.
func (h *liveRF3MultiShardHarness) openRoutedReadSession(t *testing.T) sqlDiagnosticWireSession {
	t.Helper()
	server, err := pgwire.NewServerWithBackend(&PostgreSQLBackend{
		Executor: h.executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return h.userAuth, nil
		},
		DistributedTxn: h.coord,
		Write: func(context.Context, serviceauthz.Authority, Query) (*Result, error) {
			return nil, errors.New("this session only reads")
		},
	}, pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	return openSQLDiagnosticWireSession(t, server)
}

const intentWaitScan = `SELECT id, n FROM messages ORDER BY id`

func startIntentWaitQuery(t *testing.T, session sqlDiagnosticWireSession, sql string) <-chan map[byte][][]byte {
	t.Helper()
	out := make(chan map[byte][][]byte, 1)
	go func() { out <- session.query(t, sql) }()
	return out
}

func requireIntentWaitRows(t *testing.T, messages map[byte][][]byte, want map[string]int) {
	t.Helper()
	got := map[string]string{}
	for _, row := range wireRows(t, messages) {
		got[row[0]] = row[1]
	}
	if len(got) != len(want) {
		t.Fatalf("rows %v, want %v", got, want)
	}
	for key, n := range want {
		if got[strconv.Quote(key)] != strconv.Itoa(n) {
			t.Fatalf("rows %v, want %v", got, want)
		}
	}
}

func requireStillWaiting(t *testing.T, scan <-chan map[byte][][]byte, wait time.Duration) {
	t.Helper()
	select {
	case messages := <-scan:
		t.Fatalf("the read ended while the transaction was pending: %q", messages)
	case <-time.After(wait):
	}
}

// A scan and a point read that meet an undecided transaction wait until it is
// decided and released, and return its rows. A statement timeout ends the
// wait, and a transaction's own scan is a serialization failure.
func TestLiveRF3ReadsWaitForPendingTransactions(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	a := newLiveRF3RecordGateway(t, h, time.Minute)
	session, ctx := h.openRoutedReadSession(t), context.Background()
	commitTS, participants := a.stageBoth(t, h, 1, liveRF3Row(h.leftKey, 41), liveRF3Row(h.rightKey, 42))

	wireRequireOK(t, session.query(t, `SET statement_timeout = '300ms'`), 'I')
	if state := wireErrorSQLState(t, session.query(t, intentWaitScan)); state != "57014" {
		t.Fatalf("scan past statement_timeout: SQLSTATE %s, want 57014", state)
	}
	wireRequireOK(t, session.query(t, `SET statement_timeout = 0`), 'I')

	wireRequireOK(t, session.query(t, `BEGIN`), 'T')
	if state := wireErrorSQLState(t, session.query(t, intentWaitScan)); state != "40001" {
		t.Fatalf("scan inside a transaction: SQLSTATE %s, want 40001", state)
	}
	wireRequireOK(t, session.query(t, `ROLLBACK`), 'I')

	point := h.openRoutedReadSession(t)
	scan := startIntentWaitQuery(t, session, intentWaitScan)
	read := startIntentWaitQuery(t, point, `SELECT id, n FROM messages WHERE id = '`+h.leftKey+`'`)
	// Longer than one handback, so the gateway has asked again.
	requireStillWaiting(t, scan, 1500*time.Millisecond)
	requireStillWaiting(t, read, 0)
	if err := a.decisions.PutDecision(ctx, distributedtxn.DecisionRecord{
		TxnID: 1, Status: distributedtxn.TxnDecisionCommitted, CommitTS: commitTS, Participants: participants,
	}); err != nil {
		t.Fatal(err)
	}
	for _, group := range participants {
		if err := a.store.ResolveIntent(ctx, group, 1, commitTS, true); err != nil {
			t.Fatal(err)
		}
	}
	requireIntentWaitRows(t, <-scan, map[string]int{h.leftKey: 41, h.rightKey: 42})
	requireIntentWaitRows(t, <-read, map[string]int{h.leftKey: 41})
}

// While a scan waits for a transaction on the left shard, another one commits
// on both shards. The right shard had already answered; keeping that answer
// would show the second transaction on the left shard alone.
func TestLiveRF3ScanNeverShowsHalfATransactionAfterWaiting(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	a := newLiveRF3RecordGateway(t, h, time.Minute)
	session := h.openRoutedReadSession(t)
	ctx, err := serviceauthzContext(h)
	if err != nil {
		t.Fatal(err)
	}
	clock := hlc.NewClock(nil, 50*time.Millisecond)
	readTS := clock.Now()
	first := distributedtxn.DecisionRecord{TxnID: 1, Status: distributedtxn.TxnDecisionPending,
		CommitTS: readTS.Next(), Participants: []uint64{h.leftGroup}}
	if err := a.decisions.PutDecision(ctx, first); err != nil {
		t.Fatal(err)
	}
	if err := a.store.StageIntents(ctx, h.leftGroup, 1, readTS, first.CommitTS, []distributedtxn.WriteIntent{{
		Op: distributedtxn.WriteOpPut, Key: EncodeDistributedKey("messages", h.leftKey2), Value: liveRF3Row(h.leftKey2, 70),
	}}); err != nil {
		t.Fatal(err)
	}
	scan := startIntentWaitQuery(t, session, intentWaitScan)
	requireStillWaiting(t, scan, 200*time.Millisecond)

	commitTS, participants := a.stageBoth(t, h, 2, liveRF3Row(h.leftKey, 71), liveRF3Row(h.rightKey, 72))
	if err := a.decisions.PutDecision(ctx, distributedtxn.DecisionRecord{
		TxnID: 2, Status: distributedtxn.TxnDecisionCommitted, CommitTS: commitTS, Participants: participants,
	}); err != nil {
		t.Fatal(err)
	}
	for _, group := range participants {
		if err := a.store.ResolveIntent(ctx, group, 2, commitTS, true); err != nil {
			t.Fatal(err)
		}
	}
	requireStillWaiting(t, scan, 100*time.Millisecond)
	first.Status = distributedtxn.TxnDecisionCommitted
	if first.CommitTS, err = a.store.PreparedTimestamp(h.leftGroup, 1); err != nil {
		t.Fatal(err)
	}
	if err := a.decisions.PutDecision(ctx, first); err != nil {
		t.Fatal(err)
	}
	if err := a.store.ResolveIntent(ctx, h.leftGroup, 1, first.CommitTS, true); err != nil {
		t.Fatal(err)
	}
	requireIntentWaitRows(t, <-scan, map[string]int{h.leftKey2: 70, h.leftKey: 71, h.rightKey: 72})
}

// The gateway of a committed transaction is gone before it released either
// shard. A scan on another gateway settles the transaction from its record,
// which its own wait on the shard could never do, and returns both rows.
func TestLiveRF3ScanSettlesLostGatewaysTransaction(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	a := newLiveRF3RecordGateway(t, h, time.Second)
	newLiveRF3RecordGateway(t, h, time.Second) // the reader's gateway
	session := h.openRoutedReadSession(t)
	commitTS, participants := a.stageBoth(t, h, 1, liveRF3Row(h.leftKey, 51), liveRF3Row(h.rightKey, 52))
	if err := a.decisions.PutDecision(context.Background(), distributedtxn.DecisionRecord{
		TxnID: 1, Status: distributedtxn.TxnDecisionCommitted, CommitTS: commitTS, Participants: participants,
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case messages := <-startIntentWaitQuery(t, session, intentWaitScan):
		requireIntentWaitRows(t, messages, map[string]int{h.leftKey: 51, h.rightKey: 52})
	case <-time.After(30 * time.Second):
		t.Fatal("the scan never settled the lost gateway's transaction")
	}
}

// The leader of a shard stops while a scan waits on it. The scan goes on at
// the next leader and returns the committed row.
func TestLiveRF3ScanWaitSurvivesLeaderChange(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	a := newLiveRF3RecordGateway(t, h, time.Minute)
	session, ctx := h.openRoutedReadSession(t), context.Background()
	commitTS, participants := a.stageBoth(t, h, 1, liveRF3Row(h.leftKey, 61), liveRF3Row(h.rightKey, 62))
	scan := startIntentWaitQuery(t, session, intentWaitScan)
	requireStillWaiting(t, scan, 200*time.Millisecond)
	old := liveRF3Leader(t, h.left.owners[:], h.left.group, 0)
	h.left.stopMember[old-1]()
	liveRF3Leader(t, h.left.owners[:], h.left.group, old)
	requireStillWaiting(t, scan, 0)
	if err := a.decisions.PutDecision(ctx, distributedtxn.DecisionRecord{
		TxnID: 1, Status: distributedtxn.TxnDecisionCommitted, CommitTS: commitTS, Participants: participants,
	}); err != nil {
		t.Fatal(err)
	}
	for _, group := range participants {
		if err := a.store.ResolveIntent(ctx, group, 1, commitTS, true); err != nil {
			t.Fatal(err)
		}
	}
	requireIntentWaitRows(t, <-scan, map[string]int{h.leftKey: 61, h.rightKey: 62})
}

// liveRF3Leader waits until a running member names a leader other than not.
func liveRF3Leader(t *testing.T, owners []*raftservice.Owner, group raftmember.GroupKey, not uint64) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for ctx.Err() == nil {
		for member, owner := range owners {
			if uint64(member+1) == not {
				continue
			}
			state, err := owner.Probe(ctx, group)
			if err == nil && state.Status.LeaderID != 0 && state.Status.LeaderID != not {
				return state.Status.LeaderID
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatal("no leader")
	return 0
}

// Reads that cannot see a pending transaction's rows neither wait for it nor
// fail, and those that can still wait.
func TestLiveRF3ReadsIgnorePendingRowsOutsideTheirRange(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	a := newLiveRF3RecordGateway(t, h, time.Minute)
	session, ctx := h.openRoutedReadSession(t), context.Background()
	commitTS, participants := a.stageBoth(t, h, 1, liveRF3Row(h.leftKey, 81), liveRF3Row(h.rightKey, 82))
	for _, sql := range []string{
		`SELECT id, n FROM messages WHERE id > 'm' ORDER BY id`,
		`SELECT id, n FROM messages WHERE id >= 'a' AND id < 'live-' ORDER BY id`,
		`SELECT id, n FROM messages WHERE id = '` + h.leftKey2 + `'`,
		`SELECT id, n FROM messages WHERE id IN ('` + h.leftKey2 + `', 'z')`,
	} {
		select {
		case messages := <-startIntentWaitQuery(t, session, sql):
			requireIntentWaitRows(t, messages, map[string]int{})
		case <-time.After(20 * time.Second):
			t.Fatalf("%s waits for rows outside its range", sql)
		}
	}
	waiting := map[string]<-chan map[byte][][]byte{}
	for _, sql := range []string{
		`SELECT id, n FROM messages WHERE id >= '` + h.leftKey + `' AND id <= '` + h.leftKey + `'`,
		`SELECT id, n FROM messages WHERE n = 81`,
		`SELECT m.id, m.n FROM messages m JOIN messages o ON o.id = m.id WHERE m.n = 81`,
	} {
		waiting[sql] = startIntentWaitQuery(t, h.openRoutedReadSession(t), sql)
	}
	time.Sleep(300 * time.Millisecond)
	for sql, read := range waiting {
		select {
		case messages := <-read:
			t.Fatalf("%s ended while the transaction was pending: %q", sql, messages)
		default:
		}
	}
	if err := a.decisions.PutDecision(ctx, distributedtxn.DecisionRecord{
		TxnID: 1, Status: distributedtxn.TxnDecisionCommitted, CommitTS: commitTS, Participants: participants,
	}); err != nil {
		t.Fatal(err)
	}
	for _, group := range participants {
		if err := a.store.ResolveIntent(ctx, group, 1, commitTS, true); err != nil {
			t.Fatal(err)
		}
	}
	for _, read := range waiting {
		requireIntentWaitRows(t, <-read, map[string]int{h.leftKey: 81})
	}
}
