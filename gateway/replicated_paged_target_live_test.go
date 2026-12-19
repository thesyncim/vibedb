package gateway

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// TestLiveRF3PagedTargetCommitAndAbort commits a single-group transaction
// larger than one command through the paged two-phase path, then aborts
// one whose last page is refused and checks no page stays behind.
func TestLiveRF3PagedTargetCommitAndAbort(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	ctx, err := serviceauthz.WithAuthority(context.Background(), h.userAuth)
	if err != nil {
		t.Fatal(err)
	}
	_, _, autocommitSrv := h.openGatewayStack(t)
	autoSess := openSQLDiagnosticWireSession(t, autocommitSrv)

	const rows = 1000
	keys := discoverShardKeys(t, h, "left", 2*rows)
	commitKeys, abortKeys := keys[:rows], keys[rows:]

	readAll := func(pks []string) int {
		t.Helper()
		encoded := make([][]byte, len(pks))
		for i, pk := range pks {
			encoded[i] = EncodeDistributedKey("messages", pk)
		}
		tx, err := h.coord.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		found := 0
		for start := 0; start < len(encoded); start += 128 {
			_, ok, err := tx.ReadBatch(ctx, h.leftGroup, encoded[start:min(start+128, len(encoded))])
			if err != nil {
				t.Fatal(err)
			}
			for _, present := range ok {
				if present {
					found++
				}
			}
		}
		return found
	}
	putAll := func(tx *distributedtxn.InteractiveTxn, pks []string, n int) {
		t.Helper()
		for _, pk := range pks {
			if err := tx.Put(ctx, h.leftGroup, EncodeDistributedKey("messages", pk), []byte(fmt.Sprintf(`{"id":%q,"n":%d}`, pk, n))); err != nil {
				t.Fatal(err)
			}
		}
	}

	var stagePages, releasePages atomic.Int32
	h.participants.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, groupID uint64, cmd []byte) {
		if groupID != h.leftGroup {
			return
		}
		switch op {
		case distributedtxn.ReplicatedApplySingleTarget:
			t.Errorf("a write set larger than one command used the one-round apply")
		case distributedtxn.ReplicatedStagePrepareTargetPage:
			stagePages.Add(1)
		case distributedtxn.ReplicatedApplyReleaseTargetPage:
			releasePages.Add(1)
		}
	})
	tx, err := h.coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	putAll(tx, commitKeys, 1)
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatalf("paged commit: %v", err)
	}
	// Intents resolve after the decision, possibly asynchronously.
	want := int32(rows / 256)
	for deadline := time.Now().Add(30 * time.Second); releasePages.Load() < want && time.Now().Before(deadline); {
		time.Sleep(20 * time.Millisecond)
	}
	h.participants.setBeforeProposeHook(nil)
	if stagePages.Load() < want || releasePages.Load() < want {
		t.Fatalf("staged %d and released %d intermediate pages, want at least %d", stagePages.Load(), releasePages.Load(), want)
	}
	if got := readAll(commitKeys); got != rows {
		t.Fatalf("committed rows visible = %d, want %d", got, rows)
	}

	// The last page conflicts with a write committed while earlier pages are
	// staged; the transaction must abort every staged page.
	var injected atomic.Bool
	var conflictPK string
	stagePages.Store(0)
	h.participants.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, groupID uint64, cmd []byte) {
		if groupID == h.leftGroup && op == distributedtxn.ReplicatedStagePrepareTargetPage {
			stagePages.Add(1)
		}
		if groupID != h.leftGroup || op != distributedtxn.ReplicatedStagePrepareTarget || stagePages.Load() == 0 || injected.Load() {
			return
		}
		for _, mutation := range inspectCommandMutations(t, cmd) {
			for _, pk := range abortKeys {
				if strings.Contains(string(mutation.Key), pk) {
					injected.Store(true)
					conflictPK = pk
					wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 7)`, pk)), 'I')
					return
				}
			}
		}
	})
	tx, err = h.coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	putAll(tx, abortKeys, 2)
	_, commitErr := tx.Commit(ctx)
	h.participants.setBeforeProposeHook(nil)
	if !injected.Load() {
		t.Fatal("the conflicting write was never injected")
	}
	visible := readAll(abortKeys)
	t.Logf("conflicting commit: err=%v visible=%d", commitErr, visible)
	if commitErr == nil {
		// A blind write may commit above the conflict instead.
		if visible != rows {
			t.Fatalf("committed rows visible = %d, want %d", visible, rows)
		}
	} else if visible != 1 {
		t.Fatalf("aborted transaction left %d rows visible (err %v), want only %s", visible, commitErr, conflictPK)
	}

	// A prepared paged target aborts page by page and leaves nothing behind.
	clock := hlc.NewClock(nil, 0)
	readTS := clock.Now()
	commitTS := clock.Now()
	intents := make([]distributedtxn.WriteIntent, len(abortKeys))
	for i, pk := range abortKeys {
		intents[i] = distributedtxn.WriteIntent{
			Op: distributedtxn.WriteOpPut, Key: EncodeDistributedKey("messages", pk),
			Value: []byte(fmt.Sprintf(`{"id":%q,"n":9}`, pk)),
		}
	}
	var abortPages atomic.Int32
	h.participants.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, groupID uint64, cmd []byte) {
		if groupID == h.leftGroup && op == distributedtxn.ReplicatedAbortReleaseTargetPage {
			abortPages.Add(1)
		}
	})
	const directTxn = 0x7a11
	if err := h.participants.StageIntents(ctx, h.leftGroup, directTxn, readTS, commitTS, intents); err != nil {
		t.Fatalf("paged stage: %v", err)
	}
	if err := h.participants.ResolveIntent(ctx, h.leftGroup, directTxn, commitTS, false); err != nil {
		t.Fatalf("paged abort: %v", err)
	}
	h.participants.setBeforeProposeHook(nil)
	if got := abortPages.Load(); got < int32(rows/256) {
		t.Fatalf("aborted %d intermediate pages, want at least %d", got, rows/256)
	}
	if got := readAll(abortKeys); got != rows {
		t.Fatalf("rows visible after aborted overwrite = %d, want %d", got, rows)
	}

	// No staged page may keep a key locked.
	tx, err = h.coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	putAll(tx, abortKeys, 3)
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatalf("rewrite after abort: %v", err)
	}
	if got := readAll(abortKeys); got != rows {
		t.Fatalf("rewritten rows visible = %d, want %d", got, rows)
	}
}

// TestLiveRF3AutocommitWriteLargerThanOneCommand runs autocommit INSERT,
// UPDATE and DELETE statements over more rows than one replicated command
// holds; each commits atomically through a paged transaction.
func TestLiveRF3AutocommitWriteLargerThanOneCommand(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	_, _, srv := h.openGatewayStack(t)
	sess := openSQLDiagnosticWireSession(t, srv)

	const rows = 3*256 + 17
	var insert strings.Builder
	insert.WriteString(`INSERT INTO messages (id, n) VALUES `)
	for i := 0; i < rows; i++ {
		if i > 0 {
			insert.WriteString(", ")
		}
		fmt.Fprintf(&insert, "('auto-%05d', %d)", i, i)
	}
	wireRequireOK(t, sess.query(t, insert.String()), 'I')
	count := func(where string) int {
		t.Helper()
		got := wireRows(t, sess.query(t, `SELECT count(*) FROM messages WHERE `+where))
		var n int
		if _, err := fmt.Sscan(got[0][0], &n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if got := count(`n >= 0`); got != rows {
		t.Fatalf("autocommit INSERT committed %d rows, want %d", got, rows)
	}
	wireRequireOK(t, sess.query(t, `UPDATE messages SET n = n + 1000000 WHERE n >= 0`), 'I')
	if got := count(`n >= 1000000`); got != rows {
		t.Fatalf("autocommit UPDATE changed %d rows, want %d", got, rows)
	}
	wireRequireOK(t, sess.query(t, `DELETE FROM messages WHERE n >= 1000000`), 'I')
	if got := count(`n >= 0`); got != 0 {
		t.Fatalf("autocommit DELETE left %d rows", got)
	}
}
