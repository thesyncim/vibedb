package gateway

import (
	"context"
	"fmt"
	"slices"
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

// TestLiveRF3PagedTargetColdResolveAndNoVote resolves paged targets from a
// gateway that did not stage them, resumes a release interrupted between
// pages, and aborts a target whose later page votes no on a foreign intent.
func TestLiveRF3PagedTargetColdResolveAndNoVote(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	ctx, err := serviceauthz.WithAuthority(context.Background(), h.userAuth)
	if err != nil {
		t.Fatal(err)
	}
	salt := [16]byte{0xc0, 0x1d}
	internal := h.internalAuth
	newStore := func() *ReplicatedShardParticipantStore {
		t.Helper()
		store, err := NewReplicatedShardParticipantStore(ReplicatedShardParticipantStoreOptions{
			Catalog: h.holder, Executor: h.replicated, Authority: h.userAuth,
			RecoveryAuthority: internal, InstanceSalt: salt,
		})
		if err != nil {
			t.Fatal(err)
		}
		return store
	}
	stager, cold := newStore(), newStore()

	const rows = 700
	keys := discoverShardKeys(t, h, "left", 3*rows)
	slices.Sort(keys)
	intents := func(pks []string, n int) []distributedtxn.WriteIntent {
		out := make([]distributedtxn.WriteIntent, len(pks))
		for i, pk := range pks {
			out[i] = distributedtxn.WriteIntent{
				Op: distributedtxn.WriteOpPut, Key: EncodeDistributedKey("messages", pk),
				Value: []byte(fmt.Sprintf(`{"id":%q,"n":%d}`, pk, n)),
			}
		}
		return out
	}
	visible := func(pks []string) int {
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
	clock := hlc.NewClock(nil, 0)

	// 1. A gateway that never staged the target commits it from the durable
	// counters.
	first := keys[:rows]
	readTS, commitTS := clock.Now(), clock.Now()
	if err := stager.StageIntents(ctx, h.leftGroup, 1, readTS, commitTS, intents(first, 1)); err != nil {
		t.Fatalf("stage: %v", err)
	}
	// The decision follows the prepare vote, as the coordinator's does.
	if prepared, err := stager.PreparedTimestamp(h.leftGroup, 1); err != nil {
		t.Fatal(err)
	} else if commitTS.Less(prepared) {
		commitTS = clock.Absorb(prepared)
	}
	if err := cold.ResolveIntent(ctx, h.leftGroup, 1, commitTS, true); err != nil {
		t.Fatalf("cold commit: %v", err)
	}
	if err := newStore().ResolveIntent(ctx, h.leftGroup, 1, commitTS, false); err == nil {
		t.Fatal("cold abort accepted a committed target")
	}
	if got := visible(first); got != rows {
		t.Fatalf("cold commit published %d rows, want %d", got, rows)
	}

	// 2. An abort interrupted after two pages resumes on another gateway.
	second := keys[rows : 2*rows]
	readTS, commitTS = clock.Now(), clock.Now()
	if err := stager.StageIntents(ctx, h.leftGroup, 2, readTS, commitTS, intents(second, 2)); err != nil {
		t.Fatalf("stage: %v", err)
	}
	abortCtx, cancel := context.WithCancel(ctx)
	var aborted atomic.Int32
	stager.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, groupID uint64, cmd []byte) {
		if op == distributedtxn.ReplicatedAbortReleaseTargetPage && aborted.Add(1) == 2 {
			cancel()
		}
	})
	if err := stager.ResolveIntent(abortCtx, h.leftGroup, 2, commitTS, false); err == nil {
		t.Fatal("the interrupted abort reported success")
	}
	stager.setBeforeProposeHook(nil)
	if err := cold.ResolveIntent(ctx, h.leftGroup, 2, commitTS, false); err != nil {
		t.Fatalf("cold abort resume: %v", err)
	}
	if err := newStore().ResolveIntent(ctx, h.leftGroup, 2, commitTS, true); err == nil {
		t.Fatal("cold commit accepted an aborted target")
	}
	if got := visible(second); got != 0 {
		t.Fatalf("resumed abort left %d rows", got)
	}

	// 3. A foreign intent on a key of the last page makes that page vote
	// no; the stager aborts the pages already staged.
	third := keys[2*rows:]
	foreign := newStore()
	readTS, commitTS = clock.Now(), clock.Now()
	if err := foreign.StageIntents(ctx, h.leftGroup, 3, readTS, commitTS, intents(third[len(third)-1:], 3)); err != nil {
		t.Fatalf("foreign stage: %v", err)
	}
	var abortPages atomic.Int32
	stager.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, groupID uint64, cmd []byte) {
		if op == distributedtxn.ReplicatedAbortReleaseTargetPage || op == distributedtxn.ReplicatedAbortReleaseTarget {
			abortPages.Add(1)
		}
	})
	readTS, commitTS = clock.Now(), clock.Now()
	stageErr := stager.StageIntents(ctx, h.leftGroup, 4, readTS, commitTS, intents(third, 4))
	stager.setBeforeProposeHook(nil)
	if stageErr == nil {
		t.Fatal("a page over a foreign intent staged")
	}
	t.Logf("stage over a foreign intent: %v; abort pages %d", stageErr, abortPages.Load())
	if abortPages.Load() == 0 {
		t.Fatal("the refused target aborted no page")
	}
	if err := foreign.ResolveIntent(ctx, h.leftGroup, 3, commitTS, false); err != nil {
		t.Fatalf("foreign abort: %v", err)
	}
	// Every key is free again.
	tx, err := h.coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, intent := range intents(append(slices.Clone(second), third...), 5) {
		if err := tx.Put(ctx, h.leftGroup, intent.Key, intent.Value); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatalf("rewrite after aborts: %v", err)
	}
	if got := visible(append(slices.Clone(second), third...)); got != 2*rows {
		t.Fatalf("rewrite published %d rows, want %d", got, 2*rows)
	}
}

// Stage and abort a fresh three-page transaction on the same keys. Include
// the native client, TLS transport, quorum and durable application.
func BenchmarkLiveRF3PagedStageAbort(b *testing.B) {
	h := newLiveRF3MultiShardHarness(b)
	ctx, err := serviceauthz.WithAuthority(b.Context(), h.userAuth)
	if err != nil {
		b.Fatal(err)
	}
	keys := discoverShardKeys(b, h, "left", 700)
	slices.Sort(keys)
	intents := make([]distributedtxn.WriteIntent, len(keys))
	for i, k := range keys {
		intents[i] = distributedtxn.WriteIntent{Op: distributedtxn.WriteOpPut, Key: EncodeDistributedKey("messages", k), Value: []byte(fmt.Sprintf(`{"id":%q,"n":1}`, k))}
	}
	clock := hlc.NewClock(nil, 0)
	var id uint64
	run := func() {
		id++
		read, commit := clock.Now(), clock.Now()
		if err := h.participants.StageIntents(ctx, h.leftGroup, id, read, commit, intents); err != nil {
			b.Fatal(err)
		}
		if err := h.participants.ResolveIntent(ctx, h.leftGroup, id, commit, false); err != nil {
			b.Fatal(err)
		}
	}
	run()
	b.ReportAllocs()
	for b.Loop() {
		run()
	}
}

func TestLiveRF3PagedStageOwnsCallerBuffers(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	ctx, err := serviceauthz.WithAuthority(t.Context(), h.userAuth)
	if err != nil {
		t.Fatal(err)
	}
	keys := discoverShardKeys(t, h, "left", 300)
	slices.Sort(keys)
	intents := make([]distributedtxn.WriteIntent, len(keys))
	for i, k := range keys {
		intents[i] = distributedtxn.WriteIntent{Op: distributedtxn.WriteOpPut, Key: EncodeDistributedKey("messages", k), Value: []byte(fmt.Sprintf(`{"id":%q,"n":1}`, k))}
	}
	clock := hlc.NewClock(nil, 0)
	read, commit := clock.Now(), clock.Now()
	const id = 1
	if err := h.participants.StageIntents(ctx, h.leftGroup, id, read, commit, intents); err != nil {
		t.Fatal(err)
	}
	for _, w := range intents {
		clear(w.Key)
		clear(w.Value)
	}
	g := h.participants.getOrCreateGroup(h.leftGroup)
	func() {
		g.mu.RLock()
		defer g.mu.RUnlock()
		stage := g.stagedTxns[id]
		if stage == nil || !stage.paged || len(stage.intents) != len(keys) {
			t.Fatal("missing staged pages")
		}
		for i, k := range keys {
			key := string(EncodeDistributedKey("messages", k))
			w := stage.intents[i]
			_, seeded := stage.preImages[key]
			if !seeded || stage.scalarKind[key] != replicatedKeyKindString || string(w.Key) != key || string(w.Value) != fmt.Sprintf(`{"id":%q,"n":1}`, k) || cap(w.Key) != len(w.Key) || cap(w.Value) != len(w.Value) {
				t.Fatalf("stage lost ownership of row %d", i)
			}
		}
	}()
	if err := h.participants.ResolveIntent(ctx, h.leftGroup, id, commit, false); err != nil {
		t.Fatal(err)
	}
}
