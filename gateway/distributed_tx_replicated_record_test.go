package gateway

import (
	"context"
	"crypto/rand"
	"errors"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// newLiveRF3RecordStore opens a participant store with its own random salt,
// as an independent gateway incarnation does.
func newLiveRF3RecordStore(t *testing.T, h *liveRF3MultiShardHarness) *ReplicatedShardParticipantStore {
	t.Helper()
	var salt [16]byte
	if _, err := rand.Read(salt[:]); err != nil {
		t.Fatal(err)
	}
	store, err := NewReplicatedShardParticipantStore(ReplicatedShardParticipantStoreOptions{
		Catalog: h.holder, Executor: h.replicated, Authority: h.userAuth,
		RecoveryAuthority: h.internalAuth, InstanceSalt: salt,
	})
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func TestLiveRF3InteractiveRecordLifecycle(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	ctx := context.Background()
	store := newLiveRF3RecordStore(t, h)
	anchor := min(h.leftGroup, h.rightGroup)
	participants := []uint64{h.leftGroup, h.rightGroup}
	slices.Sort(participants)

	// Commit path: begin, heartbeat, a refused live push, commit, retire.
	id := store.deriveTxnID(1)
	rev, err := store.beginTxnRecord(ctx, anchor, id, participants, 5*time.Second, txnRecordTestBegin)
	if err != nil || rev != 1 {
		t.Fatalf("begin rev=%d err=%v", rev, err)
	}
	if again, err := store.beginTxnRecord(ctx, anchor, id, participants, 5*time.Second, txnRecordTestBegin); err != nil || again != 1 {
		t.Fatalf("duplicate begin rev=%d err=%v", again, err)
	}
	state, err := store.lookupTxnRecord(ctx, anchor, id, len(participants), nil)
	if err != nil || !state.Found || state.Status != txnRecordPending || state.Revision != 1 ||
		!slices.Equal(state.Participants, participants) || state.ExpiryWall <= 0 {
		t.Fatalf("begun record %+v err=%v", state, err)
	}
	firstExpiry := state.ExpiryWall
	if rev, err = store.heartbeatTxnRecord(ctx, anchor, id, rev, len(participants)); err != nil || rev != 2 {
		t.Fatalf("heartbeat rev=%d err=%v", rev, err)
	}
	if state, err = store.lookupTxnRecord(ctx, anchor, id, len(participants), nil); err != nil ||
		state.Revision != 2 || state.ExpiryWall < firstExpiry {
		t.Fatalf("heartbeat record %+v err=%v", state, err)
	}
	aborted, live, err := store.pushAbortTxnRecord(ctx, anchor, id, rev, len(participants))
	if err != nil || aborted || !live {
		t.Fatalf("push against a live lease aborted=%v live=%v err=%v", aborted, live, err)
	}
	if state, err = store.lookupTxnRecord(ctx, anchor, id, len(participants), nil); err != nil ||
		state.Status != txnRecordPending || state.Revision != 2 {
		t.Fatalf("record after a refused push %+v err=%v", state, err)
	}
	commitTS := hlc.Timestamp{WallTime: time.Now().UnixNano()}
	decided, err := store.decideTxnRecord(ctx, anchor, id, rev, len(participants), true, commitTS)
	if err != nil || decided != 3 {
		t.Fatalf("commit decision rev=%d err=%v", decided, err)
	}
	// A late abort at the staging revision loses to the commit.
	if _, err := store.decideTxnRecord(ctx, anchor, id, rev, len(participants), false, hlc.Timestamp{}); !errors.Is(err, distributedtxn.ErrDecisionConflict) {
		t.Fatalf("late abort err=%v, want decision conflict", err)
	}
	// The same commit again settles to the decided revision.
	if again, err := store.decideTxnRecord(ctx, anchor, id, rev, len(participants), true, commitTS); err != nil || again != decided {
		t.Fatalf("repeated commit rev=%d err=%v", again, err)
	}
	if state, err = store.lookupTxnRecord(ctx, anchor, id, len(participants), nil); err != nil ||
		state.Status != txnRecordCommitted || state.CommitTS != commitTS {
		t.Fatalf("committed record %+v err=%v", state, err)
	}
	if err := store.retireTxnRecord(ctx, anchor, id, decided, len(participants), true); err != nil {
		t.Fatalf("retire: %v", err)
	}
	if err := store.retireTxnRecord(ctx, anchor, id, decided, len(participants), true); err != nil {
		t.Fatalf("repeated retire: %v", err)
	}
	if state, err = store.lookupTxnRecord(ctx, anchor, id, len(participants), nil); err != nil ||
		state.Status != txnRecordRetired || !state.Committed {
		t.Fatalf("retired record %+v err=%v", state, err)
	}

	// Push path: another gateway aborts the record once its lease expired,
	// and the owner's late commit loses.
	other := newLiveRF3RecordStore(t, h)
	pushed := store.deriveTxnID(2)
	const lease = 200 * time.Millisecond
	if rev, err = store.beginTxnRecord(ctx, anchor, pushed, participants, lease, txnRecordTestBegin); err != nil || rev != 1 {
		t.Fatalf("begin pushed rev=%d err=%v", rev, err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		aborted, live, err = other.pushAbortTxnRecord(ctx, anchor, pushed, rev, len(participants))
		if err != nil {
			t.Fatalf("push: %v", err)
		}
		if aborted {
			break
		}
		if !live || time.Now().After(deadline) {
			t.Fatalf("push aborted=%v live=%v after the lease", aborted, live)
		}
		time.Sleep(lease / 2)
	}
	if _, err := store.decideTxnRecord(ctx, anchor, pushed, rev, len(participants), true, commitTS); !errors.Is(err, distributedtxn.ErrDecisionConflict) {
		t.Fatalf("late owner commit err=%v, want decision conflict", err)
	}
	if _, err := store.heartbeatTxnRecord(ctx, anchor, pushed, rev, len(participants)); !errors.Is(err, errTxnRecordDecided) {
		t.Fatalf("heartbeat after push err=%v", err)
	}
	if state, err = other.lookupTxnRecord(ctx, anchor, pushed, 0, nil); err != nil || state.Status != txnRecordAborted {
		t.Fatalf("pushed record %+v err=%v", state, err)
	}
	if err := other.retireTxnRecord(ctx, anchor, pushed, state.Revision, len(participants), false); err != nil {
		t.Fatalf("retire pushed: %v", err)
	}

	// A paged scan of the anchor reports live interactive records; a retired
	// record keeps only its retirement summary and is not reported.
	open := store.deriveTxnID(5)
	if _, err := store.beginTxnRecord(ctx, anchor, open, participants, 5*time.Second, txnRecordTestBegin); err != nil {
		t.Fatalf("begin open: %v", err)
	}
	seenOpen, seenRetired := 0, 0
	var cursor distributedtxn.ID
	for complete := false; !complete; {
		cursor, complete, err = other.scanTxnRecords(ctx, anchor, cursor, func(record replicatedstate.TransactionRecoveryRecord) error {
			switch record.ID {
			case open:
				seenOpen++
			case id, pushed:
				seenRetired++
			}
			return nil
		})
		if err != nil {
			t.Fatalf("scan: %v", err)
		}
	}
	if seenOpen != 1 || seenRetired != 0 {
		t.Fatalf("scan saw open=%d retired=%d, want 1 and 0", seenOpen, seenRetired)
	}
	if _, err := store.decideTxnRecord(ctx, anchor, open, 1, len(participants), false, hlc.Timestamp{}); err != nil {
		t.Fatalf("abort open: %v", err)
	}

	// A cold resolver releases targets it never staged: an abort fences an
	// absent target, and a commit of an absent target under a committed
	// record counts as released and reclaimed.
	absent := other.deriveTxnID(3)
	if err := other.resolveTargetByID(ctx, h.rightGroup, absent, hlc.Timestamp{}, false, txnRecordTestBegin); err != nil {
		t.Fatalf("cold abort of an absent target: %v", err)
	}
	if record, found, err := other.readTargetRecovery(ctx, h.holder.Current(), h.rightGroup, absent); err != nil || !found ||
		record.State != uint8(distributedtxn.TargetReleased) {
		t.Fatalf("abort fence %+v found=%v err=%v", record, found, err)
	}
	if err := other.resolveTargetByID(ctx, h.rightGroup, other.deriveTxnID(4), commitTS, true, txnRecordTestBegin); err != nil {
		t.Fatalf("cold commit of an absent target: %v", err)
	}
}

// liveRF3RecordGateway is one independent gateway incarnation: its own
// salt, its own replicated decision store, no shared files.
type liveRF3RecordGateway struct {
	store     *ReplicatedShardParticipantStore
	decisions *ReplicatedDecisionStore
	coord     *distributedtxn.InteractiveCoordinator
}

func newLiveRF3RecordGateway(t *testing.T, h *liveRF3MultiShardHarness, lease time.Duration) *liveRF3RecordGateway {
	t.Helper()
	store := newLiveRF3RecordStore(t, h)
	decisions, err := NewReplicatedDecisionStore(ReplicatedDecisionStoreOptions{Participants: store, Lease: lease})
	if err != nil {
		t.Fatal(err)
	}
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock: hlc.NewClock(nil, 50*time.Millisecond), Decisions: decisions, Participants: store,
		Isolation: distributedtxn.IsolationSerializable, PendingTxnTTL: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = decisions.Close() })
	return &liveRF3RecordGateway{store: store, decisions: decisions, coord: coord}
}

func liveRF3Row(key string, n int) []byte {
	return []byte(`{"id":"` + key + `","n":` + strconv.Itoa(n) + `}`)
}

// readLiveRF3 reads key on group through gw, and reports whether the read
// found it and its value.
func (gw *liveRF3RecordGateway) read(t *testing.T, group uint64, key string) ([]byte, bool) {
	t.Helper()
	ctx := context.Background()
	tx, err := gw.coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	value, found, err := tx.Read(ctx, group, EncodeDistributedKey("messages", key))
	if err != nil {
		t.Fatalf("read %s: %v", key, err)
	}
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatalf("read commit: %v", err)
	}
	return value, found
}

// stageBoth begins txnID's record on gw and stages one write per group.
func (gw *liveRF3RecordGateway) stageBoth(
	t *testing.T, h *liveRF3MultiShardHarness, txnID uint64, left, right []byte,
) (hlc.Timestamp, []uint64) {
	t.Helper()
	ctx, err := h.serviceauthzContext()
	if err != nil {
		t.Fatal(err)
	}
	participants := []uint64{h.leftGroup, h.rightGroup}
	slices.Sort(participants)
	clock := hlc.NewClock(nil, 50*time.Millisecond)
	readTS := clock.Now()
	commitTS := readTS.Next()
	if err := gw.decisions.PutDecision(ctx, distributedtxn.DecisionRecord{
		TxnID: txnID, Status: distributedtxn.TxnDecisionPending, CommitTS: commitTS, Participants: participants,
	}); err != nil {
		t.Fatalf("pending: %v", err)
	}
	for _, write := range []struct {
		group uint64
		key   string
		value []byte
	}{{h.leftGroup, h.leftKey, left}, {h.rightGroup, h.rightKey, right}} {
		if err := gw.store.StageIntents(ctx, write.group, txnID, readTS, commitTS, []distributedtxn.WriteIntent{{
			Op: distributedtxn.WriteOpPut, Key: EncodeDistributedKey("messages", write.key), Value: write.value,
		}}); err != nil {
			t.Fatalf("stage %d: %v", write.group, err)
		}
		vote, err := gw.store.PreparedTimestamp(write.group, txnID)
		if err != nil {
			t.Fatal(err)
		}
		if commitTS.Less(vote) {
			commitTS = vote
		}
	}
	return commitTS, participants
}

func (h *liveRF3MultiShardHarness) serviceauthzContext() (context.Context, error) {
	return serviceauthz.WithAuthority(context.Background(), h.userAuth)
}

func (gw *liveRF3RecordGateway) requireNoRecords(t *testing.T, h *liveRF3MultiShardHarness) {
	t.Helper()
	for _, group := range []uint64{h.leftGroup, h.rightGroup} {
		var cursor distributedtxn.ID
		for complete := false; !complete; {
			var err error
			cursor, complete, err = gw.store.scanTxnRecords(context.Background(), group, cursor,
				func(record replicatedstate.TransactionRecoveryRecord) error {
					if distributedtxn.CoordinatorState(record.State) != distributedtxn.CoordinatorRetired {
						t.Fatalf("record %x left in state %d", record.ID[:4], record.State)
					}
					return nil
				})
			if err != nil {
				t.Fatal(err)
			}
		}
	}
}

// A gateway that decided commit and released one group is lost; another
// gateway with its own salt and store finishes the commit from the record.
func TestLiveRF3ReplicatedRecordCommitSurvivesGatewayLoss(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	a := newLiveRF3RecordGateway(t, h, time.Second)
	b := newLiveRF3RecordGateway(t, h, time.Second)
	ctx, _ := h.serviceauthzContext()

	commitTS, participants := a.stageBoth(t, h, 1, liveRF3Row(h.leftKey, 11), liveRF3Row(h.rightKey, 12))
	if err := a.decisions.PutDecision(ctx, distributedtxn.DecisionRecord{
		TxnID: 1, Status: distributedtxn.TxnDecisionCommitted, CommitTS: commitTS, Participants: participants,
	}); err != nil {
		t.Fatalf("commit decision: %v", err)
	}
	if err := a.store.ResolveIntent(ctx, h.leftGroup, 1, commitTS, true); err != nil {
		t.Fatalf("release left: %v", err)
	}
	// Gateway A is lost here: the right target stays prepared.

	report, err := b.store.RecoverInteractiveRecords(context.Background())
	if err != nil || report.Committed != 1 || report.Retired != 1 {
		t.Fatalf("recovery report=%+v err=%v", report, err)
	}
	for _, check := range []struct {
		group uint64
		key   string
		n     int
	}{{h.leftGroup, h.leftKey, 11}, {h.rightGroup, h.rightKey, 12}} {
		if value, found := b.read(t, check.group, check.key); !found || string(value) != string(liveRF3Row(check.key, check.n)) {
			t.Fatalf("%s after recovery = %q found=%v", check.key, value, found)
		}
	}
	b.requireNoRecords(t, h)
	if report, err := b.store.RecoverInteractiveRecords(context.Background()); err != nil || report.Retired != 0 {
		t.Fatalf("second pass report=%+v err=%v", report, err)
	}
}

// A gateway stalls after staging both targets and before its commit
// decision. The record is left alone while its lease lives, then pushed;
// the stalled commit loses and reports an abort, and no data changes.
func TestLiveRF3ReplicatedRecordPushAbortsStalledCommit(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	const lease = time.Second
	a := newLiveRF3RecordGateway(t, h, lease)
	b := newLiveRF3RecordGateway(t, h, lease)
	ctx, _ := h.serviceauthzContext()

	stalled := make(chan struct{})
	resume := make(chan struct{})
	var once sync.Once
	a.store.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, _ uint64, _ []byte) {
		if op == distributedtxn.ReplicatedCommitCoordinator {
			once.Do(func() { close(stalled) })
			<-resume
		}
	})
	tx, err := a.coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, write := range []struct {
		group uint64
		key   string
	}{{h.leftGroup, h.leftKey}, {h.rightGroup, h.rightKey}} {
		if err := tx.Put(ctx, write.group, EncodeDistributedKey("messages", write.key), liveRF3Row(write.key, 99)); err != nil {
			t.Fatal(err)
		}
	}
	committed := make(chan error, 1)
	go func() {
		_, err := tx.Commit(ctx)
		committed <- err
	}()
	select {
	case <-stalled:
	case err := <-committed:
		t.Fatalf("commit finished before its decision: %v", err)
	case <-time.After(30 * time.Second):
		t.Fatal("commit never reached its decision")
	}

	// The lease is live: the first pass leaves the record.
	report, err := b.store.RecoverInteractiveRecords(context.Background())
	if err != nil || report.Live != 1 || report.Pushed != 0 {
		t.Fatalf("live pass report=%+v err=%v", report, err)
	}
	deadline := time.Now().Add(20 * time.Second)
	for report.Retired == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("record never pushed: %+v", report)
		}
		time.Sleep(lease / 2)
		if report, err = b.store.RecoverInteractiveRecords(context.Background()); err != nil {
			t.Fatalf("push pass: %v", err)
		}
	}
	if report.Pushed != 1 || report.Aborted != 1 {
		t.Fatalf("push pass report=%+v", report)
	}

	close(resume)
	select {
	case err := <-committed:
		if err == nil || errors.Is(err, distributedtxn.ErrCommitOutcomeUnknown) {
			t.Fatalf("stalled commit err=%v, want a definite abort", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("stalled commit never returned")
	}
	for _, check := range []struct {
		group uint64
		key   string
	}{{h.leftGroup, h.leftKey}, {h.rightGroup, h.rightKey}} {
		if _, found := b.read(t, check.group, check.key); found {
			t.Fatalf("aborted write to %s is visible", check.key)
		}
	}
	b.requireNoRecords(t, h)
}

// A gateway decided abort and released one group before it was lost; a
// second gateway is lost midway through recovering it; a third finishes.
func TestLiveRF3ReplicatedRecordAbortRecoveryResumesAcrossGateways(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	a := newLiveRF3RecordGateway(t, h, time.Second)
	b := newLiveRF3RecordGateway(t, h, time.Second)
	c := newLiveRF3RecordGateway(t, h, time.Second)
	ctx, _ := h.serviceauthzContext()

	_, participants := a.stageBoth(t, h, 1, liveRF3Row(h.leftKey, 21), liveRF3Row(h.rightKey, 22))
	if err := a.decisions.PutDecision(ctx, distributedtxn.DecisionRecord{
		TxnID: 1, Status: distributedtxn.TxnDecisionAborted, Participants: participants,
	}); err != nil {
		t.Fatalf("abort decision: %v", err)
	}
	if err := a.store.ResolveIntent(ctx, participants[0], 1, hlc.Timestamp{}, false); err != nil {
		t.Fatalf("release first: %v", err)
	}

	// Gateway B dies after one release proposal of its own.
	bCtx, cancel := context.WithCancel(context.Background())
	var releases int
	b.store.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, _ uint64, _ []byte) {
		if op == distributedtxn.ReplicatedAbortReleaseTarget {
			releases++
			if releases == 2 {
				cancel()
			}
		}
	})
	if _, err := b.store.RecoverInteractiveRecords(bCtx); err == nil {
		t.Fatal("canceled recovery reported success")
	}
	cancel()

	// Gateway C resumes from the record.
	var proposals int
	c.store.setBeforeProposeHook(func(distributedtxn.ReplicatedOperation, uint64, []byte) { proposals++ })
	report, err := c.store.RecoverInteractiveRecords(context.Background())
	if err != nil || report.Aborted != 1 || report.Retired != 1 {
		t.Fatalf("resumed recovery report=%+v err=%v", report, err)
	}
	if proposals == 0 {
		t.Fatal("resumed recovery proposed nothing")
	}
	for _, check := range []struct {
		group uint64
		key   string
	}{{h.leftGroup, h.leftKey}, {h.rightGroup, h.rightKey}} {
		if _, found := c.read(t, check.group, check.key); found {
			t.Fatalf("aborted write to %s is visible", check.key)
		}
	}
	c.requireNoRecords(t, h)
}

// A pass over groups with no records proposes nothing.
func TestLiveRF3ReplicatedRecordRecoveryIdleProposesNothing(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	gw := newLiveRF3RecordGateway(t, h, time.Second)
	var proposals int
	gw.store.setBeforeProposeHook(func(distributedtxn.ReplicatedOperation, uint64, []byte) { proposals++ })
	report, err := gw.store.RecoverInteractiveRecords(context.Background())
	if err != nil || report.Groups != 2 || report.Records != 0 || proposals != 0 {
		t.Fatalf("idle pass report=%+v proposals=%d err=%v", report, proposals, err)
	}
}

// A gateway is lost with both targets staged and its record pending. A
// read on another gateway meets the left intent: the refusal names the
// owner, and the reader goes straight to that record. It leaves the record
// while the lease lives and pushes it after, releasing both targets, with
// no coordinator scan of any group.
func TestLiveRF3IntentConflictSettlesOwnerDirectly(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	const lease = time.Second
	a := newLiveRF3RecordGateway(t, h, lease)
	b := newLiveRF3RecordGateway(t, h, lease)
	ctx, err := h.serviceauthzContext()
	if err != nil {
		t.Fatal(err)
	}
	a.stageBoth(t, h, 1, liveRF3Row(h.leftKey, 31), liveRF3Row(h.rightKey, 32))
	// Gateway A is lost here.

	key := EncodeDistributedKey("messages", h.leftKey)
	clock := hlc.NewClock(nil, 50*time.Millisecond)
	first, err := b.store.ReadMVCC(ctx, h.leftGroup, key, hlc.NewClosedReadCut(clock.Now()), 0)
	if err != nil || !first.IntentConflict {
		t.Fatalf("first read=%+v err=%v, want an intent conflict", first, err)
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		if time.Now().After(deadline) {
			t.Fatal("conflicting reads never settled the lost record")
		}
		time.Sleep(lease / 4)
		result, err := b.store.ReadMVCC(ctx, h.leftGroup, key, hlc.NewClosedReadCut(clock.Now()), 0)
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		if !result.IntentConflict {
			break
		}
	}
	for _, check := range []struct {
		group uint64
		key   string
	}{{h.leftGroup, h.leftKey}, {h.rightGroup, h.rightKey}} {
		if _, found := b.read(t, check.group, check.key); found {
			t.Fatalf("pushed write to %s is visible", check.key)
		}
	}
	b.requireNoRecords(t, h)
	if last := b.store.recoveryGate.last.Load(); last != 0 {
		t.Fatal("an owner-naming conflict ran the coordinator-scan pass")
	}
}

// A stage that meets a lost gateway's intent probes its own keys for the
// owner and settles that owner's record once its lease expired, so the
// retried stage succeeds without any coordinator scan.
func TestLiveRF3StageConflictSettlesOwnerDirectly(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	const lease = time.Second
	a := newLiveRF3RecordGateway(t, h, lease)
	b := newLiveRF3RecordGateway(t, h, lease)
	ctx, err := h.serviceauthzContext()
	if err != nil {
		t.Fatal(err)
	}
	a.stageBoth(t, h, 1, liveRF3Row(h.leftKey, 41), liveRF3Row(h.rightKey, 42))
	// Gateway A is lost here.
	time.Sleep(lease + lease/2)

	clock := hlc.NewClock(nil, 50*time.Millisecond)
	stage := func(txnID uint64) error {
		readTS := clock.Now()
		return b.store.StageIntents(ctx, h.leftGroup, txnID, readTS, readTS.Next(), []distributedtxn.WriteIntent{{
			Op: distributedtxn.WriteOpPut, Key: EncodeDistributedKey("messages", h.leftKey), Value: liveRF3Row(h.leftKey, 43),
		}})
	}
	var conflict *distributedtxn.WriteConflictError
	if err := stage(7); !errors.As(err, &conflict) {
		t.Fatalf("first stage err=%v, want a write conflict", err)
	}
	if err := stage(8); err != nil {
		t.Fatalf("retried stage after the owner settled: %v", err)
	}
	if err := b.store.ResolveIntent(ctx, h.leftGroup, 8, hlc.Timestamp{}, false); err != nil {
		t.Fatalf("abort retried stage: %v", err)
	}
	if _, found := b.read(t, h.rightGroup, h.rightKey); found {
		t.Fatal("pushed write to the right key is visible")
	}
	b.requireNoRecords(t, h)
	if last := b.store.recoveryGate.last.Load(); last != 0 {
		t.Fatal("a stage conflict ran the coordinator-scan pass")
	}
}

// A gateway is lost with its record pending and nothing ever conflicts
// with its intents. Another gateway's ordinary transaction on the same
// anchor group settles the record once its lease expired: the record is
// pushed, both targets released, and the record retired, with no read of
// the lost keys and no gateway start.
func TestLiveRF3AnchorTouchSettlesLostRecord(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	const lease = time.Second
	a := newLiveRF3RecordGateway(t, h, lease)
	b := newLiveRF3RecordGateway(t, h, lease)
	ctx, err := h.serviceauthzContext()
	if err != nil {
		t.Fatal(err)
	}
	a.stageBoth(t, h, 1, liveRF3Row(h.leftKey, 51), liveRF3Row(h.rightKey, 52))
	// Gateway A is lost here.
	time.Sleep(lease + lease/2)

	tx, err := b.coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, write := range []struct {
		group uint64
		key   string
	}{{h.leftGroup, h.leftKey2}, {h.rightGroup, h.rightKey2}} {
		if err := tx.Put(ctx, write.group, EncodeDistributedKey("messages", write.key), liveRF3Row(write.key, 53)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatalf("touching commit: %v", err)
	}
	b.requireNoRecords(t, h)
	for _, check := range []struct {
		group uint64
		key   string
	}{{h.leftGroup, h.leftKey}, {h.rightGroup, h.rightKey}} {
		if _, found := b.read(t, check.group, check.key); found {
			t.Fatalf("pushed write to %s is visible", check.key)
		}
	}
	if last := b.store.recoveryGate.last.Load(); last != 0 {
		t.Fatal("the touch ran the all-group scan pass")
	}
}

// txnRecordTestBegin is the begin wall the record tests' transactions carry.
var txnRecordTestBegin = time.Now().UnixNano()
