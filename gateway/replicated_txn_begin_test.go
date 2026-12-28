package gateway

import (
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
)

// TestLiveRF3StagesCarryRaisedRecordBegin checks the creation begin an
// interactive transaction's stages carry. A transaction whose read
// timestamp is an hour old stages with its record's begin, taken at commit,
// so a reclaim floor never refuses it for its age. Raising the record's
// begin (what a reclaim refusal does) moves every later creation, and the
// record's durable begin, which cold fences read, past the raised value.
// Once the record is pushed, the begin can no longer be raised.
func TestLiveRF3StagesCarryRaisedRecordBegin(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	const lease = time.Second
	gw := newLiveRF3RecordGateway(t, h, lease)
	ctx, err := h.serviceauthzContext()
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var begins []int64
	gw.store.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, _ uint64, raw []byte) {
		if op != distributedtxn.ReplicatedStagePrepareTarget {
			return
		}
		begin, err := durableProposalBeginWall(raw)
		if err != nil {
			t.Error(err)
			return
		}
		mu.Lock()
		begins = append(begins, begin)
		mu.Unlock()
	})

	const txnID = 41
	participants := []uint64{h.leftGroup, h.rightGroup}
	slices.Sort(participants)
	now := time.Now()
	readTS := hlc.Timestamp{WallTime: now.Add(-time.Hour).UnixNano()}
	commitTS := hlc.Timestamp{WallTime: now.UnixNano()}
	if err := gw.decisions.PutDecision(ctx, distributedtxn.DecisionRecord{
		TxnID: txnID, Status: distributedtxn.TxnDecisionPending, CommitTS: commitTS, Participants: participants,
	}); err != nil {
		t.Fatalf("pending: %v", err)
	}
	id := gw.store.deriveTxnID(txnID)
	stage := func(group uint64, key string) {
		t.Helper()
		if err := gw.store.StageIntents(ctx, group, txnID, readTS, commitTS, []distributedtxn.WriteIntent{{
			Op: distributedtxn.WriteOpPut, Key: EncodeDistributedKey("messages", key), Value: liveRF3Row(key, 1),
		}}); err != nil {
			t.Fatalf("stage %d: %v", group, err)
		}
	}
	stage(h.leftGroup, h.leftKey)

	// A reclaim floor above the record's begin refused a creation: the
	// owner raises the record's begin past it while the record stages.
	floor := commitTS.WallTime + int64(time.Minute)
	raised, err := gw.store.raiseTxnCreationBegin(ctx, id, floor)
	if err != nil || !raised {
		t.Fatalf("raise begin raised=%t err=%v", raised, err)
	}
	if again, err := gw.store.raiseTxnCreationBegin(ctx, id, floor-1); err != nil || !again {
		t.Fatalf("raise below the current begin raised=%t err=%v", again, err)
	}
	stage(h.rightGroup, h.rightKey)
	mu.Lock()
	got := slices.Clone(begins)
	mu.Unlock()
	if len(got) != 2 || got[0] != commitTS.WallTime || got[1] < floor {
		t.Fatalf("stage begins %v, want [%d >=%d] (read timestamp %d)", got, commitTS.WallTime, floor, readTS.WallTime)
	}
	anchor := participants[0]
	record, err := gw.store.lookupTxnRecord(ctx, anchor, id, len(participants), nil)
	if err != nil || !record.Found || record.BeginWall != got[1] {
		t.Fatalf("record %+v err=%v, want begin %d", record, err, got[1])
	}
	// The fence a resolve would issue covers the raised begin.
	if fence := gw.store.txnCreationBegin(id, commitTS); fence != got[1] {
		t.Fatalf("creation begin after raise %d, want %d", fence, got[1])
	}

	// Pushed after its lease expires, the record keeps its begin, and the
	// owner can no longer raise it.
	time.Sleep(lease + 200*time.Millisecond)
	if aborted, live, err := gw.store.pushAbortTxnRecord(ctx, anchor, id, record.Revision, len(participants)); err != nil || !aborted || live {
		t.Fatalf("push aborted=%t live=%t err=%v", aborted, live, err)
	}
	if _, err := gw.store.raiseTxnCreationBegin(ctx, id, floor+int64(time.Minute)); !errors.Is(err, errTxnRecordDecided) {
		t.Fatalf("raise after push err=%v, want errTxnRecordDecided", err)
	}
	pushed, err := gw.store.lookupTxnRecord(ctx, anchor, id, len(participants), nil)
	if err != nil || pushed.BeginWall != got[1] {
		t.Fatalf("pushed record %+v err=%v, want begin %d", pushed, err, got[1])
	}
}
