package shardservice

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

func TestReplicatedResponseMutationRefusalWire(t *testing.T) {
	fence := testReplicatedFence()
	var txResult [36]byte
	txResult[0] = byte(distributedtxn.ReplicatedRoleTarget)
	txResult[1] = byte(distributedtxn.ReplicatedApplySingleTarget)
	txResult[2] = 2
	binary.LittleEndian.PutUint64(txResult[8:16], 1)

	refusedCompletion := testReplicatedCompletionWithResult(
		t, fence, 9, replicatedstate.ResultTypeViolation,
		replicatedstate.ResultFormatTransaction, txResult[:],
	)
	appliedCompletion := testReplicatedCompletionWithResult(
		t, fence, 9, replicatedstate.ResultApplied,
		replicatedstate.ResultFormatTransaction, txResult[:],
	)

	var refusal replicatedstate.MutationRefusal
	refusal.Relation = 1
	refusal.RowIndex = 2
	refusal.Code = replicatedstate.ResultTypeViolation
	refusal.SQLState = replicatedstate.SQLStateCheckViolation
	refusal.SetDetailString("amount_positive")
	rawRefusal, err := replicatedstate.AppendMutationRefusal(nil, refusal)
	if err != nil {
		t.Fatal(err)
	}

	makeResp := func(completion, ref []byte) *ReplicatedResponse {
		return &ReplicatedResponse{
			Kind:            ReplicatedCompletion,
			HasState:        true,
			State:           ReplicatedMemberState{Fence: fence, LeaderID: fence.MemberID, Commit: 9, Applied: 9},
			Outcome:         raftserve.Outcome{Code: raftserve.OutcomeCompletion, AppliedIndex: 9, CompletionAppliedSequence: 9, CompletionBytes: len(completion)},
			RequestDigest:   sha256.Sum256([]byte("cmd")),
			Completion:      completion,
			MutationRefusal: ref,
		}
	}

	var withRefusal, withoutRefusal bytes.Buffer
	if err := EncodeReplicatedResponse(&withRefusal, makeResp(refusedCompletion, rawRefusal)); err != nil {
		t.Fatalf("encode with refusal: %v", err)
	}
	if err := EncodeReplicatedResponse(&withoutRefusal, makeResp(refusedCompletion, nil)); err != nil {
		t.Fatalf("encode without refusal: %v", err)
	}
	if withRefusal.Len()-withoutRefusal.Len() != len(rawRefusal) {
		t.Fatalf("refusal trailer delta = %d, want %d", withRefusal.Len()-withoutRefusal.Len(), len(rawRefusal))
	}

	decoded, err := DecodeReplicatedResponse(bytes.NewReader(withRefusal.Bytes()))
	if err != nil {
		t.Fatalf("decode with refusal: %v", err)
	}
	opened, err := replicatedstate.OpenMutationRefusal(decoded.MutationRefusal)
	if err != nil || opened.RowIndex != 2 || opened.SQLState != replicatedstate.SQLStateCheckViolation ||
		opened.DetailString() != "amount_positive" {
		t.Fatalf("decoded refusal = %+v detail=%q err=%v", opened, opened.DetailString(), err)
	}

	if err := EncodeReplicatedResponse(io.Discard, makeResp(appliedCompletion, rawRefusal)); !errors.Is(err, ErrReplicatedWire) {
		t.Fatalf("applied completion with refusal err = %v, want ErrReplicatedWire", err)
	}
	if err := EncodeReplicatedResponse(io.Discard, makeResp(refusedCompletion, []byte{1, 2, 3})); !errors.Is(err, ErrReplicatedWire) {
		t.Fatalf("corrupt refusal err = %v, want ErrReplicatedWire", err)
	}

	var muxBuf bytes.Buffer
	if err := (&FrameEncoder{}).EncodeReplicatedMuxResponse(&muxBuf, 7, muxStatusOK, 0, makeResp(refusedCompletion, rawRefusal)); err != nil {
		t.Fatalf("encode mux with refusal: %v", err)
	}
	var muxOut ReplicatedResponse
	if _, _, _, err := decodeReplicatedMuxResponsePayloadInto(muxBuf.Bytes()[10:], &muxOut, true); err != nil {
		t.Fatalf("decode mux with refusal: %v", err)
	}
	if !bytes.Equal(muxOut.MutationRefusal, rawRefusal) {
		t.Fatalf("mux decoded refusal = %x, want %x", muxOut.MutationRefusal, rawRefusal)
	}
}
