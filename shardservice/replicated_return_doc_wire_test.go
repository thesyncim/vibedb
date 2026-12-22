package shardservice

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

func TestReplicatedResponseReturnDocsWire(t *testing.T) {
	fence := testReplicatedFence()
	var txResult [36]byte
	txResult[0] = byte(distributedtxn.ReplicatedRoleTarget)
	txResult[1] = byte(distributedtxn.ReplicatedApplySingleTarget)
	txResult[2] = 3 // revision + affectedRows
	binary.LittleEndian.PutUint64(txResult[8:16], 1)
	binary.LittleEndian.PutUint64(txResult[16:24], 1)
	appliedCompletion := testReplicatedCompletionWithResult(
		t, fence, 9, replicatedstate.ResultApplied,
		replicatedstate.ResultFormatTransaction, txResult[:],
	)
	var refusedResult [36]byte
	refusedResult[0] = byte(distributedtxn.ReplicatedRoleTarget)
	refusedResult[1] = byte(distributedtxn.ReplicatedApplySingleTarget)
	refusedResult[2] = 2 // revision only
	binary.LittleEndian.PutUint64(refusedResult[8:16], 1)
	refusedCompletion := testReplicatedCompletionWithResult(
		t, fence, 9, replicatedstate.ResultTypeViolation,
		replicatedstate.ResultFormatTransaction, refusedResult[:],
	)
	frame, _, ok := raftmodel.AppendReturnDocEntry(nil, 0, 1, 0, []byte(`{"id":"k1","n":15}`))
	if !ok {
		t.Fatal("AppendReturnDocEntry")
	}

	makeResp := func(completion, docs, ref []byte) *ReplicatedResponse {
		return &ReplicatedResponse{
			Kind:            ReplicatedCompletion,
			HasState:        true,
			State:           ReplicatedMemberState{Fence: fence, LeaderID: fence.MemberID, Commit: 9, Applied: 9},
			Outcome:         raftserve.Outcome{Code: raftserve.OutcomeCompletion, AppliedIndex: 9, CompletionAppliedSequence: 9, CompletionBytes: len(completion)},
			RequestDigest:   sha256.Sum256([]byte("cmd")),
			Completion:      completion,
			ReturnDocs:      docs,
			MutationRefusal: ref,
		}
	}

	var withDocs, withoutDocs bytes.Buffer
	if err := EncodeReplicatedResponse(&withDocs, makeResp(appliedCompletion, frame, nil)); err != nil {
		t.Fatalf("encode with docs: %v", err)
	}
	if err := EncodeReplicatedResponse(&withoutDocs, makeResp(appliedCompletion, nil, nil)); err != nil {
		t.Fatalf("encode without docs: %v", err)
	}
	if withDocs.Len()-withoutDocs.Len() != len(frame) {
		t.Fatalf("returnDocs trailer delta = %d, want %d", withDocs.Len()-withoutDocs.Len(), len(frame))
	}

	decoded, err := DecodeReplicatedResponse(bytes.NewReader(withDocs.Bytes()))
	if err != nil {
		t.Fatalf("decode with docs: %v", err)
	}
	if !bytes.Equal(decoded.ReturnDocs, frame) || len(decoded.MutationRefusal) != 0 {
		t.Fatalf("decoded ReturnDocs=%x Refusal=%x, want %x / empty", decoded.ReturnDocs, decoded.MutationRefusal, frame)
	}

	// Fail-closed validation checks.
	if err := EncodeReplicatedResponse(io.Discard, makeResp(refusedCompletion, frame, nil)); !errors.Is(err, ErrReplicatedWire) {
		t.Fatalf("refused completion with ReturnDocs err = %v, want ErrReplicatedWire", err)
	}
	if err := EncodeReplicatedResponse(io.Discard, makeResp(appliedCompletion, []byte{1, 2, 3}, nil)); !errors.Is(err, ErrReplicatedWire) {
		t.Fatalf("corrupt ReturnDocs err = %v, want ErrReplicatedWire", err)
	}
	if err := EncodeReplicatedResponse(io.Discard, makeResp(appliedCompletion, frame, []byte{1, 2, 3})); !errors.Is(err, ErrReplicatedWire) {
		t.Fatalf("both ReturnDocs and Refusal err = %v, want ErrReplicatedWire", err)
	}

	var muxBuf bytes.Buffer
	if err := (&FrameEncoder{}).EncodeReplicatedMuxResponse(&muxBuf, 7, muxStatusOK, 0, makeResp(appliedCompletion, frame, nil)); err != nil {
		t.Fatalf("encode mux with docs: %v", err)
	}
	var muxOut ReplicatedResponse
	if _, _, _, err := decodeReplicatedMuxResponsePayloadInto(muxBuf.Bytes()[10:], &muxOut, true); err != nil {
		t.Fatalf("decode mux with docs: %v", err)
	}
	if !bytes.Equal(muxOut.ReturnDocs, frame) {
		t.Fatalf("mux decoded ReturnDocs = %x, want %x", muxOut.ReturnDocs, frame)
	}
}
