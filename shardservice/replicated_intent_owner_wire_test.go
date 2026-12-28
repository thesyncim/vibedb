package shardservice

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// TestReplicatedIntentRefusalOwnerRoundTripsEveryEncoder pins the intent
// owner on the plain, the mux stream, and the mux slice response encoders,
// and the grammar's refusal of an owner on any other response.
func TestReplicatedIntentRefusalOwnerRoundTripsEveryEncoder(t *testing.T) {
	fence := testReplicatedFence()
	state := ReplicatedMemberState{
		Fence: fence, LeaderID: fence.MemberID, Commit: 9, Applied: 8,
		CheckpointApplied: 7,
	}
	owner := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	for _, response := range []*ReplicatedResponse{
		{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalReadIntentActive,
			HasState: true, State: state, IntentOwner: owner},
		{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalReadIntentActive,
			HasState: true, State: state},
	} {
		var plain bytes.Buffer
		if err := EncodeReplicatedResponse(&plain, response); err != nil {
			t.Fatal(err)
		}
		if want := 5 + replicatedIntentRefusalBodyBytes; plain.Len() != want {
			t.Fatalf("plain frame=%d bytes, want %d", plain.Len(), want)
		}
		decoded, err := DecodeReplicatedResponse(bytes.NewReader(plain.Bytes()))
		if err != nil || decoded.IntentOwner != response.IntentOwner ||
			decoded.Refusal != ReplicatedRefusalReadIntentActive {
			t.Fatalf("plain decoded=%+v err=%v", decoded, err)
		}

		var encoder FrameEncoder
		var stream bytes.Buffer
		if err := encoder.EncodeReplicatedMuxResponse(&stream, 7, muxStatusOK, 0, response); err != nil {
			t.Fatal(err)
		}
		sw := &muxSliceWriter{buf: make([]byte, 0, 1024), limit: 1 << 16}
		if err := encoder.EncodeReplicatedMuxResponse(sw, 7, muxStatusOK, 0, response); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(stream.Bytes(), sw.buf) {
			t.Fatal("mux stream and slice encoders disagree")
		}
		var mux ReplicatedResponse
		if _, _, ok, err := decodeReplicatedMuxResponsePayloadInto(stream.Bytes()[10:], &mux, false); err != nil || !ok ||
			mux.IntentOwner != response.IntentOwner {
			t.Fatalf("mux decoded=%+v ok=%t err=%v", mux, ok, err)
		}
	}

	for name, response := range map[string]*ReplicatedResponse{
		"read-behind": {Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalReadBehind,
			HasState: true, State: state, IntentOwner: owner},
		"not-leader": {Kind: ReplicatedNotLeader, HasState: true, State: state, IntentOwner: owner},
		"missing": {Kind: ReplicatedReadMissing, HasState: true, State: state,
			ReadApplied: 8, IntentOwner: owner},
	} {
		if err := ValidateReplicatedResponse(response); err == nil {
			t.Fatalf("%s accepted an intent owner", name)
		}
	}

	// A truncated owner is not a refusal without one.
	var plain bytes.Buffer
	if err := EncodeReplicatedResponse(&plain, &ReplicatedResponse{Kind: ReplicatedRefusal,
		Refusal: ReplicatedRefusalReadIntentActive, HasState: true, State: state, IntentOwner: owner}); err != nil {
		t.Fatal(err)
	}
	frame := plain.Bytes()[:plain.Len()-1]
	binary.BigEndian.PutUint32(frame[1:5], uint32(len(frame)-1))
	if _, err := DecodeReplicatedResponse(bytes.NewReader(frame)); err == nil {
		t.Fatal("truncated intent owner decoded")
	}
}

// TestReplicatedIntentRefusalCarriesMachineOwner pins the server mapping
// from the machine's typed refusal to the wire owner, and the bound every
// read-shaped request admits for it.
func TestReplicatedIntentRefusalCarriesMachineOwner(t *testing.T) {
	fence := testReplicatedFence()
	state := ReplicatedMemberState{
		Fence: fence, LeaderID: fence.MemberID, Commit: 9, Applied: 8,
		CheckpointApplied: 7,
	}
	owner := distributedtxn.ID{9, 8, 7}
	var dst ReplicatedResponse
	response := dst.intentRefusal(
		errors.Join(errors.New("wrapped"), &replicatedstate.TransactionIntentActiveError{Owner: owner}), state)
	if response.IntentOwner != owner || ValidateReplicatedResponse(response) != nil {
		t.Fatalf("typed refusal=%+v", response)
	}
	if response := dst.intentRefusal(replicatedstate.ErrTransactionIntentActive, state); response.IntentOwner != ([16]byte{}) {
		t.Fatalf("ownerless refusal named %x", response.IntentOwner)
	}
	bound, err := (&ReplicatedRequest{Operation: ReplicatedReadLeader,
		Fence: fence, Relation: 1, MinimumApplied: 1, MaxValueBytes: 1, Key: []byte("k")}).maxResponseBody()
	if err != nil || bound < replicatedIntentRefusalBodyBytes {
		t.Fatalf("read bound=%d err=%v", bound, err)
	}
}
