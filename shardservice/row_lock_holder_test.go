package shardservice

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"testing"
)

// TestRowLockRefusalNamesHolder pins that a refused acquire names the
// holder blocking it, with the tag the holder attached, so the holder's own
// gateway can settle it without waiting out its lease.
func TestRowLockRefusalNamesHolder(t *testing.T) {
	m := NewRowLockManager()
	group := testRowLockGroup(1)
	key := []ReplicatedRowLockKey{{Relation: 1, Key: []byte("k")}}
	holder, waiter := testRowLockOwner(1), testRowLockOwner(2)
	if _, err := m.Acquire(context.Background(), group, 1, ReplicatedRowLockRequest{
		Action: RowLockActionAcquire, OwnerID: holder, OwnerTS: 1, OwnerTag: 0x1234,
		Strength: RowLockStrengthUpdate, WaitMode: RowLockWaitNoWait, Keys: key,
	}); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []RowLockWaitMode{RowLockWaitNoWait, RowLockWaitBlock} {
		_, err := m.Acquire(context.Background(), group, 1, ReplicatedRowLockRequest{
			Action: RowLockActionAcquire, OwnerID: waiter, OwnerTS: 2, OwnerTag: 0x99,
			Strength: RowLockStrengthUpdate, WaitMode: mode, WaitTimeoutMs: 1, Keys: key,
		})
		got, tag, ok := RowLockConflictHolder(err)
		if !errors.Is(err, ErrRowLocked) || !ok || got != holder || tag != 0x1234 {
			t.Fatalf("mode %d: err=%v holder=%x tag=%x ok=%t", mode, err, got, tag, ok)
		}
	}
}

// TestRowLockRequestCarriesOwnerTag round-trips the request's owner tag.
func TestRowLockRequestCarriesOwnerTag(t *testing.T) {
	req := ReplicatedRowLockRequest{
		Action: RowLockActionAcquire, OwnerID: testRowLockOwner(3), OwnerTS: 7, OwnerTag: 0xfeedface,
		Strength: RowLockStrengthShare, WaitMode: RowLockWaitBlock, LeaseTTLMs: 1000, WaitTimeoutMs: 5,
		Keys: []ReplicatedRowLockKey{{Relation: 2, Key: []byte("row")}},
	}
	raw, err := AppendReplicatedRowLockRequest(nil, req)
	if err != nil {
		t.Fatal(err)
	}
	got, err := OpenReplicatedRowLockRequest(raw)
	if err != nil || got.OwnerTag != req.OwnerTag || got.OwnerTS != req.OwnerTS ||
		got.LeaseTTLMs != req.LeaseTTLMs || got.WaitTimeoutMs != req.WaitTimeoutMs ||
		len(got.Keys) != 1 || !bytes.Equal(got.Keys[0].Key, req.Keys[0].Key) {
		t.Fatalf("decoded=%+v err=%v", got, err)
	}
}

// TestRowLockRefusalHolderRoundTripsEveryEncoder carries the holder and its
// tag through the plain and mux response encoders, for both row-lock
// refusals, and refuses a tag on any other response.
func TestRowLockRefusalHolderRoundTripsEveryEncoder(t *testing.T) {
	fence := testReplicatedFence()
	state := ReplicatedMemberState{Fence: fence, LeaderID: fence.MemberID, Commit: 9, Applied: 8, CheckpointApplied: 7}
	holder := [16]byte{9, 8, 7, 6, 5, 4, 3, 2, 1, 2, 3, 4, 5, 6, 7, 8}
	for _, refusal := range []ReplicatedRefusalCode{ReplicatedRefusalRowLocked, ReplicatedRefusalDeadlock} {
		response := &ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: refusal, HasState: true, State: state,
			IntentOwner: holder, LockHolderTag: 0xabcdef}
		var plain bytes.Buffer
		if err := EncodeReplicatedResponse(&plain, response); err != nil {
			t.Fatal(err)
		}
		if want := 5 + replicatedIntentRefusalBodyBytes + 8; plain.Len() != want {
			t.Fatalf("plain frame=%d bytes, want %d", plain.Len(), want)
		}
		decoded, err := DecodeReplicatedResponse(bytes.NewReader(plain.Bytes()))
		if err != nil || decoded.IntentOwner != holder || decoded.LockHolderTag != 0xabcdef {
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
			mux.IntentOwner != holder || mux.LockHolderTag != 0xabcdef {
			t.Fatalf("mux decoded=%+v ok=%t err=%v", mux, ok, err)
		}
		// A truncated tag does not decode.
		frame := plain.Bytes()[:plain.Len()-1]
		binary.BigEndian.PutUint32(frame[1:5], uint32(len(frame)-1))
		if _, err := DecodeReplicatedResponse(bytes.NewReader(frame)); err == nil {
			t.Fatal("truncated holder tag decoded")
		}
	}
	if err := ValidateReplicatedResponse(&ReplicatedResponse{Kind: ReplicatedRefusal,
		Refusal: ReplicatedRefusalReadIntentActive, HasState: true, State: state, LockHolderTag: 1}); err == nil {
		t.Fatal("intent refusal accepted a holder tag")
	}
}
