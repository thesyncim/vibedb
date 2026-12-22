package shardservice

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

func TestReadIntentsCodec(t *testing.T) {
	_, inner := testReplicatedSQLPointCall(testReplicatedServingState(), PrimaryKeyReadRequest{})
	inner.ReadIntents = ReadIntentsWait
	var frame bytes.Buffer
	if err := EncodeRequest(&frame, inner); err != nil {
		t.Fatal(err)
	}
	if size, err := RequestFrameBytes(inner); err != nil || size != frame.Len() {
		t.Fatalf("frame size %d err=%v, encoded %d", size, err, frame.Len())
	}
	decoded, err := DecodeRequest(bytes.NewReader(frame.Bytes()))
	if err != nil || decoded.ReadIntents != ReadIntentsWait {
		t.Fatalf("decoded %+v err=%v", decoded, err)
	}
	at := bytes.LastIndex(frame.Bytes(), []byte{readIntentsMarker, byte(ReadIntentsWait)})
	for _, value := range []byte{0, 3} {
		bad := bytes.Clone(frame.Bytes())
		bad[at+1] = value
		if _, err := DecodeRequest(bytes.NewReader(bad)); err == nil {
			t.Fatalf("policy %d decoded", value)
		}
	}
}

// pendingUntil waits for intents that go when the channel closes.
type pendingUntil chan struct{}

func (released pendingUntil) Pending() <-chan struct{} {
	select {
	case <-released:
		return nil
	default:
		return released
	}
}

type intentWaitOwner struct {
	*replicatedSQLPointPathOwner
	released chan struct{}
}

func (owner *intentWaitOwner) ReadLinearizablePointInto(
	context.Context, raftservice.LinearizablePointReadRequest, *raftservice.LinearizablePointReadCut,
) error {
	owner.pointCall++
	select {
	case <-owner.released:
		return replicatedstate.ErrReadBufferBound // any other outcome
	default:
		return &replicatedstate.TransactionIntentActiveError{Wait: pendingUntil(owner.released)}
	}
}

func TestReadWaitsForIntentReleaseOnlyWhenAsked(t *testing.T) {
	primary := PrimaryKeyReadRequest{Relation: 1, MaxDocumentBytes: 1024,
		PrimaryPaths: [][]byte{[]byte("/id")}, Keys: [][]byte{[]byte("k")}}
	state := testReplicatedServingState()
	state.Identity.Distribution, state.Identity.Shard = "data", "all"
	run := func(ctx context.Context, policy ReadIntentPolicy, owner *intentWaitOwner) *ReplicatedResponse {
		request, inner := testReplicatedSQLPointCall(state, primary)
		inner.ReadIntents = policy
		owner.replicatedSQLPointPathOwner = &replicatedSQLPointPathOwner{
			fakeReplicatedOwner: &fakeReplicatedOwner{state: state}, dataErr: errors.New("data path")}
		server := &ReplicatedServer{owner: owner, requestTimeout: time.Minute,
			frames: replicatedFrameByteBudget{limit: 2 << 20}}
		return server.executeReplicatedQueryCall(ctx, request, state, inner, nil)
	}

	refused := &intentWaitOwner{released: make(chan struct{})}
	if got := run(t.Context(), ReadIntentsRefuse, refused); got.Refusal != ReplicatedRefusalReadIntentActive || refused.pointCall != 1 {
		t.Fatalf("refusal %v after %d reads, want an immediate intent refusal", got.Refusal, refused.pointCall)
	}

	waited := &intentWaitOwner{released: make(chan struct{})}
	time.AfterFunc(20*time.Millisecond, func() { close(waited.released) })
	if got := run(t.Context(), ReadIntentsWait, waited); got.Refusal != ReplicatedRefusalReadBufferBound || waited.pointCall != 2 {
		t.Fatalf("refusal %v after %d reads, want one more read after the release", got.Refusal, waited.pointCall)
	}

	deferred := &intentWaitOwner{released: make(chan struct{})}
	time.AfterFunc(20*time.Millisecond, func() { close(deferred.released) })
	started := time.Now()
	if got := run(t.Context(), ReadIntentsDefer, deferred); got.Refusal != ReplicatedRefusalReadIntentActive ||
		deferred.pointCall != 1 || time.Since(started) < 20*time.Millisecond {
		t.Fatalf("refusal %v after %d reads and %v, want the refusal once the release came", got.Refusal, deferred.pointCall, time.Since(started))
	}

	canceled, cancel := context.WithCancel(t.Context())
	time.AfterFunc(20*time.Millisecond, cancel)
	started = time.Now()
	left := &intentWaitOwner{released: make(chan struct{})}
	if got := run(canceled, ReadIntentsWait, left); got.Refusal != ReplicatedRefusalReadIntentActive || time.Since(started) >= ReadIntentHandback {
		t.Fatalf("canceled wait: refusal %v after %v", got.Refusal, time.Since(started))
	}
}
