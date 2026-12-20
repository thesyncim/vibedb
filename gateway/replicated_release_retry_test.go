package gateway

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/shardservice"
)

func TestDecidedReleaseRetry(t *testing.T) {
	unavailable := &ReplicatedRefusalError{Code: shardservice.ReplicatedRefusalUnavailable}
	var joined error
	for range 5 {
		joined = errors.Join(joined, unavailable)
	}
	errLeader := errors.Join(ErrReplicatedLeader, joined)
	calls := 0
	err := retryDecidedRelease(t.Context(), func(ctx context.Context) error {
		calls++
		if calls == 1 {
			return errLeader
		}
		if _, ok := ctx.Deadline(); !ok {
			t.Fatal("unbounded retry")
		}
		return nil
	})
	if err != nil || calls != 2 {
		t.Fatalf("calls=%d err=%v", calls, err)
	}
	for _, cause := range []error{raftservice.ErrOutcomeUnknown, ErrReplicatedTransaction, ErrStaleGeneration, context.Canceled, &ReplicatedRefusalError{Code: shardservice.ReplicatedRefusalUnauthorized}} {
		calls = 0
		err := retryDecidedRelease(t.Context(), func(context.Context) error { calls++; return errors.Join(errLeader, cause) })
		if calls != 1 || !errors.Is(err, cause) {
			t.Fatalf("cause=%v calls=%d err=%v", cause, calls, err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
	defer cancel()
	calls = 0
	err = retryDecidedRelease(ctx, func(context.Context) error { calls++; return errLeader })
	if calls != 1 || !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, ErrReplicatedLeader) {
		t.Fatalf("deadline calls=%d err=%v", calls, err)
	}
}
func BenchmarkDecidedRelease(b *testing.B) {
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		if err := retryDecidedRelease(ctx, func(context.Context) error { return nil }); err != nil {
			b.Fatal(err)
		}
	}
}
