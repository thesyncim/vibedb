package ratelimit

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestBandwidthBurstAndReadSize(t *testing.T) {
	for _, tt := range []struct{ rate, burst, want int64 }{
		{0, 10, 0}, {-1, 0, 0}, {8, 0, 8}, {8, 16, 16},
		{128 << 10, -1, 64 << 10}, {10 << 20, 0, 1 << 20}, {100 << 20, 0, 4 << 20},
	} {
		l := NewBandwidth(tt.rate, tt.burst)
		if (l == nil) != (tt.rate <= 0) || l.Limit() != max(tt.rate, 0) || l.Burst() != tt.want {
			t.Fatalf("rate %d burst %d: got limit %d burst %d", tt.rate, tt.burst, l.Limit(), l.Burst())
		}
		wantRead := int(tt.want)
		if l == nil {
			wantRead = 8 << 20
		}
		if l.ReadSize(3) != 3 || l.ReadSize(8<<20) != wantRead {
			t.Fatalf("unexpected read size for burst %d", tt.want)
		}
	}
}

func TestBandwidthConcurrentReservations(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := NewBandwidth(4, 4)
		start := time.Now()
		if err := l.WaitN(nil, 10); err != nil || time.Since(start) != 1500*time.Millisecond {
			t.Fatalf("multi-burst wait took %s, err %v", time.Since(start), err)
		}
		done := make(chan error, 3)
		for range 3 {
			go func() { done <- l.WaitN(t.Context(), 4) }()
		}
		for i := 1; i <= 3; i++ {
			if err := <-done; err != nil || time.Since(start) != 1500*time.Millisecond+time.Duration(i)*time.Second {
				t.Fatalf("wait %d finished after %s, err %v", i, time.Since(start), err)
			}
		}
	})
}

func TestBandwidthRefundsPendingChunk(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := NewBandwidth(4, 4)
		ctx, cancel := context.WithCancelCause(t.Context())
		done := make(chan error, 1)
		go func() { done <- l.WaitN(ctx, 10) }()
		synctest.Wait()
		cause := errors.New("stop transfer")
		cancel(cause)
		if err := <-done; err != cause {
			t.Fatalf("cancellation cause = %v", err)
		}
		if l.tokens != 0 {
			t.Fatalf("expected the first burst to remain charged, tokens = %v", l.tokens)
		}
		var unlimited *Bandwidth
		if unlimited.WaitN(ctx, 0) != cause || l.WaitBytes(ctx, 1) {
			t.Fatal("canceled transfer admitted")
		}
	})
}

func TestBandwidthZeroAlloc(t *testing.T) {
	l := NewBandwidth(1<<30, 1<<20)
	ctx := t.Context()
	if n := testing.AllocsPerRun(1000, func() {
		if l.WaitN(ctx, l.ReadSize(64)) != nil || !l.WaitBytes(ctx, 64) {
			t.Fatal("unexpected cancellation")
		}
	}); n != 0 {
		t.Fatalf("bandwidth allocations = %v, want 0", n)
	}
}
