package distributedtxn

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
)

func TestBeginInto(t *testing.T) {
	ctx := t.Context()
	c, _, _, _ := newTestCoordinator(t, nil, 0, IsolationSerializable)
	var dst InteractiveTxn
	if err := c.BeginInto(ctx, BeginOptions{}, nil); !errors.Is(err, ErrInvalidConfig) {
		t.Fatal(err)
	}
	if err := c.BeginInto(ctx, BeginOptions{}, &dst); err != nil {
		t.Fatal(err)
	}
	id := dst.id
	if err := c.BeginInto(ctx, BeginOptions{}, &dst); !errors.Is(err, ErrInvalidConfig) || dst.id != id || c.ActiveTxnCount() != 1 {
		t.Fatal(err)
	}
	if err := dst.Put(ctx, 1, []byte("key"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	if err := dst.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := c.BeginInto(canceled, BeginOptions{}, &dst); !errors.Is(err, context.Canceled) || c.ActiveTxnCount() != 0 {
		t.Fatal(err)
	}
	iso := IsolationSnapshot
	if err := c.BeginInto(ctx, BeginOptions{Isolation: &iso}, &dst); err != nil || !dst.IsClean() || dst.id == id || dst.isolation != iso {
		t.Fatal(err)
	}
	if _, ok, err := dst.Read(ctx, 1, []byte("key")); err != nil || ok {
		t.Fatal(err)
	}
	if _, err := dst.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.BeginInto(ctx, BeginOptions{}, &dst); err != nil || dst.isolation != IsolationSerializable || !dst.IsClean() {
		t.Fatal(err)
	}
	if err := dst.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
}

// A settle that read a transaction from the active map races BeginInto
// recycling the same storage for another coordinator: it must never expire
// the newer transaction.
func TestBeginIntoIdleExpirySettleRace(t *testing.T) {
	c, _, _, _ := newTestCoordinator(t, nil, 0, IsolationSerializable)
	c.cfg.IdleTimeout = time.Second
	other, _, _, _ := newTestCoordinator(t, nil, 0, IsolationSerializable)
	done := make(chan struct{})
	stop := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
				future := time.Now().Add(time.Hour)
				for i := range c.activeShards {
					shard := &c.activeShards[i]
					shard.mu.Lock()
					var (
						tx *InteractiveTxn
						id uint64
					)
					for eid, entry := range shard.entries {
						if c.idleExpiredAt(entry.txn, future) {
							tx, id = entry.txn, eid
							break
						}
					}
					shard.mu.Unlock()
					if tx != nil {
						c.settleIdleExpired(t.Context(), tx, id, future)
					}
				}
			}
		}
	}()
	defer func() { close(stop); <-done }()
	var dst InteractiveTxn
	for i := 0; i < 10000; i++ {
		coord := c
		if i%2 == 1 {
			coord = other
		}
		if err := coord.BeginInto(t.Context(), BeginOptions{}, &dst); err != nil {
			t.Fatal(err)
		}
		if coord == other && dst.Expired(context.Background()) {
			t.Fatal("stale reaper expired reused transaction")
		}
		if err := dst.Rollback(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if c.ActiveTxnCount() != 0 || other.ActiveTxnCount() != 0 {
		t.Fatal("leaked transaction")
	}
}

func BenchmarkBeginIntoReadPutRollback(b *testing.B) {
	c, err := NewInteractiveCoordinator(InteractiveConfig{Clock: hlc.NewClock(nil, 0), Decisions: NewMemoryDecisionStore(), Participants: NewMemoryParticipantStore(), Isolation: IsolationSerializable})
	if err != nil {
		b.Fatal(err)
	}
	var dst InteractiveTxn
	key, val := []byte("key"), []byte("value")
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		if err := c.BeginInto(ctx, BeginOptions{}, &dst); err != nil {
			b.Fatal(err)
		}
		if _, ok, err := dst.Read(ctx, 1, key); err != nil || ok {
			b.Fatal(err)
		}
		if err := dst.Put(ctx, 1, key, val); err != nil {
			b.Fatal(err)
		}
		if err := dst.Rollback(ctx); err != nil {
			b.Fatal(err)
		}
	}
}
