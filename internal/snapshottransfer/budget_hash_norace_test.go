//go:build !race

package snapshottransfer

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/migrationbudget"
)

// A single budget consumer can reuse this timer. Advancing only on a wait
// forces the throttled path regardless of CPU speed.
type hashBudgetClock struct {
	now time.Time
	c   chan time.Time
}

func (c *hashBudgetClock) Now() time.Time { return c.now }

func (c *hashBudgetClock) NewTimer(d time.Duration) migrationbudget.Timer {
	c.now = c.now.Add(d)
	c.c <- c.now
	return c
}

func (c *hashBudgetClock) C() <-chan time.Time { return c.c }
func (c *hashBudgetClock) Stop() bool          { return false }

func TestBudgetedHashChunkZeroAllocs(t *testing.T) {
	const runs, size = 50, 64 << 10
	chunk := make([]byte, size)
	want := sha256.Sum256(chunk)
	check := func(t *testing.T, budget *migrationbudget.Budget) {
		t.Helper()
		defer budget.Close()
		calls := 0
		hash := func() {
			got, err := budgetedHashChunk(context.Background(), budget, chunk)
			if err != nil || got != want {
				t.Fatalf("digest = %x, err = %v, want %x", got, err, want)
			}
			calls++
		}
		hash()
		if n := testing.AllocsPerRun(runs, hash); n != 0 {
			t.Fatalf("budgetedHashChunk allocated %.2f times per run, want 0", n)
		}
		if got := budget.Metrics().CPU.ConsumedBytes; got != uint64(calls*size) {
			t.Fatalf("CPU bytes = %d, want %d", got, calls*size)
		}
	}
	t.Run("realClock", func(t *testing.T) {
		// Cover the explicit warmup and the one in AllocsPerRun. Otherwise
		// fast hash implementations can exhaust the burst and allocate timers.
		budget, err := migrationbudget.New(transferBudgetConfig(4, 1<<30, (runs+2)*size))
		if err != nil {
			t.Fatal(err)
		}
		check(t, budget)
	})
	t.Run("throttled", func(t *testing.T) {
		clock := &hashBudgetClock{c: make(chan time.Time, 1)}
		budget, err := migrationbudget.NewWithClock(transferBudgetConfig(4, 1<<30, 1<<20), clock)
		if err != nil {
			t.Fatal(err)
		}
		check(t, budget)
		if budget.Metrics().CPU.ThrottleEvents == 0 {
			t.Fatal("expected CPU throttling")
		}
	})
}
