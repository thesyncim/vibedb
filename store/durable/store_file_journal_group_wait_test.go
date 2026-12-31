package durable

import (
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/thesyncim/vibekit/cpuwait"
)

// Run one waiter on the captured fence and another past the capture. Both
// have to park before the checkpoint covers their tickets. Keep the two
// workers alive across rounds so the measurement includes only the handoff.
func journalParkedRound(t testing.TB) func() {
	t.Helper()
	var table Table
	table.initJournalGroupLocked()
	g := &table.journalGroup
	var wg sync.WaitGroup
	work := make(chan uint64)
	done := make(chan error, 2)
	for range 2 {
		wg.Go(func() {
			for ticket := range work {
				done <- table.journalGroupAwait(ticket)
			}
		})
	}
	t.Cleanup(func() {
		close(work)
		g.recycleAdvance(&table)
		wg.Wait()
	})
	return func() {
		first := g.depositBump(64, 1)
		g.mu.Lock()
		g.syncState, g.syncingThrough = journalSyncInFlight, first
		g.mu.Unlock()
		work <- first
		work <- g.depositBump(64, 1)
		var backoff cpuwait.Backoff
		deadline := time.Now().Add(10 * time.Second)
		for {
			g.mu.Lock()
			parked := g.parked == 2
			g.mu.Unlock()
			if parked {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("journal waiters did not park")
			}
			backoff.Spin()
		}
		g.recycleAdvance(&table)
		for range 2 {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
	}
}

func BenchmarkJournalGroupParked(b *testing.B) {
	round := journalParkedRound(b)
	b.ReportAllocs()
	for b.Loop() {
		round()
	}
}

func TestJournalGroupParkedZeroAlloc(t *testing.T) {
	round := journalParkedRound(t)
	if raceDetectorEnabled {
		for range 100 {
			round()
		}
		return
	}
	if allocs := testing.AllocsPerRun(100, round); allocs != 0 {
		t.Fatalf("journal notifications allocated %.2f times per pair", allocs)
	}
}

func assertJournalWaiters(t *testing.T, g *journalCommitGroup, want int, state journalSyncState) {
	t.Helper()
	g.mu.Lock()
	parked, current := g.parked, g.syncState
	g.mu.Unlock()
	if parked != want || current != state {
		t.Fatalf("journal state %d with %d waiters, want %d with %d", current, parked, state, want)
	}
}

// A later failure wakes both classes of ticket. Covered waiters must park
// again, retaining their close-drain registration until the fence resolves.
func TestJournalGroupParkedFailureAndDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var table Table
		table.initJournalGroupLocked()
		g := &table.journalGroup
		first := g.depositBump(64, 1)
		later := g.depositBump(64, 1)
		g.syncState, g.syncingThrough = journalSyncInFlight, first
		captured, pending := make(chan error, 1), make(chan error, 1)
		drained := make(chan struct{})
		table.durabilityWait.Add(2)
		go func() { captured <- (WriteAck{table: &table, ticket: first}).Wait() }()
		go func() { pending <- (WriteAck{table: &table, ticket: later}).Wait() }()
		go func() { table.durabilityWait.Wait(); close(drained) }()
		synctest.Wait()
		assertJournalWaiters(t, g, 2, journalSyncInFlight)
		g.fail(ErrClosed)
		synctest.Wait()
		if err := <-pending; err != ErrClosed {
			t.Fatalf("later ticket returned %v", err)
		}
		assertJournalWaiters(t, g, 1, journalSyncInFlight)
		select {
		case <-drained:
			t.Fatal("close drain returned while covered ticket was unresolved")
		default:
		}
		g.recycleAdvance(&table)
		if err := <-captured; err != nil {
			t.Fatalf("covered ticket returned %v", err)
		}
		<-drained
		assertJournalWaiters(t, g, 0, journalSyncInFlight)
	})
}

func TestJournalGroupParkedLingerFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var table Table
		table.options.CommitCoalesce = time.Second
		table.initJournalGroupLocked()
		g := &table.journalGroup
		first := g.depositBump(64, 1)
		done := make(chan error, 2)
		go func() { done <- table.journalGroupAwait(first) }()
		synctest.Wait()
		later := g.depositBump(64, 1)
		go func() { done <- table.journalGroupAwait(later) }()
		synctest.Wait()
		g.fail(ErrClosed)
		synctest.Wait()
		// During linger the later ticket still belongs to this fence.
		// Only the leader can decide whether it will proceed to Sync.
		assertJournalWaiters(t, g, 1, journalSyncLingering)
		if len(done) != 0 {
			t.Fatal("returned before the leader resolved the linger window")
		}
		for range 2 {
			if err := <-done; err != ErrClosed {
				t.Fatalf("aborted fence returned %v", err)
			}
		}
		assertJournalWaiters(t, g, 0, journalSyncIdle)
	})
}
