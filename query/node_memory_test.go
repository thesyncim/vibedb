package query

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/store"
)

// nodeMemoryLedger is a ledger whose query share is 35% of bound.
func nodeMemoryLedger(t *testing.T, bound uint64) *nodemem.Ledger {
	t.Helper()
	ledger := nodemem.NewLedger(nodemem.PlanFor(bound))
	t.Cleanup(func() {
		if used := ledger.Query.Used(); used != 0 {
			t.Errorf("query share leaked %d bytes", used)
		}
		if stats := ledger.Stats(); stats.RegisteredStatements != 0 || stats.PendingShedBytes != 0 {
			t.Errorf("shed registry leaked: %+v", stats)
		}
	})
	return ledger
}

func payloadSegment(t *testing.T, rows int) *store.Segment {
	t.Helper()
	var segment store.Segment
	payload := strings.Repeat("x", 200)
	for row := range rows {
		if _, err := segment.Append(fmt.Appendf(nil, `{"n":%d,"s":"%s"}`, row, payload)); err != nil {
			t.Fatal(err)
		}
	}
	return &segment
}

func runCharged(segment *store.Segment, reservation *nodemem.Reservation, cancel *CancelFlag) error {
	exec := Exec{Options: ExecOptions{ResultRows: -1, ResultBytes: -1, Memory: reservation, Cancel: cancel}}
	return Select(Path("n"), Path("s")).RunInto(&exec, FromSegment(segment))
}

func TestNodeQueryShareRefusesOversizedStatement(t *testing.T) {
	ledger := nodeMemoryLedger(t, 20<<20) // query share 7 MiB
	segment := payloadSegment(t, 20000)   // ~10 MiB of result
	var reservation nodemem.Reservation
	reservation.Begin(ledger)
	err := runCharged(segment, &reservation, nil)
	var shareErr *nodemem.QueryShareError
	if !errors.As(err, &shareErr) || !errors.Is(err, nodemem.ErrQueryMemory) {
		t.Fatalf("oversized statement error = %v, want QueryShareError", err)
	}
	if errors.Is(err, ErrResultBudget) || errors.Is(err, ErrWorkBudget) || errors.Is(err, ErrCanceled) {
		t.Fatalf("node share error must not read as a per-query budget or cancel: %v", err)
	}
	if ledger.Query.Used() > ledger.Query.Limit() || reservation.Bytes() > ledger.Query.Limit() {
		t.Fatalf("charge %d over share %d", ledger.Query.Used(), ledger.Query.Limit())
	}
	reservation.Release()

	// The same statement without a node reservation is bounded only by its
	// own budgets and succeeds.
	if err := runCharged(segment, nil, nil); err != nil {
		t.Fatalf("uncharged statement = %v", err)
	}
}

func TestNodeQueryShareConcurrentStatementsNeverBothOverShare(t *testing.T) {
	ledger := nodeMemoryLedger(t, 20<<20) // query share 7 MiB
	segment := payloadSegment(t, 8000)    // ~4 MiB each
	// Each statement fits the share alone.
	var alone nodemem.Reservation
	alone.Begin(ledger)
	if err := runCharged(segment, &alone, nil); err != nil {
		t.Fatalf("one statement alone = %v", err)
	}
	alone.Release()
	// Concurrently, at most one completes; a refused statement may also have
	// stopped the other by holding part of the share (fail, never wait).
	for round := 0; round < 20; round++ {
		var reservations [2]nodemem.Reservation
		var errs [2]error
		var wg sync.WaitGroup
		for i := range reservations {
			reservations[i].Begin(ledger)
			wg.Add(1)
			go func() {
				defer wg.Done()
				errs[i] = runCharged(segment, &reservations[i], nil)
			}()
		}
		wg.Wait()
		// Both statements hold their charge until released, as a session
		// holds it until the statement ends.
		if errs[0] == nil && errs[1] == nil {
			t.Fatalf("round %d: both statements succeeded over the share (%d + %d > %d)",
				round, reservations[0].Bytes(), reservations[1].Bytes(), ledger.Query.Limit())
		}
		for i, err := range errs {
			if err != nil && !errors.Is(err, nodemem.ErrQueryMemory) {
				t.Fatalf("round %d statement %d error = %v", round, i, err)
			}
		}
		if ledger.Query.Used() > ledger.Query.Limit() {
			t.Fatalf("charge %d over share", ledger.Query.Used())
		}
		reservations[0].Release()
		reservations[1].Release()
	}
}

func TestNodeMemoryTripShedsLargestStatement(t *testing.T) {
	ledger := nodeMemoryLedger(t, 20<<20)
	plan := ledger.Plan()
	large := payloadSegment(t, 8000) // ~4 MiB: over the 3.5 MiB release threshold
	small := payloadSegment(t, 10)

	var bigFlag, smallFlag CancelFlag
	var big, little nodemem.Reservation
	big.Begin(ledger)
	little.Begin(ledger)
	bigFlag.BindShed(big.ShedSignal())
	smallFlag.BindShed(little.ShedSignal())
	if err := runCharged(large, &big, &bigFlag); err != nil {
		t.Fatal(err)
	}
	if err := runCharged(small, &little, &smallFlag); err != nil {
		t.Fatal(err)
	}
	if shed := ledger.Observe(plan.TripBytes() + 1); shed != 1 {
		t.Fatalf("trip shed %d statements, want 1", shed)
	}
	if !big.Shed() || little.Shed() {
		t.Fatalf("shed big=%v small=%v, want only the largest", big.Shed(), little.Shed())
	}
	// The shed statement stops at its next checkpoint; the owner reports it
	// as ErrQueryShed (see the gateway and shard owners).
	if err := runCharged(large, &big, &bigFlag); !errors.Is(err, ErrCanceled) {
		t.Fatalf("shed statement continued: %v", err)
	}
	if err := runCharged(small, &little, &smallFlag); err != nil {
		t.Fatalf("small statement did not survive the shed: %v", err)
	}
	bigFlag.BindShed(nil)
	smallFlag.BindShed(nil)
	if bigFlag.Canceled() {
		t.Fatal("unbound flag still reads as canceled")
	}
	big.Release()
	little.Release()
	if ledger.Query.Used() != 0 {
		t.Fatalf("reservations did not return to zero: %d", ledger.Query.Used())
	}
}
