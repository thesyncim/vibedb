package gateway

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/sql/driver"
)

// A paged phase 1 that lasts several coordinator leases keeps its lease from
// its own stage pages: another gateway's recovery never finds it expired, and
// the commit succeeds.
func TestLiveRF3PagedStageRenewsLeaseFromItsPages(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	const lease = time.Second
	a := newLiveRF3RecordGateway(t, h, lease)
	b := newLiveRF3RecordGateway(t, h, lease)
	ctx, err := h.serviceauthzContext()
	if err != nil {
		t.Fatal(err)
	}

	var heartbeats, pages atomic.Int64
	a.store.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, _ uint64, _ []byte) {
		switch op {
		case distributedtxn.ReplicatedHeartbeatInteractiveCoordinator:
			heartbeats.Add(1)
		case distributedtxn.ReplicatedStagePrepareTargetPage:
			pages.Add(1)
			// Each page is slow, so phase 1 spans several leases.
			time.Sleep(lease / 3)
		}
	})

	dtx, err := h.executor.BeginDistributedTx(ctx, a.coord, driver.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	// The two shards stage concurrently. Allow enough pages on the
	// longer shard to span two leases even with negligible I/O.
	const rows = 5000
	var stmt strings.Builder
	for i := 0; i < rows; i += 500 {
		stmt.Reset()
		stmt.WriteString("INSERT INTO messages (id, n) VALUES ")
		for j := i; j < i+500; j++ {
			if j > i {
				stmt.WriteString(", ")
			}
			fmt.Fprintf(&stmt, "('lease-%06d', %d)", j, j)
		}
		if _, err := dtx.ExecSQL(ctx, stmt.String(), nil); err != nil {
			t.Fatalf("insert at %d: %v", i, err)
		}
	}

	committed := make(chan error, 1)
	start := time.Now()
	go func() {
		_, err := dtx.Commit(ctx)
		committed <- err
	}()
	var commitErr error
	for done := false; !done; {
		select {
		case commitErr = <-committed:
			done = true
		case <-time.After(lease / 4):
			report, err := b.store.RecoverInteractiveRecords(context.Background())
			if err != nil {
				// A pass may meet a busy leader; only a push matters here.
				t.Logf("recovery pass: %v", err)
			}
			if report.Pushed != 0 {
				t.Fatalf("recovery pushed a live paged commit after %s: %+v", time.Since(start).Round(time.Millisecond), report)
			}
		}
	}
	elapsed := time.Since(start)
	if commitErr != nil {
		t.Fatalf("commit: %v", commitErr)
	}
	if elapsed < 2*lease {
		t.Fatalf("phase 1 took %s with %d pages; the test needs it to span at least two leases", elapsed, pages.Load())
	}
	if heartbeats.Load() == 0 {
		t.Fatalf("no lease renewal during a %s phase 1 of %d pages", elapsed, pages.Load())
	}
	t.Logf("phase 1 %s, %d stage pages, %d lease renewals", elapsed.Round(time.Millisecond), pages.Load(), heartbeats.Load())
}
