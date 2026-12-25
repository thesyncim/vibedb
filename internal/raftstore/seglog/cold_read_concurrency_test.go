package seglog

import (
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSeglogActiveReaderLeaseSurvivesConcurrentRotateAndReclaim(t *testing.T) {
	oldMin, oldMax := reclaimMinSegments, reclaimMaxSegments
	reclaimMinSegments, reclaimMaxSegments = 1, 2
	t.Cleanup(func() { reclaimMinSegments, reclaimMaxSegments = oldMin, oldMax })

	dir := t.TempDir()
	e, err := createTestEngine(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err = e.Reserve(1<<20, 4096, 4096); err != nil {
		_ = e.Close()
		t.Fatal(err)
	}
	if err = e.ReserveReaders(2); err != nil {
		_ = e.Close()
		t.Fatal(err)
	}
	if err = e.ReserveGroup(1, 4096); err != nil {
		_ = e.Close()
		t.Fatal(err)
	}
	e.SetDataSyncForTesting(func(*os.File) error { return nil })

	if err := e.PersistWave(Wave{
		ID: waveID(1),
		Batches: []ReadyBatch{{
			GroupID: 1,
			Entries: []Entry{{Index: 1, Term: 1, Data: []byte("active-payload-1")}},
			Hard:    &HardState{Term: 1, Commit: 1},
		}},
	}); err != nil {
		t.Fatal(err)
	}

	// Acquire a ReadLease on the active segment before rotating it away.
	loc, term, compacted, ok, lease, err := e.LookupExactLease(1, 1)
	if err != nil || !ok || compacted || term != 1 || !lease.Valid() {
		t.Fatalf("LookupExactLease(1,1) = term=%d compacted=%v ok=%v valid=%v err=%v", term, compacted, ok, lease.Valid(), err)
	}

	// Rotate and seal the segment while the active ReadLease is still held.
	if err := e.Rotate(nil); err != nil {
		lease.Close()
		t.Fatal(err)
	}
	if err := e.WaitSeal(); err != nil {
		lease.Close()
		t.Fatal(err)
	}

	// The lease pinned the old active fd; reading through it must still succeed.
	got, err := lease.Read(loc, make([]byte, loc.Bytes))
	if err != nil || string(got) != "active-payload-1" {
		lease.Close()
		t.Fatalf("lease.Read after Rotate = %q, %v; want active-payload-1", got, err)
	}

	// Compact group 1 so segment 1 becomes reclaimable, then start reclaim while
	// the lease is held; reclaim must wait until lease.Close() before unlinking.
	if err := e.PersistWave(Wave{
		ID: waveID(2),
		Batches: []ReadyBatch{{
			GroupID: 1,
			Entries: []Entry{{Index: 2, Term: 1, Data: []byte("active-payload-2")}},
			Hard:    &HardState{Term: 1, Commit: 2},
			Checkpoint: &Checkpoint{
				ID:    [16]byte{1, 2, 3},
				Index: 2,
				Term:  1,
			},
		}},
	}); err != nil {
		lease.Close()
		t.Fatal(err)
	}
	if err := e.Rotate(nil); err != nil {
		lease.Close()
		t.Fatal(err)
	}
	if err := e.WaitSeal(); err != nil {
		lease.Close()
		t.Fatal(err)
	}

	reclaimDone := make(chan error, 1)
	go func() {
		reclaimDone <- e.ReclaimDeadPrefix()
	}()

	// Give reclaim a brief window to reach waitRetiredReaders while lease is held.
	time.Sleep(25 * time.Millisecond)
	gotAgain, err := lease.Read(loc, make([]byte, loc.Bytes))
	if err != nil || string(gotAgain) != "active-payload-1" {
		lease.Close()
		<-reclaimDone
		t.Fatalf("lease.Read while reclaim waited = %q, %v", gotAgain, err)
	}

	lease.Close()
	select {
	case err := <-reclaimDone:
		// The engine's one-second maintenance tick may do this reclaim first.
		// It then either finished or has its cleanup in flight, and Close
		// below waits for that.
		if err != nil && !errors.Is(err, errBoundsReclaimThreshold) && !errors.Is(err, errBoundsReclaimBusy) {
			t.Fatalf("ReclaimDeadPrefix: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ReclaimDeadPrefix timed out after active ReadLease closed")
	}
	if err := e.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := openTestEngine(dir)
	if err != nil {
		t.Fatalf("openTestEngine after reclaim: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	meta, ok := reopened.Metadata(1)
	if !ok || meta.Checkpoint.Index != 2 || meta.LastIndex != 2 {
		t.Fatalf("recovered Metadata(1) = %+v, %v; want checkpoint/last=2", meta, ok)
	}
}

// TestSeglogSealedLookupDoesNotBlockMetaMuWriteLock deterministically proves
// that sealed-segment route lookup (reader.routes.Point) executes outside
// Engine.metaMu so PersistWave never stalls behind cold sealed-route disk I/O.
func TestSeglogSealedLookupDoesNotBlockMetaMuWriteLock(t *testing.T) {
	e := newReservedEngine(t, 1, 2)
	defer func() { _ = e.Close() }()
	e.SetDataSyncForTesting(func(*os.File) error { return nil })

	// Write 2 entries in segment 1 (so DescriptorCount > 0, exercising LazyRouteReader.Point).
	if err := e.PersistWave(Wave{
		ID: waveID(1),
		Batches: []ReadyBatch{{
			GroupID: 1,
			Entries: []Entry{
				{Index: 1, Term: 1, Data: []byte("sealed-1")},
				{Index: 2, Term: 1, Data: []byte("sealed-2")},
			},
			Hard: &HardState{Term: 1, Commit: 2},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := e.Rotate(nil); err != nil {
		t.Fatal(err)
	}
	if err := e.WaitSeal(); err != nil {
		t.Fatal(err)
	}
	if err := e.PrepareSegment(1); err != nil {
		t.Fatal(err)
	}

	// Pin the cached sealed reader's routesMu to simulate a slow sealed-route disk read.
	e.readerMu.Lock()
	var sealedReader *segmentReader
	for _, r := range e.readers {
		if r != nil && r.id == 1 && r.file != nil {
			sealedReader = r
			break
		}
	}
	e.readerMu.Unlock()
	if sealedReader == nil {
		t.Fatal("prepared reader for segment 1 not found")
	}

	sealedReader.routesMu.Lock()
	lookupDone := make(chan error, 1)
	go func() {
		_, term, compacted, found, err := e.LookupExact(1, 2)
		if err == nil && (compacted || !found || term != 1) {
			err = fmt.Errorf("unexpected lookup result: term=%d compacted=%v found=%v", term, compacted, found)
		}
		lookupDone <- err
	}()

	// Wait until LookupExact has acquired the reader lease and is blocked on routesMu.
	deadline := time.Now().Add(3 * time.Second)
	for sealedReader.leases.Load() == 0 {
		if time.Now().After(deadline) {
			sealedReader.routesMu.Unlock()
			t.Fatal("timed out waiting for LookupExact to enter sealed route lookup")
		}
		time.Sleep(time.Millisecond)
	}

	// While LookupExact is blocked in the sealed route section, PersistWave
	// (which requires e.metaMu.Lock()) MUST complete immediately without stalling!
	persistDone := make(chan error, 1)
	go func() {
		persistDone <- e.PersistWave(Wave{
			ID: waveID(2),
			Batches: []ReadyBatch{{
				GroupID: 2,
				Entries: []Entry{{Index: 1, Term: 1, Data: []byte("concurrent-write")}},
				Hard:    &HardState{Term: 1, Commit: 1},
			}},
		})
	}()

	select {
	case err := <-persistDone:
		if err != nil {
			sealedReader.routesMu.Unlock()
			t.Fatalf("PersistWave failed while sealed lookup was blocked: %v", err)
		}
	case <-time.After(2 * time.Second):
		sealedReader.routesMu.Unlock()
		t.Fatal("PersistWave stalled behind sealed LookupExact (metaMu was held across routes.Point)")
	}

	// Release routesMu and confirm LookupExact completes cleanly.
	sealedReader.routesMu.Unlock()
	select {
	case err := <-lookupDone:
		if err != nil {
			t.Fatalf("LookupExact failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("LookupExact did not finish after releasing routesMu")
	}
	if err := e.DeepVerify(); err != nil {
		t.Fatalf("DeepVerify: %v", err)
	}
}

func TestSeglogConcurrentColdReadsPersistRotateAndReclaim(t *testing.T) {
	oldMin, oldMax := reclaimMinSegments, reclaimMaxSegments
	reclaimMinSegments, reclaimMaxSegments = 2, 4
	t.Cleanup(func() { reclaimMinSegments, reclaimMaxSegments = oldMin, oldMax })

	dir := t.TempDir()
	e, err := createTestEngine(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()
	if err = e.Reserve(1<<20, 4096, 4096); err != nil {
		t.Fatal(err)
	}
	// Tight reader slot count (2) forces frequent reader eviction + unlocked
	// PrepareSegment opens while writers persist, rotate, and reclaim.
	if err = e.ReserveReaders(2); err != nil {
		t.Fatal(err)
	}
	for _, g := range []uint64{1, 2} {
		if err = e.ReserveGroup(g, 1024); err != nil {
			t.Fatal(err)
		}
	}
	e.SetDataSyncForTesting(func(*os.File) error { return nil })

	var waveSeq atomic.Uint64
	nextWaveID := func() WaveID { return waveID(waveSeq.Add(1)) }

	// Seed 4 sealed segments across group 1 and group 2.
	var idx1, idx2 uint64
	for seg := 0; seg < 4; seg++ {
		entries1 := make([]Entry, 8)
		entries2 := make([]Entry, 8)
		for i := 0; i < 8; i++ {
			idx1++
			idx2++
			entries1[i] = Entry{Index: idx1, Term: 1, Data: []byte(fmt.Sprintf("g1-%04d", idx1))}
			entries2[i] = Entry{Index: idx2, Term: 1, Data: []byte(fmt.Sprintf("g2-%04d", idx2))}
		}
		if err := e.PersistWave(Wave{
			ID: nextWaveID(),
			Batches: []ReadyBatch{
				{GroupID: 1, Entries: entries1, Hard: &HardState{Term: 1, Commit: idx1}},
				{GroupID: 2, Entries: entries2, Hard: &HardState{Term: 1, Commit: idx2}},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if err := e.Rotate(nil); err != nil {
			t.Fatal(err)
		}
		if err := e.WaitSeal(); err != nil {
			t.Fatal(err)
		}
	}

	stop := make(chan struct{})
	errCh := make(chan error, 16)
	var wg sync.WaitGroup

	// 6 concurrent cold readers hitting sealed & active entries via LookupExact,
	// LookupExactLease, LookupAndRead, PrepareSegment, and Group.
	for r := 0; r < 6; r++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			buf := make([]byte, 128)
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				group := uint64(1 + (worker+i)%2)
				meta, ok := e.Metadata(group)
				if !ok || meta.LastIndex < meta.FirstIndex {
					continue
				}
				span := meta.LastIndex - meta.FirstIndex + 1
				target := meta.FirstIndex + uint64((worker*17+i)%int(span))
				want := fmt.Sprintf("g%d-%04d", group, target)

				switch i % 3 {
				case 0:
					loc, data, term, compacted, found, err := e.LookupAndRead(group, target, buf)
					if err != nil {
						if errors.Is(err, ErrBackpressure) || errors.Is(err, ErrBounds) {
							continue
						}
						errCh <- fmt.Errorf("LookupAndRead(%d,%d): %v", group, target, err)
						return
					}
					if compacted || !found || loc.Bytes == 0 {
						continue
					}
					if term != 1 || string(data) != want {
						errCh <- fmt.Errorf("LookupAndRead(%d,%d) = %q term=%d want %q", group, target, data, term, want)
						return
					}
				case 1:
					loc, term, compacted, found, lease, err := e.LookupExactLease(group, target)
					if err != nil {
						lease.Close()
						if errors.Is(err, ErrBackpressure) || errors.Is(err, ErrBounds) {
							continue
						}
						errCh <- fmt.Errorf("LookupExactLease(%d,%d): %v", group, target, err)
						return
					}
					if compacted || !found || loc.Bytes == 0 {
						lease.Close()
						continue
					}
					data, readErr := lease.Read(loc, buf)
					lease.Close()
					if readErr != nil || term != 1 || string(data) != want {
						errCh <- fmt.Errorf("lease.Read(%d,%d) = %q term=%d err=%v want %q", group, target, data, term, readErr, want)
						return
					}
				case 2:
					_, term, compacted, found, err := e.LookupExact(group, target)
					if err != nil {
						if errors.Is(err, ErrBackpressure) || errors.Is(err, ErrBounds) {
							continue
						}
						errCh <- fmt.Errorf("LookupExact(%d,%d): %v", group, target, err)
						return
					}
					if !compacted && found && term != 1 {
						errCh <- fmt.Errorf("LookupExact(%d,%d) term=%d want 1", group, target, term)
						return
					}
				}
			}
		}(r)
	}

	// Writer continuously appends, advances checkpoints, rotates, and triggers Reclaim.
	for round := 0; round < 6; round++ {
		for b := 0; b < 4; b++ {
			idx1++
			idx2++
			batch1 := ReadyBatch{
				GroupID: 1,
				Entries: []Entry{{Index: idx1, Term: 1, Data: []byte(fmt.Sprintf("g1-%04d", idx1))}},
				Hard:    &HardState{Term: 1, Commit: idx1},
			}
			batch2 := ReadyBatch{
				GroupID: 2,
				Entries: []Entry{{Index: idx2, Term: 1, Data: []byte(fmt.Sprintf("g2-%04d", idx2))}},
				Hard:    &HardState{Term: 1, Commit: idx2},
			}
			if b == 3 {
				cpID1 := [16]byte{1, byte(round + 1)}
				cpID2 := [16]byte{2, byte(round + 1)}
				batch1.Checkpoint = &Checkpoint{ID: cpID1, Index: idx1 - 4, Term: 1}
				batch2.Checkpoint = &Checkpoint{ID: cpID2, Index: idx2 - 4, Term: 1}
			}
			for {
				err := e.PersistWave(Wave{ID: nextWaveID(), Batches: []ReadyBatch{batch1, batch2}})
				if errors.Is(err, ErrBackpressure) {
					_ = e.WaitSeal()
					time.Sleep(time.Millisecond)
					continue
				}
				if err != nil {
					close(stop)
					wg.Wait()
					t.Fatalf("PersistWave round=%d b=%d: %v", round, b, err)
				}
				break
			}
		}
		for {
			if err := e.Rotate(nil); errors.Is(err, ErrBackpressure) {
				_ = e.WaitSeal()
				time.Sleep(time.Millisecond)
				continue
			} else if err != nil {
				close(stop)
				wg.Wait()
				t.Fatalf("Rotate round=%d: %v", round, err)
			}
			break
		}
		if err := e.WaitSeal(); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("WaitSeal round=%d: %v", round, err)
		}
		if err := e.ReclaimDeadPrefix(); err != nil && !errors.Is(err, ErrBounds) {
			close(stop)
			wg.Wait()
			t.Fatalf("ReclaimDeadPrefix round=%d: %v", round, err)
		}
	}

	close(stop)
	wg.Wait()
	close(errCh)
	for rErr := range errCh {
		t.Fatal(rErr)
	}
	if err := e.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := openTestEngine(dir)
	if err != nil {
		t.Fatalf("openTestEngine after concurrent reads+reclaim: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	if err := reopened.ReserveReaders(2); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 128)
	for g, last := range map[uint64]uint64{1: idx1, 2: idx2} {
		sum, ok := reopened.Summary(g)
		if !ok || sum.LastIndex != last {
			t.Fatalf("recovered Summary(%d) = %+v, %v; want LastIndex=%d", g, sum, ok, last)
		}
		_, data, term, compacted, found, err := reopened.LookupAndRead(g, last, buf)
		want := fmt.Sprintf("g%d-%04d", g, last)
		if err != nil || compacted || !found || term != 1 || string(data) != want {
			t.Fatalf("recovered LookupAndRead(%d,%d) = %q term=%d compacted=%v found=%v err=%v", g, last, data, term, compacted, found, err)
		}
	}
}
