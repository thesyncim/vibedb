package seglog

import (
	"errors"
	"path/filepath"
	"testing"
)

const restartReserveEvents = 4096

// fillActiveSegment appends single-group waves of perWave entries until the
// active segment holds at least events recovered events, returning the last
// appended index.
func fillActiveSegment(t *testing.T, e *Engine, next uint64, perWave int, events int) uint64 {
	t.Helper()
	for len(e.log.events) < events {
		batch := ReadyBatch{GroupID: 1, Entries: make([]Entry, perWave)}
		for i := range batch.Entries {
			batch.Entries[i] = Entry{Index: next + uint64(i), Term: 1, Data: []byte{byte(next + uint64(i))}}
		}
		if err := e.PersistWave(Wave{ID: waveID(next), Batches: []ReadyBatch{batch}}); err != nil {
			t.Fatalf("append %d: %v", next, err)
		}
		next += uint64(perWave)
	}
	return next - 1
}

func reopenReserved(t *testing.T, dir string) *Engine {
	t.Helper()
	e, err := openTestEngine(dir)
	if err != nil {
		t.Fatal(err)
	}
	reserveReopened(t, e)
	return e
}

func reserveReopened(t *testing.T, e *Engine) {
	t.Helper()
	if err := e.Reserve(1<<20, restartReserveEvents, 4096); err != nil {
		t.Fatal(err)
	}
	if err := e.ReserveReaders(2); err != nil {
		t.Fatal(err)
	}
	if err := e.ReserveGroup(1, restartReserveEvents); err != nil {
		t.Fatal(err)
	}
}

// A restart recovers the active segment's events by appending them, so the
// recovered slice's capacity follows append growth rather than the
// reservation. Reserve must still leave a spare event arena at least as large
// as the active one; otherwise the first rotation after the restart, which
// swaps the two, is rejected with ErrBounds for as long as the process lives
// and an append that needs a fresh segment can never be admitted.
func TestRestartWithLargeActiveSegmentCanRotate(t *testing.T) {
	dir := t.TempDir()
	e := newEngineAt(t, dir, 1)
	last := fillActiveSegment(t, e, 1, 100, restartReserveEvents-200)
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	e, err := openTestEngine(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if cap(e.log.events) <= restartReserveEvents {
		t.Fatalf("fixture precondition: recovered event capacity %d does not exceed the reservation %d", cap(e.log.events), restartReserveEvents)
	}
	reserveReopened(t, e)
	if err := e.Rotate(nil); err != nil {
		t.Fatalf("first rotation after restart: %v", err)
	}
	if err := e.WaitSeal(); err != nil {
		t.Fatal(err)
	}
	if err := e.PersistWave(Wave{ID: waveID(last + 1), Batches: []ReadyBatch{{GroupID: 1, Entries: []Entry{{Index: last + 1, Term: 1}}}}}); err != nil {
		t.Fatalf("append after rotation: %v", err)
	}
}

// Every recovered active-segment size up to the reservation, including each
// size at which append growth crosses it, leaves the reopened engine able to
// rotate, append, and recover every acknowledged entry.
func TestRestartRecoveredEventCountsKeepRotationAndEntries(t *testing.T) {
	if testing.Short() {
		t.Skip("enumerates recovered active-segment sizes")
	}
	for events := 256; events <= restartReserveEvents-64; events += 251 {
		dir := t.TempDir()
		e := newEngineAt(t, dir, 1)
		last := fillActiveSegment(t, e, 1, 37, events)
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
		e = reopenReserved(t, dir)
		if cap(e.log.events) != restartReserveEvents || cap(e.log.eventSpare) != restartReserveEvents {
			t.Fatalf("events=%d: event arenas active=%d spare=%d, want both %d", events, cap(e.log.events), cap(e.log.eventSpare), restartReserveEvents)
		}
		if err := e.Rotate(nil); err != nil {
			t.Fatalf("events=%d: rotation after restart: %v", events, err)
		}
		if err := e.WaitSeal(); err != nil {
			t.Fatal(err)
		}
		last++
		if err := e.PersistWave(Wave{ID: waveID(last), Batches: []ReadyBatch{{GroupID: 1, Entries: []Entry{{Index: last, Term: 1}}}}}); err != nil {
			t.Fatalf("events=%d: append after rotation: %v", events, err)
		}
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
		e = reopenReserved(t, dir)
		metadata, ok := e.Metadata(1)
		if !ok || metadata.FirstIndex != 1 || metadata.LastIndex != last {
			t.Fatalf("events=%d: recovered metadata=%+v ok=%v, want [1..%d]", events, metadata, ok, last)
		}
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// A segment filled to its last admissible event recovers no more events than
// live admission charged, so the exact-size reservation still accepts it.
func TestRestartBrimFullActiveSegmentReserves(t *testing.T) {
	dir := t.TempDir()
	e := newEngineAt(t, dir, 1)
	next := uint64(1)
	for _, perWave := range []int{100, 1} {
		for len(e.log.events)+perWave+2 <= cap(e.log.events) {
			next = fillActiveSegment(t, e, next, perWave, len(e.log.events)+1) + 1
		}
	}
	filled, segment := len(e.log.events), e.log.state.ActiveID
	if filled+3 <= restartReserveEvents {
		t.Fatalf("fixture precondition: active segment holds %d of %d events", filled, restartReserveEvents)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	e = reopenReserved(t, dir)
	defer e.Close()
	if e.log.state.ActiveID != segment || len(e.log.events) != filled {
		t.Fatalf("recovered segment=%d events=%d, want segment=%d events=%d", e.log.state.ActiveID, len(e.log.events), segment, filled)
	}
	wave := Wave{ID: waveID(next), Batches: []ReadyBatch{{GroupID: 1, Entries: []Entry{{Index: next, Term: 1}}}}}
	err := e.PersistWave(wave)
	if errors.Is(err, ErrBackpressure) {
		// The append rotated; it is admitted once the frozen segment seals.
		if err = e.WaitSeal(); err == nil {
			err = e.PersistWave(wave)
		}
	}
	if err != nil {
		t.Fatalf("append that needs a fresh segment: %v", err)
	}
	if e.log.state.ActiveID != segment+1 {
		t.Fatalf("append did not rotate: active=%d", e.log.state.ActiveID)
	}
}

// The first rotation after a restart with a full-size recovered active
// segment may itself be interrupted at any of its durability boundaries. The
// next open must accept the resulting state, rotate again, and keep every
// acknowledged entry.
func TestRestartRotationCrashPointsKeepEntries(t *testing.T) {
	phases := []RotationPhase{RotationNextPublished, RotationPendingMetadataPublished, RotationSealedSynced, RotationSealFileClosed, RotationSealedMetadataPublished}
	for _, phase := range phases {
		dir := t.TempDir()
		e := newEngineAt(t, dir, 1)
		last := fillActiveSegment(t, e, 1, 100, restartReserveEvents-200)
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
		e = reopenReserved(t, dir)
		capacity := e.log.state.SegmentCapacity
		image := filepath.Join(t.TempDir(), "crash")
		captured := false
		rotateErr := e.Rotate(func(got RotationPhase) error {
			if got == phase {
				cloneSeglogDir(t, dir, image, capacity)
				captured = true
			}
			return nil
		})
		if rotateErr == nil {
			rotateErr = e.WaitSeal()
		}
		if rotateErr != nil || !captured {
			t.Fatalf("phase %d: rotation=%v captured=%t", phase, rotateErr, captured)
		}
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
		dir = image
		e = reopenReserved(t, dir)
		// A seal interrupted after the pending publication leaves reserve
		// healing to the maintenance lane; rotation is backpressured, not
		// rejected, until it runs.
		rotateErr = e.Rotate(nil)
		for attempt := 0; attempt < 8 && errors.Is(rotateErr, ErrBackpressure); attempt++ {
			e.runMetadataMaintenance()
			rotateErr = e.Rotate(nil)
		}
		if rotateErr != nil {
			t.Fatalf("phase %d: rotation after recovery: %v", phase, rotateErr)
		}
		if err := e.WaitSeal(); err != nil {
			t.Fatal(err)
		}
		last++
		if err := e.PersistWave(Wave{ID: waveID(last), Batches: []ReadyBatch{{GroupID: 1, Entries: []Entry{{Index: last, Term: 1}}}}}); err != nil {
			t.Fatalf("phase %d: append after recovery: %v", phase, err)
		}
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
		e = reopenReserved(t, dir)
		metadata, ok := e.Metadata(1)
		if !ok || metadata.FirstIndex != 1 || metadata.LastIndex != last {
			t.Fatalf("phase %d: recovered metadata=%+v ok=%v, want [1..%d]", phase, metadata, ok, last)
		}
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
