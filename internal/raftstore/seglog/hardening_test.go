package seglog

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestActiveTailHeaderBitflipFailsClosedWhileEveryByteTruncationRecovers(t *testing.T) {
	source := t.TempDir()
	e, err := createTestEngine(source)
	if err != nil {
		t.Fatal(err)
	}
	if err = e.Reserve(4096, 32, 32); err != nil {
		t.Fatal(err)
	}
	if err = e.ReserveGroup(1, 32); err != nil {
		t.Fatal(err)
	}
	h1 := HardState{Term: 2, Vote: 1, Commit: 1}
	if err = e.PersistWave(Wave{
		ID:      waveID(1),
		Batches: []ReadyBatch{{GroupID: 1, Entries: []Entry{{Index: 1, Term: 2, Data: []byte("committed-wave-1")}}, Hard: &h1}},
	}); err != nil {
		t.Fatal(err)
	}
	wave1End := e.log.activeOffset
	h2 := HardState{Term: 2, Vote: 1, Commit: 2}
	if err = e.PersistWave(Wave{
		ID:      waveID(2),
		Batches: []ReadyBatch{{GroupID: 1, Entries: []Entry{{Index: 2, Term: 2, Data: bytes.Repeat([]byte("z"), 128)}}, Hard: &h2}},
	}); err != nil {
		t.Fatal(err)
	}
	activeID, capacity := e.log.state.ActiveFileID, e.log.state.SegmentCapacity
	wave2End := e.log.activeOffset
	if err = e.Close(); err != nil {
		t.Fatal(err)
	}

	wave2Len := int(wave2End - wave1End)

	// 1. Every single byte truncation offset inside trailing wave 2 must recover
	//    committed wave 1 cleanly and truncate the incomplete tail.
	cutParent := t.TempDir()
	for cut := 0; cut < wave2Len; cut++ {
		dir := filepath.Join(cutParent, "cut")
		cloneSeglogDir(t, source, dir, capacity)
		if err = os.Truncate(segmentPath(dir, activeID), int64(wave1End)+int64(cut)); err != nil {
			t.Fatal(err)
		}
		recovered, openErr := openTestEngineWithSync(dir, func(*os.File) error { return nil })
		if openErr != nil {
			t.Fatalf("truncation cut %d/%d failed: %v", cut, wave2Len, openErr)
		}
		meta, ok := recovered.Metadata(1)
		if !ok || recovered.Sequence() != 1 || recovered.log.activeOffset != wave1End ||
			meta.LastIndex != 1 || meta.Hard != h1 {
			_ = recovered.Close()
			t.Fatalf("cut %d/%d state mismatch: seq=%d off=%d/%d meta=%+v",
				cut, wave2Len, recovered.Sequence(), recovered.log.activeOffset, wave1End, meta)
		}
		if err = recovered.Close(); err != nil {
			t.Fatal(err)
		}
		if err = os.RemoveAll(dir); err != nil {
			t.Fatal(err)
		}
	}

	// 2. Flipping ANY byte in the 40-byte header, 32-byte digest, or payload of
	//    a complete committed tail wave must FAIL CLOSED with ErrCorrupt (never
	//    silently dropping wave 2).
	for _, bitOff := range []int{0, 3, 4, 6, 8, 15, 16, 31, 32, 35, 36, 39, 40, 71, 72, wave2Len - 1} {
		dir := filepath.Join(t.TempDir(), "flip")
		cloneSeglogDir(t, source, dir, capacity)
		path := segmentPath(dir, activeID)
		raw, readErr := os.ReadFile(path)
		if readErr != nil {
			t.Fatal(readErr)
		}
		raw[wave1End+uint64(bitOff)] ^= 0x01
		if writeErr := os.WriteFile(path, raw, 0o600); writeErr != nil {
			t.Fatal(writeErr)
		}
		opened, openErr := openTestEngineWithSync(dir, func(*os.File) error { return nil })
		if opened != nil {
			_ = opened.Close()
		}
		if !errors.Is(openErr, ErrCorrupt) {
			t.Fatalf("tail wave bitflip at offset %d/%d: err=%v, want ErrCorrupt", bitOff, wave2Len, openErr)
		}
	}
}

func TestStartupSweepsOrphanTempsReservesAndCheckpointsPreservingForeignFiles(t *testing.T) {
	dir := t.TempDir()
	e := newEngineAt(t, dir, 1)
	h := HardState{Term: 2, Vote: 1, Commit: 1}
	if err := e.PersistWave(Wave{
		ID:      waveID(1),
		Batches: []ReadyBatch{{GroupID: 1, Entries: []Entry{{Index: 1, Term: 2, Data: []byte("durable")}}, Hard: &h}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := e.Rotate(nil); err != nil {
		t.Fatal(err)
	}
	if err := e.WaitSeal(); err != nil {
		t.Fatal(err)
	}
	capacity := e.log.state.SegmentCapacity
	logID := e.log.state.LogID
	slot := e.log.metadata.slot
	segments := append([]SegmentMeta(nil), e.log.state.Segments...)
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	// Plant crashed artifacts owned by this exact LogID/authKey:
	// 1) .META.tmp
	metaTmp := filepath.Join(dir, ".META.tmp")
	if err := os.WriteFile(metaTmp, []byte("partial-meta"), 0o600); err != nil {
		t.Fatal(err)
	}
	// 2) .catalog-checkpoint-<hex>.dat.tmp
	cpTmpID := fileID{0xaa, 0xbb, 0x01}
	cpTmp := filepath.Join(dir, "."+checkpointFileName(cpTmpID)+".tmp")
	if err := os.WriteFile(cpTmp, []byte("partial-checkpoint"), 0o600); err != nil {
		t.Fatal(err)
	}
	// 3) Unreferenced authenticated catalog-checkpoint-<hex>.dat
	orphanCPID := fileID{0xaa, 0xbb, 0x02}
	if _, err := writeCatalogCheckpoint(dir, catalogCheckpoint{
		ID:          orphanCPID,
		LogID:       logID,
		Generation:  slot.Generation,
		Tail:        slot.CatalogTail,
		CatalogHash: slot.CatalogHash,
		Segments:    segments,
	}, testAuthKey); err != nil {
		t.Fatal(err)
	}
	orphanCP := filepath.Join(dir, checkpointFileName(orphanCPID))
	// 4) Unpublished authenticated reserve segment-<hex>.dat (crashed before META publish)
	resFile, resDesc, err := prepareReserve(dir, capacity, logID, testAuthKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := resFile.Close(); err != nil {
		t.Fatal(err)
	}
	orphanReserve := segmentPath(dir, resDesc.FileID)

	// Plant foreign / wrong-LogID files that startup sweep MUST NOT touch:
	foreignNote := filepath.Join(dir, "operator-note.txt")
	if err := os.WriteFile(foreignNote, []byte("keep-me"), 0o600); err != nil {
		t.Fatal(err)
	}
	foreignSegID := fileID{0xee, 0xee, 0x01}
	foreignSeg := segmentPath(dir, foreignSegID)
	if err := os.WriteFile(foreignSeg, bytes.Repeat([]byte("X"), segmentHeaderBytes), 0o600); err != nil {
		t.Fatal(err)
	}
	foreignCPID := fileID{0xee, 0xee, 0x02}
	foreignCP := filepath.Join(dir, checkpointFileName(foreignCPID))
	if err := os.WriteFile(foreignCP, []byte("unauthenticated-foreign-cp"), 0o600); err != nil {
		t.Fatal(err)
	}

	reopened, err := openTestEngine(dir)
	if err != nil {
		t.Fatalf("openTestEngine with orphans: %v", err)
	}
	defer reopened.Close()

	for _, swept := range []string{metaTmp, cpTmp, orphanCP, orphanReserve} {
		if _, statErr := os.Stat(swept); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("orphan %s survived OpenEngineAuthenticated: %v", filepath.Base(swept), statErr)
		}
	}
	for _, kept := range []string{foreignNote, foreignSeg, foreignCP} {
		if _, statErr := os.Stat(kept); statErr != nil {
			t.Fatalf("foreign file %s was removed by startup sweep: %v", filepath.Base(kept), statErr)
		}
	}
	meta, ok := reopened.Metadata(1)
	if !ok || meta.Hard != h || meta.LastIndex != 1 {
		t.Fatalf("recovered state mismatch after orphan sweep: ok=%v meta=%+v", ok, meta)
	}
}

func TestHardStateMonotonicityAcrossRotationsCheckpointsAndRestarts(t *testing.T) {
	oldMin, oldMax := reclaimMinSegments, reclaimMaxSegments
	reclaimMinSegments, reclaimMaxSegments = 2, 4
	t.Cleanup(func() { reclaimMinSegments, reclaimMaxSegments = oldMin, oldMax })

	dir := t.TempDir()
	e := newEngineAt(t, dir, 1)

	h1 := HardState{Term: 3, Vote: 2, Commit: 1}
	if err := e.PersistWave(Wave{
		ID:      waveID(1),
		Batches: []ReadyBatch{{GroupID: 1, Entries: []Entry{{Index: 1, Term: 3, Data: []byte("e1")}}, Hard: &h1}},
	}); err != nil {
		t.Fatal(err)
	}
	// Reject term regression, vote change in same term, and commit regression.
	for name, bad := range map[string]HardState{
		"term-regression":   {Term: 2, Vote: 2, Commit: 1},
		"vote-change":       {Term: 3, Vote: 9, Commit: 1},
		"vote-cleared":      {Term: 3, Vote: 0, Commit: 1},
		"commit-regression": {Term: 3, Vote: 2, Commit: 0},
	} {
		h := bad
		if err := e.PersistWave(Wave{ID: waveID(100), Batches: []ReadyBatch{{GroupID: 1, Hard: &h}}}); !errors.Is(err, ErrRaftState) {
			t.Fatalf("%s accepted: %v", name, err)
		}
	}

	if err := e.Rotate(nil); err != nil {
		t.Fatal(err)
	}
	if err := e.WaitSeal(); err != nil {
		t.Fatal(err)
	}

	// Advance term, vote, and commit, rotate again, checkpoint, and reclaim.
	h2 := HardState{Term: 5, Vote: 4, Commit: 2}
	if err := e.PersistWave(Wave{
		ID:      waveID(2),
		Batches: []ReadyBatch{{GroupID: 1, Entries: []Entry{{Index: 2, Term: 5, Data: []byte("e2")}}, Hard: &h2}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := e.Rotate(nil); err != nil {
		t.Fatal(err)
	}
	if err := e.WaitSeal(); err != nil {
		t.Fatal(err)
	}
	cp := Checkpoint{ID: [16]byte{0x55}, Index: 2, Term: 5}
	if err := e.PersistWave(Wave{
		ID:      waveID(3),
		Batches: []ReadyBatch{{GroupID: 1, Checkpoint: &cp, Hard: &h2}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := e.Rotate(nil); err != nil {
		t.Fatal(err)
	}
	if err := e.WaitSeal(); err != nil {
		t.Fatal(err)
	}
	if err := e.ReclaimDeadPrefix(); err != nil {
		t.Fatalf("ReclaimDeadPrefix: %v", err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := openTestEngine(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if err = reopened.Reserve(4096, 64, 64); err != nil {
		t.Fatal(err)
	}
	if err = reopened.ReserveGroup(1, 64); err != nil {
		t.Fatal(err)
	}
	meta, ok := reopened.Metadata(1)
	if !ok || meta.Hard != h2 || meta.Checkpoint != cp {
		t.Fatalf("recovered hardstate/checkpoint mismatch: ok=%v meta=%+v", ok, meta)
	}
	// Regressions must remain rejected even after reclamation + restart.
	stale := HardState{Term: 4, Vote: 1, Commit: 2}
	if err = reopened.PersistWave(Wave{ID: waveID(4), Batches: []ReadyBatch{{GroupID: 1, Hard: &stale}}}); !errors.Is(err, ErrRaftState) {
		t.Fatalf("term regression accepted after restart: %v", err)
	}
	changedVote := HardState{Term: 5, Vote: 7, Commit: 2}
	if err = reopened.PersistWave(Wave{ID: waveID(5), Batches: []ReadyBatch{{GroupID: 1, Hard: &changedVote}}}); !errors.Is(err, ErrRaftState) {
		t.Fatalf("vote change in same term accepted after restart: %v", err)
	}
}

func TestSealedRunsSliceShrinksAfterCompaction(t *testing.T) {
	dir := t.TempDir()
	e, err := createTestEngine(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	e.syncData = func(*os.File) error { return nil }
	if err = e.Reserve(4096, 64, 64); err != nil {
		t.Fatal(err)
	}
	if err = e.ReserveGroup(1, 64); err != nil {
		t.Fatal(err)
	}

	// Simulate a lagging group accumulating >80 sealed runs in memory.
	e.metaMu.Lock()
	g := e.groups[1]
	if g == nil {
		g = &engineGroup{owner: e, id: 1, entryLimit: 64}
		e.groups[1] = g
	}
	for i := uint64(1); i <= 128; i++ {
		g.addSealedRun(sealedRunRef{SegmentID: i, GroupID: 1, First: i, Last: i})
	}
	g.lastIndex, g.lastTerm = 128, 1
	peakCap := cap(g.sealed)
	if peakCap < 128 {
		e.metaMu.Unlock()
		t.Fatalf("expected peak cap >= 128, got %d", peakCap)
	}
	// Partial compaction down to 8 runs must shrink backing capacity.
	g.clipSealedThrough(120)
	partialLen, partialCap := len(g.sealed), cap(g.sealed)
	// Full compaction down to 0 runs must release the backing array.
	g.clipSealedThrough(128)
	finalLen, finalCap := len(g.sealed), cap(g.sealed)
	e.metaMu.Unlock()

	if partialLen != 8 || partialCap >= peakCap {
		t.Fatalf("partial compaction did not shrink sealed runs: len=%d cap=%d peak=%d", partialLen, partialCap, peakCap)
	}
	if finalLen != 0 || finalCap != 0 {
		t.Fatalf("full compaction did not release sealed runs backing array: len=%d cap=%d", finalLen, finalCap)
	}
}

func TestConcurrentReclaimMaintenancePersistAndRotateRace(t *testing.T) {
	oldMin, oldMax := reclaimMinSegments, reclaimMaxSegments
	reclaimMinSegments, reclaimMaxSegments = 2, 4
	t.Cleanup(func() { reclaimMinSegments, reclaimMaxSegments = oldMin, oldMax })

	dir := t.TempDir()
	e := newEngineAt(t, dir, 1)
	e.syncData = func(*os.File) error { return nil }

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_ = e.StartReclaimDeadPrefix()
			}
		}
	}()

	var seq uint64
	const totalRounds = 12
	for round := uint64(1); round <= totalRounds; round++ {
		seq++
		hs := HardState{Term: 1, Vote: 1, Commit: round}
		batch := ReadyBatch{
			GroupID: 1,
			Entries: []Entry{{Index: round, Term: 1, Data: []byte("race-entry")}},
			Hard:    &hs,
		}
		if round > 1 {
			cp := Checkpoint{ID: [16]byte{byte(round)}, Index: round - 1, Term: 1}
			batch.Checkpoint = &cp
		}
		for {
			err := e.PersistWave(Wave{ID: waveID(seq), Batches: []ReadyBatch{batch}})
			if errors.Is(err, ErrBackpressure) {
				if waitErr := e.WaitSeal(); waitErr != nil {
					close(stop)
					wg.Wait()
					_ = e.Close()
					t.Fatalf("WaitSeal: %v", waitErr)
				}
				continue
			}
			if err != nil {
				close(stop)
				wg.Wait()
				_ = e.Close()
				t.Fatalf("PersistWave round %d: %v", round, err)
			}
			break
		}
		for {
			err := e.Rotate(nil)
			if errors.Is(err, ErrBackpressure) || errors.Is(err, ErrBounds) {
				_ = e.WaitSeal()
				e.runMetadataMaintenance()
				continue
			}
			if err != nil {
				close(stop)
				wg.Wait()
				_ = e.Close()
				t.Fatalf("Rotate round %d: %v", round, err)
			}
			if err := e.WaitSeal(); err != nil {
				close(stop)
				wg.Wait()
				_ = e.Close()
				t.Fatalf("WaitSeal after rotate round %d: %v", round, err)
			}
			break
		}
	}

	close(stop)
	wg.Wait()
	// The goroutine may not have had a turn while segments were dead. If it
	// did, too few are left, or its cleanup still runs and Close waits for it.
	if err := e.ReclaimDeadPrefix(); err != nil &&
		!errors.Is(err, errBoundsReclaimThreshold) && !errors.Is(err, errBoundsReclaimBusy) {
		t.Fatalf("ReclaimDeadPrefix: %v", err)
	}
	if err := e.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := openTestEngine(dir)
	if err != nil {
		t.Fatalf("openTestEngine after concurrent reclaim/maintenance stress: %v", err)
	}
	defer reopened.Close()
	meta, ok := reopened.Metadata(1)
	if !ok || meta.LastIndex != totalRounds || meta.Hard.Commit != totalRounds {
		t.Fatalf("recovered metadata mismatch: ok=%v meta=%+v", ok, meta)
	}
	if reopened.log.state.AnchorID == 0 {
		t.Fatalf("expected live prefix reclamation to advance AnchorID, got 0")
	}
}

func TestReclaimQueueClearPublishFailurePoisonsEngine(t *testing.T) {
	oldHook, oldMin, oldMax := reclaimPublishHook, reclaimMinSegments, reclaimMaxSegments
	reclaimMinSegments, reclaimMaxSegments = 2, 4
	t.Cleanup(func() { reclaimPublishHook, reclaimMinSegments, reclaimMaxSegments = oldHook, oldMin, oldMax })

	dir := t.TempDir()
	e, _, _ := newReclaimableEngine(t, dir)
	defer e.Close()

	var once sync.Once
	reclaimPublishHook = func(phase reclaimPublishPhase) error {
		if phase == reclaimQueueClearFirst {
			once.Do(func() {
				e.metaMu.Lock()
				_ = e.log.metadata.file.Close()
				e.metaMu.Unlock()
			})
		}
		return nil
	}

	err := e.ReclaimDeadPrefix()
	if err == nil {
		t.Fatal("expected ReclaimDeadPrefix to fail when metadata clearB write fails")
	}
	if !errors.Is(e.FatalError(), ErrPoisoned) {
		t.Fatalf("FatalError()=%v, want ErrPoisoned after ambiguous clearB publish failure", e.FatalError())
	}
	if perr := e.PersistWave(Wave{ID: waveID(99), Batches: []ReadyBatch{{GroupID: 1, Entries: []Entry{{Index: 3, Term: 1}}}}}); !errors.Is(perr, ErrPoisoned) {
		t.Fatalf("PersistWave after poisoned clearB=%v, want ErrPoisoned", perr)
	}
}

func TestResumeReclaimRuntimePublishFailurePoisonsEngine(t *testing.T) {
	oldHook, oldMin, oldMax := reclaimPublishHook, reclaimMinSegments, reclaimMaxSegments
	reclaimMinSegments, reclaimMaxSegments = 2, 4
	t.Cleanup(func() { reclaimPublishHook, reclaimMinSegments, reclaimMaxSegments = oldHook, oldMin, oldMax })

	dir := t.TempDir()
	e, _, _ := newReclaimableEngine(t, dir)
	defer e.Close()

	stopAtPrepared := errors.New("stop at prepared")
	reclaimPublishHook = func(phase reclaimPublishPhase) error {
		if phase == reclaimPreparedPublished {
			return stopAtPrepared
		}
		if phase == reclaimCheckpointBPublished {
			e.metaMu.Lock()
			_ = e.log.metadata.file.Close()
			e.metaMu.Unlock()
		}
		return nil
	}

	if err := e.ReclaimDeadPrefix(); !errors.Is(err, stopAtPrepared) {
		t.Fatalf("first ReclaimDeadPrefix=%v, want %v", err, stopAtPrepared)
	}
	if e.FatalError() != nil {
		t.Fatalf("unexpected poison after hook stop: %v", e.FatalError())
	}

	err := e.ReclaimDeadPrefix()
	if err == nil {
		t.Fatal("expected runtime resumeReclaim to fail when metadata publish fails")
	}
	if !errors.Is(e.FatalError(), ErrPoisoned) {
		t.Fatalf("FatalError()=%v, want ErrPoisoned after ambiguous resumeReclaim publish failure", e.FatalError())
	}
}

func TestCheckpointRetirementPublishFailurePoisonsEngine(t *testing.T) {
	t.Run("removeTicket", func(t *testing.T) {
		dir := t.TempDir()
		e, _, _ := newReclaimableEngine(t, dir)
		defer e.Close()

		ticket := []retiredCheckpointDescriptor{{ID: fileID{0xde, 0xad, 0xbe, 0xef}, Hash: [32]byte{0x01}}}
		e.metaMu.Lock()
		e.log.metadata.slot.RetiredCheckpointCount = 1
		e.log.metadata.slot.RetiredCheckpoints[0] = ticket[0]
		_ = e.log.metadata.file.Close()
		e.metaMu.Unlock()

		if err := e.removeCheckpointRetirementTicket(ticket); err == nil {
			t.Fatal("expected removeCheckpointRetirementTicket to fail on closed metadata file")
		}
		if !errors.Is(e.FatalError(), ErrPoisoned) {
			t.Fatalf("FatalError()=%v, want ErrPoisoned after ambiguous removeCheckpointRetirementTicket clearA publish failure", e.FatalError())
		}
	})

	t.Run("finishHealingClone", func(t *testing.T) {
		dir := t.TempDir()
		e, _, _ := newReclaimableEngine(t, dir)
		defer e.Close()

		ticket := retiredCheckpointDescriptor{ID: fileID{0xde, 0xad, 0xbe, 0xf0}, Hash: [32]byte{0x02}}
		e.metaMu.Lock()
		other := e.log.metadata.slotIndex ^ 1
		e.log.metadata.slot.RetiredCheckpointCount = 1
		e.log.metadata.slot.RetiredCheckpoints[0] = ticket
		e.log.metadata.bankHealthy[other] = false
		e.log.metadata.bankUsable[other] = false
		_ = e.log.metadata.file.Close()
		e.metaMu.Unlock()

		if err := e.finishCheckpointRetirements(); err == nil {
			t.Fatal("expected finishCheckpointRetirements to fail on closed metadata file")
		}
		if !errors.Is(e.FatalError(), ErrPoisoned) {
			t.Fatalf("FatalError()=%v, want ErrPoisoned after ambiguous finishCheckpointRetirements publish failure", e.FatalError())
		}
	})
}
