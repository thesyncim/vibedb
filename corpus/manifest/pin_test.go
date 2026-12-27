package manifest

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
)

func TestPinningIdempotentReleaseAndGCRetention(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	m := mustOpen(t, dir)
	defer func() { _ = m.Close() }()

	if _, err := m.CollectGarbage(-1); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("CollectGarbage(-1) = %v, want ErrInvalidConfig", err)
	}

	base1 := stageBase(t, dir, "base-1", "base-1.bin", []byte("base-one-data"))
	base3 := stageBase(t, dir, "base-3", "base-3.bin", []byte("base-three-compacted-data"))
	scShared := stageSidecar(t, dir, "shared", "sidecars/shared.vrec", "VREC0001", []byte("shared-sidecar-bytes"))
	scOld := stageSidecar(t, dir, "old", "sidecars/old.vrec", "VREC0001", []byte("old-sidecar-bytes"))

	d1 := stageDelta(t, dir, "d1", "deltas/d1.bin", "s1", 1, 10, []byte("delta-1"))
	d2 := stageDelta(t, dir, "d2", "deltas/d2.bin", "s1", 11, 20, []byte("delta-2-bytes"))
	d3 := stageDelta(t, dir, "d3", "deltas/d3.bin", "s1", 21, 30, []byte("delta-3-bytes"))
	d4 := stageDelta(t, dir, "d4", "deltas/d4.bin", "s1", 31, 40, []byte("delta-4"))
	d5 := stageDelta(t, dir, "d5", "deltas/d5.bin", "s1", 41, 50, []byte("delta-5"))

	sh1 := stageBase(t, dir, "sh1", "shadow-1.roar", []byte("sh1"))
	sh2 := stageBase(t, dir, "sh2", "shadow-2.roar", []byte("sh22"))
	sh3 := stageBase(t, dir, "sh3", "shadow-3.roar", []byte("sh333"))
	sh4 := stageBase(t, dir, "sh4", "shadow-4.roar", []byte("sh4444"))
	sh5 := stageBase(t, dir, "sh5", "shadow-5.roar", []byte("sh55555"))

	stageFile(t, dir, "staged-future.bin", []byte("do not delete staged file"))

	manifests := []GenerationManifest{
		{Gen: 1, Base: base1, Deltas: []DeltaRef{d1}, Sidecars: []SidecarRef{scShared, scOld}, ShadowBitmap: &sh1},
		{Gen: 2, Base: base1, Deltas: []DeltaRef{d2}, Sidecars: []SidecarRef{scShared}, ShadowBitmap: &sh2},
		{Gen: 3, Base: base3, Deltas: []DeltaRef{d3}, Sidecars: []SidecarRef{scShared}, ShadowBitmap: &sh3},
		{Gen: 4, Base: base3, Deltas: []DeltaRef{d4}, Sidecars: []SidecarRef{scShared}, ShadowBitmap: &sh4},
		{Gen: 5, Base: base3, Deltas: []DeltaRef{d5}, Sidecars: []SidecarRef{scShared}, ShadowBitmap: &sh5},
	}
	for _, gm := range manifests {
		if _, err := m.Publish(gm); err != nil {
			t.Fatalf("Publish(%d): %v", gm.Gen, err)
		}
	}

	pin1a, err := m.Pin(1)
	if err != nil {
		t.Fatalf("Pin(1) a: %v", err)
	}
	pin1b, err := m.Pin(1)
	if err != nil {
		t.Fatalf("Pin(1) b: %v", err)
	}
	if m.ActivePins(1) != 2 || m.Stats().TotalActivePins != 2 {
		t.Fatalf("ActivePins(1)=%d total=%d, want 2/2", m.ActivePins(1), m.Stats().TotalActivePins)
	}
	var relWG sync.WaitGroup
	for range 8 {
		relWG.Add(1)
		go func() {
			defer relWG.Done()
			pin1b.Release()
		}()
	}
	relWG.Wait()
	if m.ActivePins(1) != 1 || m.Stats().TotalActivePins != 1 {
		t.Fatalf("after idempotent multi-Release: ActivePins(1)=%d total=%d, want 1/1",
			m.ActivePins(1), m.Stats().TotalActivePins)
	}

	rep, err := m.CollectGarbage(2)
	if err != nil {
		t.Fatalf("CollectGarbage(2): %v", err)
	}
	if !slices.Equal(rep.RemovedGenerations, []uint64{2, 3}) {
		t.Fatalf("RemovedGenerations = %v, want [2 3]", rep.RemovedGenerations)
	}
	if !slices.Equal(rep.SkippedPinned, []uint64{1}) {
		t.Fatalf("SkippedPinned = %v, want [1]", rep.SkippedPinned)
	}
	if !slices.Equal(rep.RetainedGenerations, []uint64{1, 4, 5}) {
		t.Fatalf("RetainedGenerations = %v, want [1 4 5]", rep.RetainedGenerations)
	}
	wantRemoved := []string{"deltas/d2.bin", "deltas/d3.bin", "shadow-2.roar", "shadow-3.roar"}
	if !slices.Equal(rep.RemovedArtifacts, wantRemoved) {
		t.Fatalf("RemovedArtifacts = %v, want %v", rep.RemovedArtifacts, wantRemoved)
	}
	wantReclaimed := d2.SizeBytes + d3.SizeBytes + sh2.SizeBytes + sh3.SizeBytes
	if rep.ReclaimedBytes != wantReclaimed {
		t.Fatalf("ReclaimedBytes = %d, want %d", rep.ReclaimedBytes, wantReclaimed)
	}

	for _, mustExist := range []string{
		"base-1.bin", "deltas/d1.bin", "sidecars/shared.vrec", "sidecars/old.vrec",
		"shadow-1.roar", "base-3.bin", "deltas/d4.bin", "deltas/d5.bin",
		"staged-future.bin", ManifestFilename(1), ManifestFilename(4), ManifestFilename(5),
	} {
		if _, err := os.Stat(filepath.Join(dir, filepath.FromSlash(mustExist))); err != nil {
			t.Fatalf("expected %q to survive GC: %v", mustExist, err)
		}
	}
	for _, mustBeGone := range []string{
		ManifestFilename(2), ManifestFilename(3),
		"deltas/d2.bin", "deltas/d3.bin", "shadow-2.roar", "shadow-3.roar",
	} {
		if _, err := os.Stat(filepath.Join(dir, filepath.FromSlash(mustBeGone))); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected %q to be removed by GC, stat err = %v", mustBeGone, err)
		}
	}

	if _, err := m.Pin(2); !errors.Is(err, ErrGenerationNotFound) {
		t.Fatalf("Pin(2) after GC = %v, want ErrGenerationNotFound", err)
	}
	f, err := pin1a.OpenArtifact("base-1.bin")
	if err != nil {
		t.Fatalf("pin1a.OpenArtifact(base-1.bin): %v", err)
	}
	got, _ := io.ReadAll(f)
	_ = f.Close()
	if string(got) != "base-one-data" {
		t.Fatalf("pinned base-1 content = %q", string(got))
	}

	pin1a.Release()
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	m2 := mustOpen(t, dir)
	defer func() { _ = m2.Close() }()
	gens, err := m2.ListGenerations()
	if err != nil || !slices.Equal(gens, []uint64{1, 4, 5}) {
		t.Fatalf("reopened sparse generations = (%v, %v), want [1 4 5]", gens, err)
	}

	rep2, err := m2.CollectGarbage(0)
	if err != nil {
		t.Fatalf("CollectGarbage(0): %v", err)
	}
	if !slices.Equal(rep2.RemovedGenerations, []uint64{1, 4}) {
		t.Fatalf("rep2 RemovedGenerations = %v, want [1 4]", rep2.RemovedGenerations)
	}
	if !slices.Equal(rep2.RetainedGenerations, []uint64{5}) {
		t.Fatalf("rep2 RetainedGenerations = %v, want [5]", rep2.RetainedGenerations)
	}
	wantRemoved2 := []string{"base-1.bin", "deltas/d1.bin", "deltas/d4.bin", "shadow-1.roar", "shadow-4.roar", "sidecars/old.vrec"}
	if !slices.Equal(rep2.RemovedArtifacts, wantRemoved2) {
		t.Fatalf("rep2 RemovedArtifacts = %v, want %v", rep2.RemovedArtifacts, wantRemoved2)
	}
	if err := m2.Verify(5); err != nil {
		t.Fatalf("Verify(5) after GC(0): %v", err)
	}
}

func TestCloseRefusesActivePinsUntilReleased(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	m := mustOpen(t, dir)
	b1 := stageBase(t, dir, "b1", "b1.bin", []byte("pinned-data"))
	if _, err := m.Publish(GenerationManifest{Gen: 1, Base: b1}); err != nil {
		t.Fatal(err)
	}
	pin, err := m.PinLatest()
	if err != nil {
		t.Fatal(err)
	}

	// Close MUST refuse while active pins remain, preserving exclusive lock.
	if err := m.Close(); !errors.Is(err, ErrPinsActive) {
		t.Fatalf("Close with active pin = %v, want ErrPinsActive", err)
	}
	if _, err := Open(dir); !errors.Is(err, ErrDirectoryLocked) {
		t.Fatalf("Open while active pin prevents Close = %v, want ErrDirectoryLocked", err)
	}
	// Active pin remains completely usable.
	f, err := pin.OpenArtifact("b1.bin")
	if err != nil {
		t.Fatalf("OpenArtifact while pin active: %v", err)
	}
	_ = f.Close()

	// Once released, Close succeeds cleanly and repeat Release remains idempotent.
	pin.Release()
	if err := m.Close(); err != nil {
		t.Fatalf("Close after Release: %v", err)
	}
	pin.Release()
	if m.Stats().TotalActivePins != 0 {
		t.Fatalf("TotalActivePins = %d, want 0", m.Stats().TotalActivePins)
	}
}

func TestVerifyDoesNotStallConcurrentPinAndPublish(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	m := mustOpen(t, dir)
	defer func() { _ = m.Close() }()

	// Stage a 1 MiB artifact so Verify performs non-trivial SHA-256 work.
	big := make([]byte, 1<<20)
	for i := range big {
		big[i] = byte(i * 31)
	}
	b1 := stageBase(t, dir, "b1", "b1.bin", big)
	if _, err := m.Publish(GenerationManifest{Gen: 1, Base: b1}); err != nil {
		t.Fatal(err)
	}

	var (
		wg       sync.WaitGroup
		errCount atomic.Int64
		firstErr atomic.Value
	)
	recordErr := func(err error) {
		if errCount.Add(1) == 1 {
			firstErr.Store(err)
		}
	}

	// Continuous Verify(1) + concurrent PinLatest + concurrent Publish(2..6).
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 10 {
				if err := m.Verify(1); err != nil && !errors.Is(err, ErrGenerationNotFound) {
					recordErr(fmt.Errorf("Verify(1): %w", err))
					return
				}
			}
		}()
	}
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				pin, err := m.PinLatest()
				if err != nil {
					recordErr(fmt.Errorf("PinLatest: %w", err))
					return
				}
				pin.Release()
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for gen := uint64(2); gen <= 6; gen++ {
			rel := fmt.Sprintf("deltas/d-%d.bin", gen)
			if _, _, err := stageFileErr(dir, rel, []byte(fmt.Sprintf("delta-%d", gen))); err != nil {
				recordErr(err)
				return
			}
			d, err := NewDeltaRef(dir, fmt.Sprintf("d-%d", gen), rel, "s1", gen, gen)
			if err != nil {
				recordErr(err)
				return
			}
			if _, err := m.Publish(GenerationManifest{Gen: gen, Base: b1, Deltas: []DeltaRef{d}}); err != nil {
				recordErr(err)
				return
			}
		}
	}()

	wg.Wait()
	if errCount.Load() > 0 {
		t.Fatalf("concurrent Verify/Pin/Publish error: %v", firstErr.Load())
	}
}

func TestHashFileHelper(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	wantSHA, wantSize := stageFile(t, dir, "sample.dat", []byte("hello hash helper"))
	gotSHA, gotSize, err := HashFile(filepath.Join(dir, "sample.dat"))
	if err != nil {
		t.Fatalf("HashFile: %v", err)
	}
	if gotSHA != wantSHA || gotSize != wantSize {
		t.Fatalf("HashFile = (%s, %d), want (%s, %d)", gotSHA, gotSize, wantSHA, wantSize)
	}
	if _, _, err := HashFile(""); !errors.Is(err, ErrUnsafePath) {
		t.Fatalf("HashFile empty = %v, want ErrUnsafePath", err)
	}
}

func TestConcurrentPublishPinGCStress(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	m := mustOpen(t, dir)
	defer func() { _ = m.Close() }()

	const totalGens = 24
	sharedSC := stageSidecar(t, dir, "shared", "sidecars/shared.vrec", "VREC0001", []byte("shared-stress-sidecar"))
	base1 := stageBase(t, dir, "base-1", "base-1.bin", []byte("initial-base-payload"))
	if _, err := m.Publish(GenerationManifest{
		Gen:      1,
		Base:     base1,
		Sidecars: []SidecarRef{sharedSC},
		LexStats: LexStats{DocCount: 1, TotalTokens: 10, AvgDocLen: 10, VocabSize: 5},
	}); err != nil {
		t.Fatalf("Publish(1): %v", err)
	}

	var (
		donePublishing atomic.Bool
		errCount       atomic.Int64
		firstErr       atomic.Value
		wg             sync.WaitGroup
	)
	recordErr := func(err error) {
		if errCount.Add(1) == 1 {
			firstErr.Store(err)
		}
	}

	// Publisher goroutine: never calls t.Fatalf; reports all errors via recordErr.
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer donePublishing.Store(true)
		curBase := base1
		for gen := uint64(2); gen <= totalGens; gen++ {
			if gen%6 == 0 {
				bPath := fmt.Sprintf("base-%d.bin", gen)
				if _, _, err := stageFileErr(dir, bPath, []byte(fmt.Sprintf("compacted-base-gen-%d", gen))); err != nil {
					recordErr(err)
					return
				}
				var err error
				curBase, err = NewArtifactRef(dir, fmt.Sprintf("base-%d", gen), bPath)
				if err != nil {
					recordErr(err)
					return
				}
			}
			dPath := fmt.Sprintf("deltas/d-%d.bin", gen)
			if _, _, err := stageFileErr(dir, dPath, []byte(fmt.Sprintf("delta-payload-%d", gen))); err != nil {
				recordErr(err)
				return
			}
			d, err := NewDeltaRef(dir, fmt.Sprintf("d-%d", gen), dPath, "feed-a", gen, gen)
			if err != nil {
				recordErr(err)
				return
			}
			shPath := fmt.Sprintf("shadow-%d.roar", gen)
			if _, _, err := stageFileErr(dir, shPath, []byte(fmt.Sprintf("shadow-payload-%d", gen))); err != nil {
				recordErr(err)
				return
			}
			sh, err := NewArtifactRef(dir, fmt.Sprintf("sh-%d", gen), shPath)
			if err != nil {
				recordErr(err)
				return
			}

			if _, err := m.Publish(GenerationManifest{
				Gen:          gen,
				Base:         curBase,
				Deltas:       []DeltaRef{d},
				Sidecars:     []SidecarRef{sharedSC},
				ShadowBitmap: &sh,
				LexStats: LexStats{
					DocCount:    gen * 100,
					TotalTokens: gen * 1000,
					AvgDocLen:   10,
					VocabSize:   gen * 25,
				},
				Freshness: map[string]int64{"feed-a": int64(1700000000 + gen)},
			}); err != nil {
				recordErr(fmt.Errorf("Publish(%d): %w", gen, err))
				return
			}
		}
	}()

	for r := range 8 {
		wg.Add(1)
		go func(readerID int) {
			defer wg.Done()
			for i := 0; !donePublishing.Load() || i < 8; i++ {
				var (
					pin *PinnedGeneration
					err error
				)
				if (readerID+i)%3 == 0 {
					cur := m.CurrentGen()
					target := cur
					if cur > 2 {
						target = cur - uint64((readerID+i)%3)
					}
					pin, err = m.Pin(target)
					if errors.Is(err, ErrGenerationNotFound) {
						continue
					}
				} else {
					pin, err = m.PinLatest()
				}
				if err != nil {
					recordErr(fmt.Errorf("reader %d pin: %w", readerID, err))
					return
				}

				gm := pin.Manifest()
				if gm == nil {
					pin.Release()
					recordErr(errors.New("nil manifest on active pin"))
					return
				}
				for _, ref := range gm.allFileRefs() {
					f, openErr := pin.OpenArtifact(ref.path)
					if openErr != nil {
						pin.Release()
						recordErr(fmt.Errorf("gen %d OpenArtifact(%q) while pinned: %w", gm.Gen, ref.path, openErr))
						return
					}
					h := sha256.New()
					n, copyErr := io.Copy(h, f)
					_ = f.Close()
					if copyErr != nil || n != ref.sizeBytes || hex.EncodeToString(h.Sum(nil)) != ref.sha256 {
						pin.Release()
						recordErr(fmt.Errorf("gen %d pinned artifact %q corrupted (n=%d want=%d err=%v)",
							gm.Gen, ref.path, n, ref.sizeBytes, copyErr))
						return
					}
				}

				pin.Release()
				pin.Release()
			}
		}(r)
	}

	for g := range 2 {
		wg.Add(1)
		go func(gcID int) {
			defer wg.Done()
			keep := gcID + 1
			for !donePublishing.Load() {
				if _, err := m.CollectGarbage(keep); err != nil {
					recordErr(fmt.Errorf("gc %d: %w", gcID, err))
					return
				}
			}
		}(g)
	}

	wg.Wait()
	if errCount.Load() > 0 {
		t.Fatalf("stress encountered %d errors; first: %v", errCount.Load(), firstErr.Load())
	}
	if m.CurrentGen() != totalGens {
		t.Fatalf("final CurrentGen = %d, want %d", m.CurrentGen(), totalGens)
	}
	if st := m.Stats(); st.TotalActivePins != 0 {
		t.Fatalf("leaked active pins after stress: %d", st.TotalActivePins)
	}

	rep, err := m.CollectGarbage(1)
	if err != nil {
		t.Fatalf("final CollectGarbage(1): %v", err)
	}
	if !slices.Equal(rep.RetainedGenerations, []uint64{totalGens}) {
		t.Fatalf("final retained = %v, want [%d]", rep.RetainedGenerations, totalGens)
	}
	if err := m.Verify(totalGens); err != nil {
		t.Fatalf("final Verify(%d): %v", totalGens, err)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	m2 := mustOpen(t, dir)
	defer func() { _ = m2.Close() }()
	if m2.CurrentGen() != totalGens {
		t.Fatalf("reopened CurrentGen = %d, want %d", m2.CurrentGen(), totalGens)
	}
}
