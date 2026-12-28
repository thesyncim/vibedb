package manifest

import (
	"errors"
	"fmt"
	"os"
	"slices"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

// GCReport summarizes the generations and artifacts removed or retained by a
// CollectGarbage pass.
type GCReport struct {
	RemovedGenerations  []uint64
	RemovedArtifacts    []string
	SkippedPinned       []uint64
	RetainedGenerations []uint64
	ReclaimedBytes      int64
	// StalePinsRemoved counts cross-process pin files removed because the
	// reader that created them is gone.
	StalePinsRemoved int
	// StagedRootArtifacts counts artifact paths kept alive only because a
	// staged candidate inside the staging grace period references them.
	StagedRootArtifacts int
	// ExpiredStagedCandidates lists staged candidates removed because they
	// outlived the staging grace period.
	ExpiredStagedCandidates []string
}

// CollectGarbage removes unpinned generations (refcount == 0) older than the
// retention window defined by keepLastN and deletes only artifacts (base,
// deltas, sidecars, shadow bitmaps) that were referenced by removed manifests
// and are NOT referenced by any remaining live or pinned generation.
//
// GC never sweeps untracked files in the directory so concurrent staging of
// future artifacts cannot be disturbed. Before unlinking any candidate
// artifact, GC checks both the live path set and os.SameFile against every
// live artifact's os.FileInfo to guard against case-insensitive and NFC/NFD
// aliasing on macOS and Windows filesystems.
//
// A generation pinned by a cross-process Reader (a locked file under pins/) is
// retained exactly like an in-process pin: CollectGarbage owns the pin registry
// lock exclusively from its pin scan until artifact removal finishes, so a
// Reader can never pin a generation that is concurrently being collected.
//
// Every artifact referenced by a staged candidate manifest younger than the
// staging grace period is a root. Candidates past the grace period are removed
// and the artifacts only they referenced become reclaimable.
//
// The current generation is always protected regardless of keepLastN (keepLastN
// == 0 behaves identically to keepLastN == 1, retaining only the latest
// generation plus any older pinned generations). keepLastN < 0 returns
// ErrInvalidConfig.
//
// Crash-safety ordering: removed MANIFEST-<gen>.json files are unlinked and
// directory-fsynced BEFORE any unreferenced artifact files are unlinked. If
// that directory fsync fails, Phase 2 is aborted immediately (zero artifacts
// deleted) and the Manager is poisoned with ErrManagerPoisoned until reopened.
func (m *Manager) CollectGarbage(keepLastN int) (GCReport, error) {
	if keepLastN < 0 {
		return GCReport{}, fmt.Errorf("%w: keepLastN must be >= 0, got %d", ErrInvalidConfig, keepLastN)
	}
	if m == nil {
		return GCReport{}, ErrClosed
	}
	m.pubMu.Lock()
	defer m.pubMu.Unlock()

	if m.closed.Load() {
		return GCReport{}, ErrClosed
	}
	if perr := m.checkPoisoned(); perr != nil {
		return GCReport{}, perr
	}

	var (
		reaped        []*genSlot
		skippedPinned []uint64
		retained      []uint64
		livePaths     bytemap.Set
		liveInfos     []os.FileInfo
		pendingRetry  []string
	)

	if m.latestGen.Load() == 0 {
		return GCReport{}, nil
	}

	// Roots held outside this process's memory: cross-process reader pins and
	// staged candidates. Both are read before any generation is reaped, and a
	// failure to read either aborts the pass with nothing deleted.
	ext, err := m.lockExternalPins()
	if err != nil {
		return GCReport{}, err
	}
	defer ext.release()
	staged, err := m.scanStaging(m.clock())
	if err != nil {
		return GCReport{StalePinsRemoved: ext.staleRemoved}, err
	}

	m.mu.Lock()
	if m.currentGen == 0 {
		m.mu.Unlock()
		return GCReport{StalePinsRemoved: ext.staleRemoved}, nil
	}
	effectiveKeep := max(uint64(keepLastN), 1)
	var minKeepGen uint64 = 1
	if m.currentGen > effectiveKeep {
		minKeepGen = m.currentGen - effectiveKeep + 1
	}

	allGens := make([]uint64, 0, m.gens.Len())
	m.gens.Range(func(gen uint64, _ *genSlot) bool {
		allGens = append(allGens, gen)
		return true
	})
	slices.Sort(allGens)

	for _, gen := range allGens {
		slot, _ := m.gens.Get(gen)
		if gen >= minKeepGen || gen == m.currentGen {
			retained = append(retained, gen)
			continue
		}
		if p, _ := ext.pinned.Get(gen); p > 0 {
			skippedPinned = append(skippedPinned, gen)
			retained = append(retained, gen)
			continue
		}
		if slot.tryReap() {
			m.gens.Delete(gen)
			reaped = append(reaped, slot)
		} else {
			skippedPinned = append(skippedPinned, gen)
			retained = append(retained, gen)
		}
	}

	m.gens.Range(func(_ uint64, slot *genSlot) bool {
		for i, p := range slot.paths {
			if livePaths.AddString(p) {
				if i < len(slot.pathInfos) && slot.pathInfos[i] != nil {
					liveInfos = append(liveInfos, slot.pathInfos[i])
				}
			}
		}
		return true
	})
	if m.pendingGCPaths.Len() > 0 {
		pendingRetry = make([]string, 0, m.pendingGCPaths.Len())
		m.pendingGCPaths.Iterate(func(p []byte) bool {
			pendingRetry = append(pendingRetry, string(p))
			return true
		})
		m.pendingGCPaths.Reset()
	}
	m.mu.Unlock()

	stagedRootArtifacts := 0
	staged.rootPaths.Iterate(func(p []byte) bool {
		if livePaths.Add(p) {
			stagedRootArtifacts++
		}
		return true
	})
	liveInfos = append(liveInfos, staged.rootInfos...)

	if len(reaped) == 0 && len(pendingRetry) == 0 && len(staged.expiredIDs) == 0 {
		return GCReport{
			SkippedPinned:       skippedPinned,
			RetainedGenerations: retained,
			StalePinsRemoved:    ext.staleRemoved,
			StagedRootArtifacts: stagedRootArtifacts,
		}, nil
	}

	var (
		removedGens      []uint64
		removedArtifacts []string
		reclaimedBytes   int64
		failedSlots      []*genSlot
		errs             []error
		candidatePaths   bytemap.Set
	)
	if len(pendingRetry) > 0 {
		candidatePaths.Reserve(len(pendingRetry))
		for _, p := range pendingRetry {
			candidatePaths.AddString(p)
		}
	}
	var expiredStaged []string

	var syncHook func(string) error
	if m.hooks != nil {
		syncHook = m.hooks.onDirSync
	}

	// Phase 1: Remove MANIFEST-<gen>.json files first. If removing a manifest
	// file fails, preserve its artifacts in livePaths/liveInfos and restore
	// the slot.
	for _, slot := range reaped {
		gen := slot.manifest.Gen
		name := ManifestFilename(gen)
		var rmErr error
		if m.hooks != nil && m.hooks.beforeManifestRemove != nil {
			rmErr = m.hooks.beforeManifestRemove(gen)
		}
		if rmErr == nil {
			rmErr = m.root.Remove(name)
		}
		if rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			errs = append(errs, fmt.Errorf("manifest: remove %s: %w", name, rmErr))
			failedSlots = append(failedSlots, slot)
			for i, p := range slot.paths {
				if livePaths.AddString(p) {
					if i < len(slot.pathInfos) && slot.pathInfos[i] != nil {
						liveInfos = append(liveInfos, slot.pathInfos[i])
					}
				}
			}
			continue
		}
		removedGens = append(removedGens, gen)
		for _, p := range slot.paths {
			candidatePaths.AddString(p)
		}
	}

	if len(failedSlots) > 0 {
		m.mu.Lock()
		for _, slot := range failedSlots {
			gen := slot.manifest.Gen
			m.gens.Put(gen, newGenSlotFrom(slot))
			retained = append(retained, gen)
		}
		m.mu.Unlock()
		slices.Sort(retained)
	}

	if len(removedGens) > 0 {
		if err := syncDirFile(m.dirFile, "gc-manifests", syncHook); err != nil {
			// Fail-stop: never delete artifacts while manifest removals are not
			// durable; poison the Manager so reopen runs recovery first.
			syncErr := fmt.Errorf("manifest: fsync directory after manifest removal: %w", err)
			m.setPoison(syncErr)
			errs = append(errs, fmt.Errorf("%w: %w", ErrManagerPoisoned, syncErr))
			return GCReport{
				RemovedGenerations:  removedGens,
				SkippedPinned:       skippedPinned,
				RetainedGenerations: retained,
				StalePinsRemoved:    ext.staleRemoved,
				StagedRootArtifacts: stagedRootArtifacts,
			}, errors.Join(errs...)
		}
	}

	// Remove candidates past the grace period. The artifacts they referenced
	// become reclaimable only once the candidate itself is durably gone.
	removedExpiredCount := 0
	for _, id := range staged.expiredIDs {
		if err := m.removeStagedDir(id); err != nil {
			errs = append(errs, err)
			continue
		}
		expiredStaged = append(expiredStaged, id)
		removedExpiredCount++
	}
	if removedExpiredCount == len(staged.expiredIDs) {
		for _, p := range staged.expiredPaths {
			candidatePaths.AddString(p)
		}
	}

	// Phase 2: Delete only artifact paths absent from the live + pinned union
	// and not aliasing any live artifact via os.SameFile.
	toDelete := make([]string, 0, candidatePaths.Len())
	candidatePaths.Iterate(func(p []byte) bool {
		if !livePaths.Has(p) {
			toDelete = append(toDelete, string(p))
		}
		return true
	})
	slices.Sort(toDelete)

	var failedUnlinks []string
	var rootNeedsSync bool
	for _, p := range toDelete {
		sz, removed, err := removeRegularArtifactAt(m.root, m.dirFile, p, liveInfos, syncHook)
		if removed {
			removedArtifacts = append(removedArtifacts, p)
			reclaimedBytes += sz
			if !stringsContainsSlash(p) {
				rootNeedsSync = true
			}
		}
		if err != nil {
			if removed {
				// Unlink succeeded, trailing subdir fsync failed -> poison.
				m.setPoison(err)
				errs = append(errs, fmt.Errorf("%w: %w", ErrManagerPoisoned, err))
				break
			}
			errs = append(errs, err)
			failedUnlinks = append(failedUnlinks, p)
		}
	}

	if len(failedUnlinks) > 0 {
		m.mu.Lock()
		for _, p := range failedUnlinks {
			m.pendingGCPaths.AddString(p)
		}
		m.mu.Unlock()
	}

	if rootNeedsSync && m.checkPoisoned() == nil {
		if err := syncDirFile(m.dirFile, "gc-artifacts", syncHook); err != nil {
			syncErr := fmt.Errorf("manifest: fsync directory after artifact gc: %w", err)
			m.setPoison(syncErr)
			errs = append(errs, fmt.Errorf("%w: %w", ErrManagerPoisoned, syncErr))
		}
	}

	return GCReport{
		RemovedGenerations:  removedGens,
		RemovedArtifacts:    removedArtifacts,
		SkippedPinned:       skippedPinned,
		RetainedGenerations: retained,
		ReclaimedBytes:      reclaimedBytes,

		StalePinsRemoved:        ext.staleRemoved,
		StagedRootArtifacts:     stagedRootArtifacts,
		ExpiredStagedCandidates: expiredStaged,
	}, errors.Join(errs...)
}

func stringsContainsSlash(p string) bool {
	for i := range len(p) {
		if p[i] == '/' {
			return true
		}
	}
	return false
}
