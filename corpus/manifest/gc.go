package manifest

import (
	"errors"
	"fmt"
	"os"
	"slices"
)

// GCReport summarizes the generations and artifacts removed or retained by a
// CollectGarbage pass.
type GCReport struct {
	RemovedGenerations  []uint64
	RemovedArtifacts    []string
	SkippedPinned       []uint64
	RetainedGenerations []uint64
	ReclaimedBytes      int64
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
		livePaths     map[string]struct{}
		liveInfos     []os.FileInfo
		pendingRetry  []string
	)

	m.mu.Lock()
	if m.currentGen == 0 {
		m.mu.Unlock()
		return GCReport{}, nil
	}
	effectiveKeep := max(uint64(keepLastN), 1)
	var minKeepGen uint64 = 1
	if m.currentGen > effectiveKeep {
		minKeepGen = m.currentGen - effectiveKeep + 1
	}

	allGens := make([]uint64, 0, len(m.gens))
	for gen := range m.gens {
		allGens = append(allGens, gen)
	}
	slices.Sort(allGens)

	for _, gen := range allGens {
		slot := m.gens[gen]
		if gen >= minKeepGen || gen == m.currentGen {
			retained = append(retained, gen)
			continue
		}
		if slot.tryReap() {
			delete(m.gens, gen)
			reaped = append(reaped, slot)
		} else {
			skippedPinned = append(skippedPinned, gen)
			retained = append(retained, gen)
		}
	}

	livePaths = make(map[string]struct{})
	for _, slot := range m.gens {
		for _, p := range slot.paths {
			if _, seen := livePaths[p]; !seen {
				livePaths[p] = struct{}{}
				if fi, ok := slot.pathInfos[p]; ok && fi != nil {
					liveInfos = append(liveInfos, fi)
				}
			}
		}
	}
	if len(m.pendingGCPaths) > 0 {
		pendingRetry = make([]string, 0, len(m.pendingGCPaths))
		for p := range m.pendingGCPaths {
			pendingRetry = append(pendingRetry, p)
		}
		clear(m.pendingGCPaths)
	}
	m.mu.Unlock()

	if len(reaped) == 0 && len(pendingRetry) == 0 {
		return GCReport{
			SkippedPinned:       skippedPinned,
			RetainedGenerations: retained,
		}, nil
	}

	var (
		removedGens      []uint64
		removedArtifacts []string
		reclaimedBytes   int64
		failedSlots      []*genSlot
		errs             []error
	)
	candidatePaths := make(map[string]struct{}, len(pendingRetry))
	for _, p := range pendingRetry {
		candidatePaths[p] = struct{}{}
	}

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
			for _, p := range slot.paths {
				if _, seen := livePaths[p]; !seen {
					livePaths[p] = struct{}{}
					if fi, ok := slot.pathInfos[p]; ok && fi != nil {
						liveInfos = append(liveInfos, fi)
					}
				}
			}
			continue
		}
		removedGens = append(removedGens, gen)
		for _, p := range slot.paths {
			candidatePaths[p] = struct{}{}
		}
	}

	if len(failedSlots) > 0 {
		m.mu.Lock()
		for _, slot := range failedSlots {
			gen := slot.manifest.Gen
			m.gens[gen] = newGenSlot(slot.manifest, slot.pathInfos)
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
			}, errors.Join(errs...)
		}
	}

	// Phase 2: Delete only artifact paths absent from the live + pinned union
	// and not aliasing any live artifact via os.SameFile.
	toDelete := make([]string, 0, len(candidatePaths))
	for p := range candidatePaths {
		if _, inUse := livePaths[p]; inUse {
			continue
		}
		toDelete = append(toDelete, p)
	}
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
			m.pendingGCPaths[p] = struct{}{}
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
