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
// The current generation is always protected regardless of keepLastN (keepLastN
// == 0 behaves identically to keepLastN == 1, retaining only the latest
// generation plus any older pinned generations). keepLastN < 0 returns
// ErrInvalidConfig.
//
// Crash-safety ordering: removed MANIFEST-<gen>.json files are unlinked and
// directory-fsynced BEFORE any unreferenced artifact files are unlinked, so a
// crash mid-GC never leaves a surviving manifest pointing at deleted artifacts.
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

	var (
		reaped        []*genSlot
		skippedPinned []uint64
		retained      []uint64
		livePaths     map[string]struct{}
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
			livePaths[p] = struct{}{}
		}
	}
	m.mu.Unlock()

	if len(reaped) == 0 {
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
	candidatePaths := make(map[string]int64)

	// Phase 1: Remove MANIFEST-<gen>.json files first. If removing a manifest
	// file fails, preserve its artifacts in livePaths and restore the slot.
	for _, slot := range reaped {
		gen := slot.manifest.Gen
		name := ManifestFilename(gen)
		if err := m.root.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, fmt.Errorf("manifest: remove %s: %w", name, err))
			failedSlots = append(failedSlots, slot)
			for _, p := range slot.paths {
				livePaths[p] = struct{}{}
			}
			continue
		}
		removedGens = append(removedGens, gen)
		for p, sz := range slot.pathSizes {
			candidatePaths[p] = sz
		}
	}

	if len(failedSlots) > 0 {
		m.mu.Lock()
		for _, slot := range failedSlots {
			gen := slot.manifest.Gen
			m.gens[gen] = newGenSlot(slot.manifest)
			retained = append(retained, gen)
		}
		m.mu.Unlock()
		slices.Sort(retained)
	}

	if len(removedGens) > 0 {
		if err := syncDirFile(m.dirFile); err != nil {
			errs = append(errs, fmt.Errorf("manifest: fsync directory after manifest removal: %w", err))
		}
	}

	// Phase 2: Delete only artifact paths absent from the live + pinned union.
	toDelete := make([]string, 0, len(candidatePaths))
	for p := range candidatePaths {
		if _, inUse := livePaths[p]; inUse {
			continue
		}
		toDelete = append(toDelete, p)
	}
	slices.Sort(toDelete)

	for _, p := range toDelete {
		sz, removed, err := removeRegularArtifact(m.root, p)
		if err != nil {
			errs = append(errs, err)
		}
		if removed {
			removedArtifacts = append(removedArtifacts, p)
			reclaimedBytes += sz
		}
	}

	if len(removedArtifacts) > 0 {
		if err := syncDirFile(m.dirFile); err != nil {
			errs = append(errs, fmt.Errorf("manifest: fsync directory after artifact gc: %w", err))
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
