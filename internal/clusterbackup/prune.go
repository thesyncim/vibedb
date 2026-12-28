package clusterbackup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"slices"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/hlc"
)

// PrunePolicy governs dependency-safe backup retention and orphan garbage
// collection on a BackupRepository.
type PrunePolicy struct {
	// RetainDigests explicitly pins specific backup certificate digests (and
	// transitively their required parent/base chains).
	RetainDigests [][sha256.Size]byte
	// RetainLastFullChains retains the newest N full backup chains (ordered by
	// root full backup CatalogGeneration, then digest) including all live
	// incrementals descended from those roots.
	RetainLastFullChains int
	// RetainLastBackups retains the newest N backups (ordered by
	// CatalogGeneration, ChainDepth, digest) plus their required ancestor chains.
	RetainLastBackups int
	// MinCatalogGeneration retains every backup with
	// CatalogGeneration >= MinCatalogGeneration plus its required ancestor chain.
	MinCatalogGeneration uint64
	// PITRWindowStartHLC, when non-zero, pins backups required to anchor and
	// cover the active PITR WAL window starting at PITRWindowStartHLC (the
	// latest consistent backup with SnapshotTimestamp <= PITRWindowStartHLC plus
	// every consistent backup at or after it, along with their ancestor chains).
	PITRWindowStartHLC hlc.Timestamp
	// DeleteDigests requests explicit deletion of specific backup digests.
	// When AllowCascadeChainDelete is false and any requested backup is still
	// referenced by a retained incremental, PruneRepository refuses with
	// ErrBackupHasDependents without modifying the repository.
	DeleteDigests [][sha256.Size]byte
	// AllowCascadeChainDelete allows explicit DeleteDigests to also delete
	// dependent incremental backups in leaf-to-root order.
	AllowCascadeChainDelete bool
	// SweepOrphans removes orphaned partial/incomplete upload files (tc-*, ta-*,
	// tm-*, tk-*, lb-*, resume-*, *.tmp), unreferenced content-addressed chunks
	// (k-*), and orphaned artifacts/recipes/sidecars not pinned by active ops.
	SweepOrphans bool
	// PreserveResumableCheckpoints, when true together with SweepOrphans, keeps
	// valid resumable operation checkpoints (resume-*.chk) and their chunks.
	PreserveResumableCheckpoints bool
	// DryRun computes the exact PruneReport without deleting any files.
	DryRun bool
}

// PruneReport summarizes retained, pruned, and dependency-pinned backups along
// with reclaimed chunk and orphan-artifact accounting.
type PruneReport struct {
	RetainedBackups    [][sha256.Size]byte
	DeletedBackups     [][sha256.Size]byte
	PinnedByDependency [][sha256.Size]byte
	PinnedByPITRWindow [][sha256.Size]byte
	DeletedChunks      int
	DeletedOrphanFiles int
	ReclaimedBytes     uint64
	LiveChunks         int
}

// PruneRepository computes transitive backup-chain reachability across full
// backups, incrementals, and optional PITR HLC windows, deletes obsolete
// backups strictly in leaf-to-root order, refuses to break live incremental
// dependencies, and reclaims unreferenced chunks and orphaned partial uploads.
func (r *BackupRepository) PruneRepository(ctx context.Context, policy PrunePolicy) (PruneReport, error) {
	if r == nil || ctx == nil {
		return PruneReport{}, ErrRepository
	}
	if cause := context.Cause(ctx); cause != nil {
		return PruneReport{}, cause
	}
	if policy.RetainLastFullChains < 0 || policy.RetainLastBackups < 0 {
		return PruneReport{}, ErrBound
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.failed {
		return PruneReport{}, ErrRepository
	}

	hasRetentionRule := len(policy.RetainDigests) > 0 ||
		policy.RetainLastFullChains > 0 ||
		policy.RetainLastBackups > 0 ||
		policy.MinCatalogGeneration > 0 ||
		policy.PITRWindowStartHLC != (hlc.Timestamp{})

	numSlots := len(r.records)
	numLive := r.recordCountLocked()
	var directRetain, pinnedByPITR bytemap.Set
	directRetain.Reserve(numLive)
	defer directRetain.Close()
	defer pinnedByPITR.Close()

	// Build child adjacency graph across ParentBackupID, BaseBackupID, and flat
	// ParentRefDigest indexed by record slot so dependency checks avoid maps.
	childrenOf := make([][]int, numSlots)
	depsOf := make([][]int, numSlots)
	var seenDep []int
	for slot := range r.records {
		rec := &r.records[slot]
		if !rec.live {
			continue
		}
		digest := rec.certificate.Digest
		seenDep = seenDep[:0]
		addDep := func(dep [sha256.Size]byte) {
			if dep == ([sha256.Size]byte{}) || dep == digest {
				return
			}
			depSlot, ok := r.recordSlotLocked(dep)
			if !ok {
				return
			}
			for _, prev := range seenDep {
				if prev == depSlot {
					return
				}
			}
			seenDep = append(seenDep, depSlot)
			depsOf[slot] = append(depsOf[slot], depSlot)
			childrenOf[depSlot] = append(childrenOf[depSlot], slot)
		}
		if rec.certificate.ParentBackupID != ([sha256.Size]byte{}) {
			addDep(rec.certificate.ParentBackupID)
		}
		if rec.certificate.BaseBackupID != ([sha256.Size]byte{}) {
			addDep(rec.certificate.BaseBackupID)
		}
		for _, recipe := range rec.recipes {
			if recipe.HasParentRef {
				addDep(recipe.ParentRefDigest)
			}
		}
	}

	if len(policy.DeleteDigests) > 0 {
		// Explicit deletion mode: start by retaining everything not requested
		// for deletion (plus any explicit retention rules).
		var deleteReq bytemap.Set
		deleteReq.Reserve(len(policy.DeleteDigests))
		defer deleteReq.Close()
		var queue []int
		for _, d := range policy.DeleteDigests {
			slot, ok := r.recordSlotLocked(d)
			if !ok {
				return PruneReport{}, fmt.Errorf("%w: backup %x", ErrNotFound, d[:8])
			}
			if deleteReq.Add(d[:]) && policy.AllowCascadeChainDelete {
				queue = append(queue, slot)
			}
		}
		if policy.AllowCascadeChainDelete {
			// Expand deleteReq transitively to all descendants.
			for head := 0; head < len(queue); head++ {
				curSlot := queue[head]
				for _, childSlot := range childrenOf[curSlot] {
					childDigest := r.records[childSlot].certificate.Digest
					if deleteReq.Add(childDigest[:]) {
						queue = append(queue, childSlot)
					}
				}
			}
		}
		for i := range r.records {
			if !r.records[i].live {
				continue
			}
			digest := r.records[i].certificate.Digest
			if !deleteReq.Has(digest[:]) {
				directRetain.Add(digest[:])
			}
		}
		// Apply any explicit RetainDigests / PITR pins on top.
		for _, d := range policy.RetainDigests {
			if r.recordIdx.Has(d[:]) {
				directRetain.Add(d[:])
			}
		}
		if policy.PITRWindowStartHLC != (hlc.Timestamp{}) {
			r.selectPITRWindowBackupsLocked(policy.PITRWindowStartHLC, &pinnedByPITR)
			pinnedByPITR.Iterate(func(key []byte) bool {
				directRetain.Add(key)
				return true
			})
		}
		// Verify no requested deletion is still required by any retained backup.
		var depErr error
		deleteReq.Iterate(func(key []byte) bool {
			d := [sha256.Size]byte(key)
			if directRetain.Has(key) {
				depErr = fmt.Errorf("%w: backup %x is pinned by retention or PITR window", ErrBackupHasDependents, d[:8])
				return false
			}
			slot, ok := r.recordSlotLocked(d)
			if !ok {
				return true
			}
			for _, childSlot := range childrenOf[slot] {
				childDigest := r.records[childSlot].certificate.Digest
				if directRetain.Has(childDigest[:]) {
					depErr = fmt.Errorf("%w: backup %x is referenced by retained incremental %x", ErrBackupHasDependents, d[:8], childDigest[:8])
					return false
				}
			}
			return true
		})
		if depErr != nil {
			return PruneReport{}, depErr
		}
	} else if !hasRetentionRule {
		// No deletion or retention cutoff specified: retain all live backups
		// (useful when caller only wants SweepOrphans).
		for i := range r.records {
			if r.records[i].live {
				directRetain.Add(r.records[i].certificate.Digest[:])
			}
		}
	} else {
		// Policy-based retention selection.
		for _, d := range policy.RetainDigests {
			if r.recordIdx.Has(d[:]) {
				directRetain.Add(d[:])
			}
		}
		if policy.MinCatalogGeneration > 0 {
			for i := range r.records {
				rec := &r.records[i]
				if rec.live && rec.certificate.CatalogGeneration >= policy.MinCatalogGeneration {
					directRetain.Add(rec.certificate.Digest[:])
				}
			}
		}
		if policy.RetainLastBackups > 0 {
			all := r.sortedBackupDigestsDescLocked()
			limit := min(policy.RetainLastBackups, len(all))
			for _, d := range all[:limit] {
				directRetain.Add(d[:])
			}
		}
		if policy.RetainLastFullChains > 0 {
			roots := make([][sha256.Size]byte, 0)
			for i := range r.records {
				rec := &r.records[i]
				if rec.live && rec.certificate.ChainDepth == 0 {
					roots = append(roots, rec.certificate.Digest)
				}
			}
			slices.SortFunc(roots, func(a, b [sha256.Size]byte) int {
				raRec, _ := r.recordGetLocked(a)
				rbRec, _ := r.recordGetLocked(b)
				ra, rb := raRec.certificate, rbRec.certificate
				if ra.CatalogGeneration != rb.CatalogGeneration {
					if ra.CatalogGeneration > rb.CatalogGeneration {
						return -1
					}
					return 1
				}
				return bytes.Compare(b[:], a[:])
			})
			limit := min(policy.RetainLastFullChains, len(roots))
			var keptRoots bytemap.Set
			keptRoots.Reserve(limit)
			defer keptRoots.Close()
			for _, root := range roots[:limit] {
				keptRoots.Add(root[:])
				directRetain.Add(root[:])
			}
			for i := range r.records {
				rec := &r.records[i]
				if rec.live && rec.certificate.ChainDepth > 0 && keptRoots.Has(rec.certificate.BaseBackupID[:]) {
					directRetain.Add(rec.certificate.Digest[:])
				}
			}
		}
		if policy.PITRWindowStartHLC != (hlc.Timestamp{}) {
			r.selectPITRWindowBackupsLocked(policy.PITRWindowStartHLC, &pinnedByPITR)
			pinnedByPITR.Iterate(func(key []byte) bool {
				directRetain.Add(key)
				return true
			})
		}
	}

	// Compute transitive ancestor closure: every ancestor required by any
	// retained incremental backup is pinned automatically.
	var retained, pinnedByDep bytemap.Set
	retained.Reserve(directRetain.Len())
	defer retained.Close()
	defer pinnedByDep.Close()
	queue := make([]int, 0, directRetain.Len())
	directRetain.Iterate(func(key []byte) bool {
		retained.Add(key)
		if slot, ok := r.recordIdx.Get(key); ok {
			queue = append(queue, slot)
		}
		return true
	})
	for head := 0; head < len(queue); head++ {
		curSlot := queue[head]
		for _, depSlot := range depsOf[curSlot] {
			depDigest := r.records[depSlot].certificate.Digest
			if retained.Add(depDigest[:]) {
				pinnedByDep.Add(depDigest[:])
				queue = append(queue, depSlot)
			}
		}
	}

	toDelete := make([][sha256.Size]byte, 0)
	for i := range r.records {
		if !r.records[i].live {
			continue
		}
		digest := r.records[i].certificate.Digest
		if !retained.Has(digest[:]) {
			toDelete = append(toDelete, digest)
		}
	}
	// Delete strictly in leaf-to-root order (highest ChainDepth first) so even a
	// crash mid-prune never leaves a live incremental with a missing parent.
	slices.SortFunc(toDelete, func(a, b [sha256.Size]byte) int {
		ra, _ := r.recordGetLocked(a)
		rb, _ := r.recordGetLocked(b)
		da, db := ra.certificate.ChainDepth, rb.certificate.ChainDepth
		if da != db {
			if da > db {
				return -1
			}
			return 1
		}
		return bytes.Compare(a[:], b[:])
	})

	// Compute retained live chunk set for dry-run and orphan sweep accounting.
	var retainedChunkSet bytemap.Set
	defer retainedChunkSet.Close()
	retained.Iterate(func(key []byte) bool {
		slot, ok := r.recordIdx.Get(key)
		if !ok {
			return true
		}
		for _, recipe := range r.records[slot].recipes {
			if recipe.ArtifactBytes == 0 {
				continue
			}
			for _, entry := range recipe.Chunks {
				retainedChunkSet.Add(entry.ChunkHash[:])
			}
		}
		return true
	})

	report := PruneReport{
		RetainedBackups:    sortedDigests(&retained),
		DeletedBackups:     append([][sha256.Size]byte(nil), toDelete...),
		PinnedByDependency: sortedDigests(&pinnedByDep),
		PinnedByPITRWindow: sortedDigests(&pinnedByPITR),
		LiveChunks:         retainedChunkSet.Len(),
	}

	if policy.DryRun {
		for _, d := range toDelete {
			if rec, ok := r.recordGetLocked(d); ok {
				report.ReclaimedBytes += rec.rawBytes
			}
		}
		r.chunks.Iterate(func(key []byte, meta chunkMeta) bool {
			if !retainedChunkSet.Has(key) {
				report.DeletedChunks++
				report.ReclaimedBytes += meta.storedBytes
			}
			return true
		})
		if policy.SweepOrphans {
			var allLiveCerts, allLiveChunks bytemap.Set
			allLiveCerts.Reserve(numLive)
			allLiveChunks.Reserve(r.chunks.Len())
			defer allLiveCerts.Close()
			defer allLiveChunks.Close()
			for i := range r.records {
				if r.records[i].live {
					allLiveCerts.Add(r.records[i].certificate.Digest[:])
				}
			}
			r.chunks.Iterate(func(key []byte, _ chunkMeta) bool {
				allLiveChunks.Add(key)
				return true
			})
			orphans, orphanBytes := r.scanOrphansLocked(&allLiveCerts, &allLiveChunks, policy.PreserveResumableCheckpoints)
			for _, name := range orphans {
				if _, isChunk := parseDigestName(name, "k-"); isChunk {
					report.DeletedChunks++
				}
			}
			report.DeletedOrphanFiles = len(orphans)
			report.ReclaimedBytes += orphanBytes
		}
		return report, nil
	}

	// Execute leaf-to-root deletions.
	deletedActual := make([][sha256.Size]byte, 0, len(toDelete))
	var reclaimedBytes uint64
	chunksBefore := r.chunks.Len()
	for _, digest := range toDelete {
		if cause := context.Cause(ctx); cause != nil {
			report.DeletedBackups = deletedActual
			return report, cause
		}
		beforeDisk := r.diskBytes
		if err := r.releaseLocked(digest); err != nil {
			report.DeletedBackups = deletedActual
			return report, err
		}
		deletedActual = append(deletedActual, digest)
		if beforeDisk >= r.diskBytes {
			reclaimedBytes += beforeDisk - r.diskBytes
		}
	}
	chunksAfter := r.chunks.Len()
	if chunksBefore > chunksAfter {
		report.DeletedChunks += chunksBefore - chunksAfter
	}
	report.DeletedBackups = deletedActual
	report.ReclaimedBytes = reclaimedBytes

	// Sweep orphaned partial uploads, stale resumable checkpoints, and
	// unreferenced chunk files on disk.
	if policy.SweepOrphans {
		if !policy.PreserveResumableCheckpoints {
			for i := range r.resumes {
				op := r.resumes[i].Operation
				if op == ([sha256.Size]byte{}) {
					continue
				}
				if r.inFlightOps.Has(op[:]) {
					continue
				}
				r.resumeDeleteLocked(op)
			}
		}
		orphans, orphanBytes := r.scanOrphansLocked(&retained, &retainedChunkSet, policy.PreserveResumableCheckpoints)
		removedAny := false
		for _, name := range orphans {
			if cause := context.Cause(ctx); cause != nil {
				return report, cause
			}
			if err := r.root.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
				return report, err
			}
			if _, isChunk := parseDigestName(name, "k-"); isChunk {
				report.DeletedChunks++
			}
			report.DeletedOrphanFiles++
			removedAny = true
		}
		report.ReclaimedBytes += orphanBytes
		if removedAny {
			if err := syncBackupRoot(r.root); err != nil {
				return report, err
			}
		}
	}

	report.LiveChunks = r.chunks.Len()
	return report, nil
}

func (r *BackupRepository) selectPITRWindowBackupsLocked(windowStart hlc.Timestamp, selected *bytemap.Set) {
	var anchorDigest [sha256.Size]byte
	var anchorTS hlc.Timestamp
	hasAnchor := false

	for i := range r.records {
		rec := &r.records[i]
		if !rec.live {
			continue
		}
		digest := rec.certificate.Digest
		f, err := openBackupRegular(r.root, consistentSidecarName(digest), os.O_RDONLY, 0)
		if err != nil {
			continue
		}
		raw, readErr := io.ReadAll(io.LimitReader(f, AbsoluteMaxCertificateBytes+1))
		closeErr := f.Close()
		if readErr != nil || closeErr != nil {
			continue
		}
		cc, err := OpenConsistentCertificate(raw, rec.certificate)
		if err != nil {
			continue
		}
		if !cc.SnapshotTimestamp.Less(windowStart) {
			selected.Add(digest[:])
		} else {
			if !hasAnchor || anchorTS.Less(cc.SnapshotTimestamp) {
				anchorTS = cc.SnapshotTimestamp
				anchorDigest = digest
				hasAnchor = true
			}
		}
	}
	if hasAnchor {
		selected.Add(anchorDigest[:])
	}
}

func (r *BackupRepository) scanOrphansLocked(
	liveCerts *bytemap.Set,
	liveChunks *bytemap.Set,
	preserveResumes bool,
) ([]string, uint64) {
	entries, err := fs.ReadDir(r.root.FS(), ".")
	if err != nil {
		return nil, 0
	}
	var resumePinnedChunks bytemap.Set
	defer resumePinnedChunks.Close()
	for i := range r.resumes {
		cp := &r.resumes[i]
		if cp.Operation == ([sha256.Size]byte{}) {
			continue
		}
		busy := r.inFlightOps.Has(cp.Operation[:])
		if !preserveResumes && !busy {
			continue
		}
		for _, item := range cp.Completed {
			for _, entry := range item.Recipe.Chunks {
				resumePinnedChunks.Add(entry.ChunkHash[:])
			}
		}
	}
	var orphans []string
	var totalBytes uint64
	noInFlight := r.inFlightOps.Len() == 0
	for _, entry := range entries {
		name := entry.Name()
		if name == "repository.lock" || entry.Type()&fs.ModeType != 0 {
			continue
		}
		isOrphan := false
		switch {
		case func() bool { _, ok := parseDigestName(name, "tc-"); return ok }():
			isOrphan = noInFlight
		case func() bool { _, _, ok := parseArtifactName(name, "ta-"); return ok }():
			isOrphan = noInFlight
		case func() bool { _, _, ok := parseArtifactName(name, "tm-"); return ok }():
			isOrphan = noInFlight
		case func() bool { _, ok := parseChunkTempName(name); return ok }():
			isOrphan = noInFlight
		case func() bool {
			op, _, ok := parseArtifactName(name, "lb-")
			if !ok {
				return false
			}
			return !r.inFlightOps.Has(op[:])
		}():
			isOrphan = true
		case func() bool {
			op, isTemp, ok := parseResumeName(name)
			if !ok {
				return false
			}
			if r.inFlightOps.Has(op[:]) {
				return false
			}
			if isTemp {
				return true
			}
			return !preserveResumes
		}():
			isOrphan = true
		case func() bool {
			d, isTemp, ok := parseConsistentSidecarName(name)
			if !ok {
				return false
			}
			if isTemp {
				return noInFlight
			}
			return !liveCerts.Has(d[:])
		}():
			isOrphan = true
		case func() bool {
			d, idx, ok := parseArtifactName(name, "a-")
			if !ok {
				return false
			}
			if !liveCerts.Has(d[:]) {
				return true
			}
			rec, ok := r.recordGetLocked(d)
			return ok && idx >= len(rec.certificate.Groups)
		}():
			isOrphan = true
		case func() bool {
			d, idx, ok := parseArtifactName(name, "m-")
			if !ok {
				return false
			}
			if !liveCerts.Has(d[:]) {
				return true
			}
			rec, ok := r.recordGetLocked(d)
			return ok && idx >= len(rec.certificate.Groups)
		}():
			isOrphan = true
		case func() bool {
			h, ok := parseDigestName(name, "k-")
			if !ok {
				return false
			}
			if liveChunks.Has(h[:]) || resumePinnedChunks.Has(h[:]) {
				return false
			}
			if chunkPinCount(&r.activeChunkPins, h) > 0 || chunkPinCount(&r.stagingChunks, h) > 0 {
				return false
			}
			return true
		}():
			isOrphan = true
		}
		if isOrphan {
			orphans = append(orphans, name)
			if info, statErr := entry.Info(); statErr == nil && info.Size() > 0 {
				totalBytes += uint64(info.Size())
			}
		}
	}
	slices.Sort(orphans)
	return orphans, totalBytes
}

func (r *BackupRepository) sortedBackupDigestsDescLocked() [][sha256.Size]byte {
	out := make([][sha256.Size]byte, 0, r.recordCountLocked())
	for i := range r.records {
		if r.records[i].live {
			out = append(out, r.records[i].certificate.Digest)
		}
	}
	slices.SortFunc(out, func(a, b [sha256.Size]byte) int {
		ra, _ := r.recordGetLocked(a)
		rb, _ := r.recordGetLocked(b)
		ca, cb := ra.certificate, rb.certificate
		if ca.CatalogGeneration != cb.CatalogGeneration {
			if ca.CatalogGeneration > cb.CatalogGeneration {
				return -1
			}
			return 1
		}
		if ca.ChainDepth != cb.ChainDepth {
			if ca.ChainDepth > cb.ChainDepth {
				return -1
			}
			return 1
		}
		return bytes.Compare(b[:], a[:])
	})
	return out
}

func sortedDigests(set *bytemap.Set) [][sha256.Size]byte {
	if set.Len() == 0 {
		return nil
	}
	out := make([][sha256.Size]byte, 0, set.Len())
	set.Iterate(func(key []byte) bool {
		out = append(out, [sha256.Size]byte(key))
		return true
	})
	slices.SortFunc(out, func(a, b [sha256.Size]byte) int {
		return bytes.Compare(a[:], b[:])
	})
	return out
}
