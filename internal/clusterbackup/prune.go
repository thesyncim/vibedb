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

	directRetain := make(map[[sha256.Size]byte]struct{}, len(r.records))
	pinnedByPITR := make(map[[sha256.Size]byte]struct{})

	// Build child adjacency graph across ParentBackupID, BaseBackupID, and flat
	// ParentRefDigest so dependency checks are complete.
	childrenOf := make(map[[sha256.Size]byte][][sha256.Size]byte, len(r.records))
	depsOf := make(map[[sha256.Size]byte][][sha256.Size]byte, len(r.records))
	for digest, rec := range r.records {
		seenDep := make(map[[sha256.Size]byte]struct{})
		addDep := func(dep [sha256.Size]byte) {
			if dep == ([sha256.Size]byte{}) || dep == digest {
				return
			}
			if _, ok := seenDep[dep]; ok {
				return
			}
			seenDep[dep] = struct{}{}
			depsOf[digest] = append(depsOf[digest], dep)
			childrenOf[dep] = append(childrenOf[dep], digest)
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
		deleteReq := make(map[[sha256.Size]byte]struct{}, len(policy.DeleteDigests))
		for _, d := range policy.DeleteDigests {
			if _, ok := r.records[d]; !ok {
				return PruneReport{}, fmt.Errorf("%w: backup %x", ErrNotFound, d[:8])
			}
			deleteReq[d] = struct{}{}
		}
		if policy.AllowCascadeChainDelete {
			// Expand deleteReq transitively to all descendants.
			queue := make([][sha256.Size]byte, 0, len(deleteReq))
			for d := range deleteReq {
				queue = append(queue, d)
			}
			for len(queue) > 0 {
				cur := queue[0]
				queue = queue[1:]
				for _, child := range childrenOf[cur] {
					if _, already := deleteReq[child]; !already {
						deleteReq[child] = struct{}{}
						queue = append(queue, child)
					}
				}
			}
		}
		for digest := range r.records {
			if _, del := deleteReq[digest]; !del {
				directRetain[digest] = struct{}{}
			}
		}
		// Apply any explicit RetainDigests / PITR pins on top.
		for _, d := range policy.RetainDigests {
			if _, ok := r.records[d]; ok {
				directRetain[d] = struct{}{}
			}
		}
		if policy.PITRWindowStartHLC != (hlc.Timestamp{}) {
			pitrSet := r.selectPITRWindowBackupsLocked(policy.PITRWindowStartHLC)
			for d := range pitrSet {
				directRetain[d] = struct{}{}
				pinnedByPITR[d] = struct{}{}
			}
		}
		// Verify no requested deletion is still required by any retained backup.
		for d := range deleteReq {
			if _, kept := directRetain[d]; kept {
				return PruneReport{}, fmt.Errorf("%w: backup %x is pinned by retention or PITR window", ErrBackupHasDependents, d[:8])
			}
			for _, child := range childrenOf[d] {
				if _, childKept := directRetain[child]; childKept {
					return PruneReport{}, fmt.Errorf("%w: backup %x is referenced by retained incremental %x", ErrBackupHasDependents, d[:8], child[:8])
				}
			}
		}
	} else if !hasRetentionRule {
		// No deletion or retention cutoff specified: retain all live backups
		// (useful when caller only wants SweepOrphans).
		for digest := range r.records {
			directRetain[digest] = struct{}{}
		}
	} else {
		// Policy-based retention selection.
		for _, d := range policy.RetainDigests {
			if _, ok := r.records[d]; ok {
				directRetain[d] = struct{}{}
			}
		}
		if policy.MinCatalogGeneration > 0 {
			for digest, rec := range r.records {
				if rec.certificate.CatalogGeneration >= policy.MinCatalogGeneration {
					directRetain[digest] = struct{}{}
				}
			}
		}
		if policy.RetainLastBackups > 0 {
			all := r.sortedBackupDigestsDescLocked()
			limit := min(policy.RetainLastBackups, len(all))
			for _, d := range all[:limit] {
				directRetain[d] = struct{}{}
			}
		}
		if policy.RetainLastFullChains > 0 {
			roots := make([][sha256.Size]byte, 0)
			for digest, rec := range r.records {
				if rec.certificate.ChainDepth == 0 {
					roots = append(roots, digest)
				}
			}
			slices.SortFunc(roots, func(a, b [sha256.Size]byte) int {
				ra, rb := r.records[a].certificate, r.records[b].certificate
				if ra.CatalogGeneration != rb.CatalogGeneration {
					if ra.CatalogGeneration > rb.CatalogGeneration {
						return -1
					}
					return 1
				}
				return bytes.Compare(b[:], a[:])
			})
			limit := min(policy.RetainLastFullChains, len(roots))
			keptRoots := make(map[[sha256.Size]byte]struct{}, limit)
			for _, root := range roots[:limit] {
				keptRoots[root] = struct{}{}
				directRetain[root] = struct{}{}
			}
			for digest, rec := range r.records {
				if rec.certificate.ChainDepth > 0 {
					if _, ok := keptRoots[rec.certificate.BaseBackupID]; ok {
						directRetain[digest] = struct{}{}
					}
				}
			}
		}
		if policy.PITRWindowStartHLC != (hlc.Timestamp{}) {
			pitrSet := r.selectPITRWindowBackupsLocked(policy.PITRWindowStartHLC)
			for d := range pitrSet {
				directRetain[d] = struct{}{}
				pinnedByPITR[d] = struct{}{}
			}
		}
	}

	// Compute transitive ancestor closure: every ancestor required by any
	// retained incremental backup is pinned automatically.
	retained := make(map[[sha256.Size]byte]struct{}, len(directRetain))
	pinnedByDep := make(map[[sha256.Size]byte]struct{})
	queue := make([][sha256.Size]byte, 0, len(directRetain))
	for d := range directRetain {
		retained[d] = struct{}{}
		queue = append(queue, d)
	}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, dep := range depsOf[cur] {
			if _, exists := r.records[dep]; !exists {
				continue
			}
			if _, already := retained[dep]; !already {
				retained[dep] = struct{}{}
				pinnedByDep[dep] = struct{}{}
				queue = append(queue, dep)
			}
		}
	}

	toDelete := make([][sha256.Size]byte, 0)
	for digest := range r.records {
		if _, kept := retained[digest]; !kept {
			toDelete = append(toDelete, digest)
		}
	}
	// Delete strictly in leaf-to-root order (highest ChainDepth first) so even a
	// crash mid-prune never leaves a live incremental with a missing parent.
	slices.SortFunc(toDelete, func(a, b [sha256.Size]byte) int {
		da, db := r.records[a].certificate.ChainDepth, r.records[b].certificate.ChainDepth
		if da != db {
			if da > db {
				return -1
			}
			return 1
		}
		return bytes.Compare(a[:], b[:])
	})

	// Compute retained live chunk set for dry-run and orphan sweep accounting.
	retainedChunkSet := make(map[[sha256.Size]byte]struct{})
	for digest := range retained {
		for _, recipe := range r.records[digest].recipes {
			for _, entry := range recipe.Chunks {
				retainedChunkSet[entry.ChunkHash] = struct{}{}
			}
		}
	}

	report := PruneReport{
		RetainedBackups:    sortedDigests(retained),
		DeletedBackups:     append([][sha256.Size]byte(nil), toDelete...),
		PinnedByDependency: sortedDigests(pinnedByDep),
		PinnedByPITRWindow: sortedDigests(pinnedByPITR),
		LiveChunks:         len(retainedChunkSet),
	}

	if policy.DryRun {
		for _, d := range toDelete {
			report.ReclaimedBytes += r.records[d].rawBytes
		}
		for h, meta := range r.chunks {
			if _, kept := retainedChunkSet[h]; !kept {
				report.DeletedChunks++
				report.ReclaimedBytes += meta.storedBytes
			}
		}
		if policy.SweepOrphans {
			allLiveCerts := make(map[[sha256.Size]byte]struct{}, len(r.records))
			for d := range r.records {
				allLiveCerts[d] = struct{}{}
			}
			allLiveChunks := make(map[[sha256.Size]byte]struct{}, len(r.chunks))
			for h := range r.chunks {
				allLiveChunks[h] = struct{}{}
			}
			orphans, orphanBytes := r.scanOrphansLocked(allLiveCerts, allLiveChunks, policy.PreserveResumableCheckpoints)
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
	chunksBefore := len(r.chunks)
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
	chunksAfter := len(r.chunks)
	if chunksBefore > chunksAfter {
		report.DeletedChunks += chunksBefore - chunksAfter
	}
	report.DeletedBackups = deletedActual
	report.ReclaimedBytes = reclaimedBytes

	// Sweep orphaned partial uploads, stale resumable checkpoints, and
	// unreferenced chunk files on disk.
	if policy.SweepOrphans {
		if !policy.PreserveResumableCheckpoints {
			for op := range r.resumes {
				if _, busy := r.inFlightOps[op]; busy {
					continue
				}
				delete(r.resumes, op)
			}
		}
		orphans, orphanBytes := r.scanOrphansLocked(retained, retainedChunkSet, policy.PreserveResumableCheckpoints)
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

	report.LiveChunks = len(r.chunks)
	return report, nil
}

func (r *BackupRepository) selectPITRWindowBackupsLocked(windowStart hlc.Timestamp) map[[sha256.Size]byte]struct{} {
	selected := make(map[[sha256.Size]byte]struct{})
	var anchorDigest [sha256.Size]byte
	var anchorTS hlc.Timestamp
	hasAnchor := false

	for digest, rec := range r.records {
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
			selected[digest] = struct{}{}
		} else {
			if !hasAnchor || anchorTS.Less(cc.SnapshotTimestamp) {
				anchorTS = cc.SnapshotTimestamp
				anchorDigest = digest
				hasAnchor = true
			}
		}
	}
	if hasAnchor {
		selected[anchorDigest] = struct{}{}
	}
	return selected
}

func (r *BackupRepository) scanOrphansLocked(
	liveCerts map[[sha256.Size]byte]struct{},
	liveChunks map[[sha256.Size]byte]struct{},
	preserveResumes bool,
) ([]string, uint64) {
	entries, err := fs.ReadDir(r.root.FS(), ".")
	if err != nil {
		return nil, 0
	}
	resumePinnedChunks := make(map[[sha256.Size]byte]struct{})
	for op, cp := range r.resumes {
		_, busy := r.inFlightOps[op]
		if !preserveResumes && !busy {
			continue
		}
		for _, item := range cp.Completed {
			for _, entry := range item.Recipe.Chunks {
				resumePinnedChunks[entry.ChunkHash] = struct{}{}
			}
		}
	}
	var orphans []string
	var totalBytes uint64
	for _, entry := range entries {
		name := entry.Name()
		if name == "repository.lock" || entry.Type()&fs.ModeType != 0 {
			continue
		}
		isOrphan := false
		switch {
		case func() bool { _, ok := parseDigestName(name, "tc-"); return ok }():
			isOrphan = len(r.inFlightOps) == 0
		case func() bool { _, _, ok := parseArtifactName(name, "ta-"); return ok }():
			isOrphan = len(r.inFlightOps) == 0
		case func() bool { _, _, ok := parseArtifactName(name, "tm-"); return ok }():
			isOrphan = len(r.inFlightOps) == 0
		case func() bool { _, ok := parseChunkTempName(name); return ok }():
			isOrphan = len(r.inFlightOps) == 0
		case func() bool {
			op, _, ok := parseArtifactName(name, "lb-")
			if !ok {
				return false
			}
			_, busy := r.inFlightOps[op]
			return !busy
		}():
			isOrphan = true
		case func() bool {
			op, isTemp, ok := parseResumeName(name)
			if !ok {
				return false
			}
			if _, busy := r.inFlightOps[op]; busy {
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
				return len(r.inFlightOps) == 0
			}
			_, live := liveCerts[d]
			return !live
		}():
			isOrphan = true
		case func() bool {
			d, idx, ok := parseArtifactName(name, "a-")
			if !ok {
				return false
			}
			_, live := liveCerts[d]
			if !live {
				return true
			}
			rec, ok := r.records[d]
			return ok && idx >= len(rec.certificate.Groups)
		}():
			isOrphan = true
		case func() bool {
			d, idx, ok := parseArtifactName(name, "m-")
			if !ok {
				return false
			}
			_, live := liveCerts[d]
			if !live {
				return true
			}
			rec, ok := r.records[d]
			return ok && idx >= len(rec.certificate.Groups)
		}():
			isOrphan = true
		case func() bool {
			h, ok := parseDigestName(name, "k-")
			if !ok {
				return false
			}
			if _, live := liveChunks[h]; live {
				return false
			}
			if _, rPinned := resumePinnedChunks[h]; rPinned {
				return false
			}
			if r.activeChunkPins[h] > 0 || r.stagingChunks[h] > 0 {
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
	out := make([][sha256.Size]byte, 0, len(r.records))
	for d := range r.records {
		out = append(out, d)
	}
	slices.SortFunc(out, func(a, b [sha256.Size]byte) int {
		ca, cb := r.records[a].certificate, r.records[b].certificate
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

func sortedDigests(set map[[sha256.Size]byte]struct{}) [][sha256.Size]byte {
	out := make([][sha256.Size]byte, 0, len(set))
	for d := range set {
		out = append(out, d)
	}
	slices.SortFunc(out, func(a, b [sha256.Size]byte) int {
		return bytes.Compare(a[:], b[:])
	})
	return out
}
