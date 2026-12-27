package pitr

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

// PruneBefore safely deletes obsolete backups, unreferenced content-addressed blobs,
// and obsolete WAL segments before cutoffLSN.
func (a *Archiver) PruneBefore(ctx context.Context, cutoffLSN uint64) (PruneResult, error) {
	// Ensure the current WAL chain tip is cached before pruning so continuous
	// archiving can still advance NextChainState and verify PrevSegmentSHA256
	// even if PruneBefore deletes all existing WAL segments.
	if _, _, _, err := a.ensureChainLoaded(ctx); err != nil {
		return PruneResult{}, err
	}

	return PruneBefore(ctx, a.store, cutoffLSN)
}

// PruneResult reports objects removed by PruneBefore.
type PruneResult struct {
	DeletedBackups     int
	DeletedBlobs       int
	DeletedSegments    int
	RetainedBackups    int
	DeletedTempFiles   int
	PinnedByDependency int
}

type orphanTempCleaner interface {
	CleanOrphanTempFiles(ctx context.Context, minAge time.Duration) (int, error)
}

// Pruner reclaims obsolete backups, unreferenced blobs, and obsolete WAL segments.
type Pruner struct {
	store ObjectStore
}

// NewPruner creates a new Pruner backed by store.
func NewPruner(store ObjectStore) *Pruner {
	return &Pruner{store: store}
}

// PruneBefore safely deletes obsolete base backups, unreferenced content-addressed
// artifacts (preserving any blob still referenced by a retained backup), and WAL
// segments at or before the oldest retained base backup's BaseLSN.
func (p *Pruner) PruneBefore(ctx context.Context, cutoffLSN uint64) (PruneResult, error) {
	return PruneBefore(ctx, p.store, cutoffLSN)
}

// PruneBefore safely deletes obsolete base backups, unreferenced blobs, and obsolete
// WAL segments from store while preserving recoverability to cutoffLSN and later
// and preserving every ancestor backup required by retained incremental chains.
func PruneBefore(ctx context.Context, store ObjectStore, cutoffLSN uint64) (PruneResult, error) {
	if err := ctx.Err(); err != nil {
		return PruneResult{}, err
	}

	manifests, err := loadAllManifests(ctx, store)
	if err != nil {
		return PruneResult{}, err
	}
	if len(manifests) == 0 {
		var res PruneResult
		if cleaner, ok := store.(orphanTempCleaner); ok {
			cleaned, cleanErr := cleaner.CleanOrphanTempFiles(ctx, DefaultFileOrphanTempMaxAge)
			if cleanErr != nil {
				return res, cleanErr
			}
			res.DeletedTempFiles = cleaned
		}
		return res, nil
	}

	// Find the latest backup with BaseLSN <= cutoffLSN (anchor needed to recover to cutoffLSN).
	anchorIdx := -1
	for i, m := range manifests {
		if m.manifest.BaseLSN <= cutoffLSN {
			anchorIdx = i
		}
	}

	idx := buildManifestIndex(manifests)

	retainedFlags := make([]bool, len(manifests))
	queue := make([]int, 0, len(manifests))
	for i, m := range manifests {
		if m.manifest.BaseLSN >= cutoffLSN || i == anchorIdx {
			retainedFlags[i] = true
			queue = append(queue, i)
		}
	}

	// Compute transitive ancestor closure across incremental parent chains so
	// no base/parent backup required by a retained incremental is ever deleted.
	pinnedByDep := 0
	for len(queue) > 0 {
		mIdx := queue[0]
		queue = queue[1:]
		cur := manifests[mIdx].manifest
		if cur.ParentBackupID != "" {
			if depIdx, ok := idx.getPos(cur.ParentBackupID); ok && !retainedFlags[depIdx] {
				retainedFlags[depIdx] = true
				pinnedByDep++
				queue = append(queue, depIdx)
			}
		}
		if cur.BaseBackupID != "" && cur.BaseBackupID != cur.ParentBackupID {
			if depIdx, ok := idx.getPos(cur.BaseBackupID); ok && !retainedFlags[depIdx] {
				retainedFlags[depIdx] = true
				pinnedByDep++
				queue = append(queue, depIdx)
			}
		}
	}

	var retained []loadedManifest
	var obsolete []loadedManifest
	for i, m := range manifests {
		if retainedFlags[i] {
			retained = append(retained, m)
		} else {
			obsolete = append(obsolete, m)
		}
	}
	// Delete obsolete manifests strictly leaf-to-root (highest ChainDepth first).
	sort.Slice(obsolete, func(i, j int) bool {
		if obsolete[i].manifest.ChainDepth != obsolete[j].manifest.ChainDepth {
			return obsolete[i].manifest.ChainDepth > obsolete[j].manifest.ChainDepth
		}
		return obsolete[i].key < obsolete[j].key
	})

	res := PruneResult{
		RetainedBackups:    len(retained),
		PinnedByDependency: pinnedByDep,
	}

	// Build set of all blobs referenced by retained backups.
	var retainedBlobs bytemap.Set
	minRetainedBaseLSN := retained[0].manifest.BaseLSN
	for _, m := range retained {
		if m.manifest.BaseLSN < minRetainedBaseLSN {
			minRetainedBaseLSN = m.manifest.BaseLSN
		}
		for _, art := range m.manifest.Artifacts {
			retainedBlobs.AddString(art.SHA256)
		}
	}

	// Collect candidate blobs from obsolete manifests only, so in-flight blobs
	// uploaded by a concurrent ArchiveBaseBackup are never swept.
	var candidateBlobs bytemap.Set
	var candidateList []string
	for _, m := range obsolete {
		for _, art := range m.manifest.Artifacts {
			if candidateBlobs.AddString(art.SHA256) && !retainedBlobs.HasString(art.SHA256) {
				candidateList = append(candidateList, art.SHA256)
			}
		}
	}

	// Delete obsolete backup manifests first (leaf-to-root) so no live manifest can ever dangle.
	for _, m := range obsolete {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		if err := store.Delete(ctx, m.key); err != nil {
			return res, fmt.Errorf("pitr: delete obsolete manifest %q: %w", m.key, err)
		}
		res.DeletedBackups++
	}

	// Delete only obsolete blobs not referenced by any retained backup.
	sort.Strings(candidateList)
	for _, digest := range candidateList {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		bKey := blobObjectKey(digest)
		if err := store.Delete(ctx, bKey); err != nil {
			return res, fmt.Errorf("pitr: delete unreferenced blob %q: %w", bKey, err)
		}
		res.DeletedBlobs++
	}

	// Delete WAL segments whose LastLSN <= minRetainedBaseLSN.
	walObjs, err := store.List(ctx, prefixWAL)
	if err != nil {
		return res, fmt.Errorf("pitr: list wal segments for pruning: %w", err)
	}
	for _, obj := range walObjs {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		_, lastLSN, _, ok := parseWALSegmentObjectKey(obj.Key)
		if !ok {
			raw, err := store.Get(ctx, obj.Key)
			if err != nil {
				return res, fmt.Errorf("pitr: read wal segment %q for pruning: %w", obj.Key, err)
			}
			hdr, _, err := decodeSegmentHeader(raw)
			if err != nil {
				return res, fmt.Errorf("pitr: verify wal segment %q for pruning: %w", obj.Key, err)
			}
			lastLSN = hdr.LastLSN
		}
		if lastLSN <= minRetainedBaseLSN {
			if err := store.Delete(ctx, obj.Key); err != nil {
				return res, fmt.Errorf("pitr: delete obsolete wal segment %q: %w", obj.Key, err)
			}
			res.DeletedSegments++
		}
	}

	if cleaner, ok := store.(orphanTempCleaner); ok {
		cleaned, cleanErr := cleaner.CleanOrphanTempFiles(ctx, DefaultFileOrphanTempMaxAge)
		if cleanErr != nil {
			return res, cleanErr
		}
		res.DeletedTempFiles = cleaned
	}

	return res, nil
}
