package pitr

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
)

// Archiver manages continuous archiving of base backups and chained WAL segments
// into an ObjectStore.
type Archiver struct {
	store ObjectStore

	mu          sync.Mutex
	initialized bool
	hasLast     bool
	lastHeader  SegmentHeader
	lastSHA256  [32]byte
	decoder     *SegmentDecoder
}

// NewArchiver creates a new Archiver backed by store.
func NewArchiver(store ObjectStore) *Archiver {
	return &Archiver{
		store:   store,
		decoder: NewSegmentDecoder(),
	}
}

// ArchiveBaseBackup uploads content-addressed artifacts (deduplicating any blobs
// already present in the store) and publishes a vibejson-encoded BaseBackupManifest.
func (a *Archiver) ArchiveBaseBackup(
	ctx context.Context,
	backupID string,
	baseLSN uint64,
	timestampUnixNano int64,
	artifacts []ArtifactInput,
) (*BaseBackupManifest, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateBackupID(backupID); err != nil {
		return nil, err
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	seenPaths := make(map[string]struct{}, len(artifacts))
	manifestArtifacts := make([]BackupArtifact, 0, len(artifacts))

	for _, art := range artifacts {
		if err := ValidateKey(art.Path); err != nil {
			return nil, fmt.Errorf("pitr: invalid artifact path %q: %w", art.Path, err)
		}
		if _, dup := seenPaths[art.Path]; dup {
			return nil, fmt.Errorf("%w: duplicate artifact path %q", ErrConflict, art.Path)
		}
		seenPaths[art.Path] = struct{}{}

		digest := sha256Hex(art.Data)
		bKey := blobObjectKey(digest)

		info, err := a.store.Head(ctx, bKey)
		if err != nil {
			if !errors.Is(err, ErrNotFound) {
				return nil, fmt.Errorf("pitr: head blob %q: %w", bKey, err)
			}
			if err := a.store.Put(ctx, bKey, art.Data); err != nil {
				return nil, fmt.Errorf("pitr: put blob %q: %w", bKey, err)
			}
		} else if info.Size != int64(len(art.Data)) {
			// Re-upload if an existing blob has an unexpected size.
			if err := a.store.Put(ctx, bKey, art.Data); err != nil {
				return nil, fmt.Errorf("pitr: repair blob %q: %w", bKey, err)
			}
		}

		manifestArtifacts = append(manifestArtifacts, BackupArtifact{
			Path:      art.Path,
			SHA256:    digest,
			SizeBytes: int64(len(art.Data)),
		})
	}

	sort.Slice(manifestArtifacts, func(i, j int) bool {
		return manifestArtifacts[i].Path < manifestArtifacts[j].Path
	})

	manifest := &BaseBackupManifest{
		Version:           manifestFormatVersion,
		BackupID:          backupID,
		BaseLSN:           baseLSN,
		TimestampUnixNano: timestampUnixNano,
		Artifacts:         manifestArtifacts,
	}
	raw, err := MarshalBaseBackupManifest(manifest)
	if err != nil {
		return nil, err
	}

	mKey := backupManifestObjectKey(baseLSN, backupID)
	if existing, err := a.store.Get(ctx, mKey); err == nil {
		if bytes.Equal(existing, raw) {
			return manifest, nil
		}
		return nil, fmt.Errorf("%w: base backup manifest %q already exists with different content", ErrConflict, mKey)
	} else if !errors.Is(err, ErrNotFound) {
		return nil, fmt.Errorf("pitr: check existing base backup manifest %q: %w", mKey, err)
	}
	if err := a.store.Put(ctx, mKey, raw); err != nil {
		return nil, fmt.Errorf("pitr: put base backup manifest %q: %w", mKey, err)
	}
	return manifest, nil
}

// NextChainState returns the expected next segment ID, next first LSN, and previous
// segment SHA-256 for callers building the next chained WAL segment.
func (a *Archiver) NextChainState(ctx context.Context) (nextSegmentID uint64, nextFirstLSN uint64, prevSHA [32]byte, err error) {
	if err := ctx.Err(); err != nil {
		return 0, 0, [32]byte{}, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()

	if err := a.ensureChainLoadedLocked(ctx); err != nil {
		return 0, 0, [32]byte{}, err
	}
	if !a.hasLast {
		return 1, 1, [32]byte{}, nil
	}
	return a.lastHeader.SegmentID + 1, a.lastHeader.LastLSN + 1, a.lastSHA256, nil
}

// ArchiveWALSegment verifies and stores a binary WAL segment, enforcing strict
// monotonic LSN continuity (FirstLSN == prev.LastLSN + 1) and cryptographic
// PrevSegmentSHA256 chaining. Re-archiving an identical segment (same key and
// SHA-256) succeeds idempotently.
func (a *Archiver) ArchiveWALSegment(ctx context.Context, encodedSegment []byte) (SegmentHeader, [32]byte, error) {
	if err := ctx.Err(); err != nil {
		return SegmentHeader{}, [32]byte{}, err
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	// Validate the full segment (header, SHA-256, decompression, and every record's framing/LSNs).
	hdr, sum, err := a.decoder.Decode(encodedSegment, nil)
	if err != nil {
		return SegmentHeader{}, [32]byte{}, err
	}

	if err := a.ensureChainLoadedLocked(ctx); err != nil {
		return SegmentHeader{}, [32]byte{}, err
	}

	segKey := walSegmentObjectKey(hdr.FirstLSN, hdr.LastLSN, hdr.SegmentID)

	// Check for idempotent retry of an already-archived segment.
	existing, err := a.store.Get(ctx, segKey)
	if err == nil {
		_, existingSum, decErr := a.decoder.DecodeHeader(existing)
		if decErr != nil {
			return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: existing segment %q corrupted: %v", ErrCorrupted, segKey, decErr)
		}
		if existingSum == sum {
			return hdr, sum, nil
		}
		return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: segment %q already exists with different sha256", ErrConflict, segKey)
	} else if !errors.Is(err, ErrNotFound) {
		return SegmentHeader{}, [32]byte{}, fmt.Errorf("pitr: check existing segment %q: %w", segKey, err)
	}

	// Enforce LSN continuity and cryptographic chaining against the latest archived segment.
	if a.hasLast {
		if hdr.FirstLSN != a.lastHeader.LastLSN+1 {
			return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: expected FirstLSN=%d, got %d", ErrLSNGap, a.lastHeader.LastLSN+1, hdr.FirstLSN)
		}
		if hdr.PrevSegmentSHA256 != a.lastSHA256 {
			return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: PrevSegmentSHA256 does not match prior segment", ErrChainBroken)
		}
	} else {
		var zeroSHA [32]byte
		if hdr.FirstLSN == 1 {
			if hdr.PrevSegmentSHA256 != zeroSHA {
				return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: genesis segment must have zero PrevSegmentSHA256", ErrChainBroken)
			}
		} else if hdr.PrevSegmentSHA256 != zeroSHA {
			// After PruneBefore deletes all WAL segments up to a base backup's BaseLSN,
			// a restarted Archiver sees an empty wal/ prefix. Allow continuing the chain
			// only if a retained base backup covers FirstLSN-1 so recovery remains gap-free.
			manifests, mErr := loadAllManifests(ctx, a.store)
			if mErr != nil {
				return SegmentHeader{}, [32]byte{}, mErr
			}
			covered := false
			for _, m := range manifests {
				if m.manifest.BaseLSN >= hdr.FirstLSN-1 {
					covered = true
					break
				}
			}
			if !covered {
				return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: non-zero PrevSegmentSHA256 with no prior WAL segment or covering base backup", ErrChainBroken)
			}
		}
	}

	if err := a.store.Put(ctx, segKey, encodedSegment); err != nil {
		return SegmentHeader{}, [32]byte{}, fmt.Errorf("pitr: put wal segment %q: %w", segKey, err)
	}

	a.hasLast = true
	a.lastHeader = hdr
	a.lastSHA256 = sum
	return hdr, sum, nil
}

// PruneBefore safely deletes obsolete backups, unreferenced content-addressed blobs,
// and obsolete WAL segments before cutoffLSN.
func (a *Archiver) PruneBefore(ctx context.Context, cutoffLSN uint64) (PruneResult, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	// Ensure the current WAL chain tip is cached before pruning so continuous
	// archiving can still advance NextChainState and verify PrevSegmentSHA256
	// even if PruneBefore deletes all existing WAL segments.
	if err := a.ensureChainLoadedLocked(ctx); err != nil {
		return PruneResult{}, err
	}

	return PruneBefore(ctx, a.store, cutoffLSN)
}

func (a *Archiver) ensureChainLoadedLocked(ctx context.Context) error {
	if a.initialized {
		return nil
	}
	objs, err := a.store.List(ctx, prefixWAL)
	if err != nil {
		return fmt.Errorf("pitr: list existing wal segments: %w", err)
	}
	if len(objs) == 0 {
		a.initialized = true
		a.hasLast = false
		return nil
	}
	// Objects are sorted lexicographically by FirstLSN; the last entry is the latest segment.
	lastKey := objs[len(objs)-1].Key
	raw, err := a.store.Get(ctx, lastKey)
	if err != nil {
		return fmt.Errorf("pitr: load latest wal segment %q: %w", lastKey, err)
	}
	hdr, sum, err := a.decoder.DecodeHeader(raw)
	if err != nil {
		return fmt.Errorf("pitr: verify latest wal segment %q: %w", lastKey, err)
	}
	a.initialized = true
	a.hasLast = true
	a.lastHeader = hdr
	a.lastSHA256 = sum
	return nil
}

// RecoveryTargetKind selects how a PITR recovery stops.
type RecoveryTargetKind uint8

const (
	TargetKindLatest RecoveryTargetKind = iota
	TargetKindLSN
	TargetKindTime
)

// RecoveryTarget specifies the desired point-in-time recovery target.
type RecoveryTarget struct {
	Kind              RecoveryTargetKind
	LSN               uint64
	TimestampUnixNano int64
}

// TargetLatest recovers to the latest available LSN in the archive.
func TargetLatest() RecoveryTarget {
	return RecoveryTarget{Kind: TargetKindLatest}
}

// TargetLSN recovers up to and including the exact specified LSN.
func TargetLSN(lsn uint64) RecoveryTarget {
	return RecoveryTarget{Kind: TargetKindLSN, LSN: lsn}
}

// TargetTime recovers up to and including records with TimestampUnixNano <= tsUnixNano.
func TargetTime(tsUnixNano int64) RecoveryTarget {
	return RecoveryTarget{Kind: TargetKindTime, TimestampUnixNano: tsUnixNano}
}

// BaseArtifactHandler receives each verified base-backup artifact during recovery.
type BaseArtifactHandler func(artifact BackupArtifact, data []byte) error

// WALRecordHandler receives each verified WAL record during recovery.
// Key and Value slices are valid only for the duration of the callback.
type WALRecordHandler func(rec WALRecord) error

// RecoveryResult summarizes a completed PITR recovery.
type RecoveryResult struct {
	BackupID         string
	BaseLSN          uint64
	RecoveredLSN     uint64
	SegmentsReplayed int
	RecordsReplayed  int64
}

// Replayer performs cryptographically verified point-in-time recovery from an ObjectStore.
type Replayer struct {
	store ObjectStore
}

// NewReplayer creates a new Replayer backed by store.
func NewReplayer(store ObjectStore) *Replayer {
	return &Replayer{store: store}
}

// Recover selects the latest base backup at or before target, verifies every artifact's
// SHA-256 digest, verifies the WAL segment SHA-256 chain and LSN continuity fail-closed,
// and replays strictly records with LSN > baseLSN up to target.
func (r *Replayer) Recover(
	ctx context.Context,
	target RecoveryTarget,
	baseHandler BaseArtifactHandler,
	recordHandler WALRecordHandler,
) (RecoveryResult, error) {
	if err := ctx.Err(); err != nil {
		return RecoveryResult{}, err
	}
	if target.Kind != TargetKindLatest && target.Kind != TargetKindLSN && target.Kind != TargetKindTime {
		return RecoveryResult{}, ErrInvalidTarget
	}

	manifests, err := loadAllManifests(ctx, r.store)
	if err != nil {
		return RecoveryResult{}, err
	}
	if len(manifests) == 0 {
		return RecoveryResult{}, fmt.Errorf("%w: no base backups in archive", ErrTargetOutOfRange)
	}

	selected := selectBaseBackup(manifests, target)
	if selected == nil {
		return RecoveryResult{}, fmt.Errorf("%w: target is earlier than oldest base backup", ErrTargetOutOfRange)
	}

	var walObjs []ObjectInfo
	if !(target.Kind == TargetKindLSN && target.LSN == selected.manifest.BaseLSN) {
		walObjs, err = r.store.List(ctx, prefixWAL)
		if err != nil {
			return RecoveryResult{}, fmt.Errorf("pitr: list wal segments: %w", err)
		}
		if target.Kind == TargetKindLSN && target.LSN > selected.manifest.BaseLSN {
			if len(walObjs) == 0 {
				return RecoveryResult{}, fmt.Errorf("%w: target LSN %d exceeds archive LSN %d", ErrTargetOutOfRange, target.LSN, selected.manifest.BaseLSN)
			}
			lastRaw, err := r.store.Get(ctx, walObjs[len(walObjs)-1].Key)
			if err != nil {
				return RecoveryResult{}, fmt.Errorf("pitr: read latest wal segment %q: %w", walObjs[len(walObjs)-1].Key, err)
			}
			lastHdr, _, err := NewSegmentDecoder().DecodeHeader(lastRaw)
			if err != nil {
				return RecoveryResult{}, fmt.Errorf("pitr: segment %q: %w", walObjs[len(walObjs)-1].Key, err)
			}
			if lastHdr.LastLSN < target.LSN {
				return RecoveryResult{}, fmt.Errorf("%w: target LSN %d exceeds archive LSN %d", ErrTargetOutOfRange, target.LSN, lastHdr.LastLSN)
			}
		}
	}

	// Verify and replay base backup artifacts fail-closed.
	for _, art := range selected.manifest.Artifacts {
		if err := ctx.Err(); err != nil {
			return RecoveryResult{}, err
		}
		bKey := blobObjectKey(art.SHA256)
		data, err := r.store.Get(ctx, bKey)
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				return RecoveryResult{}, fmt.Errorf("%w: missing backup artifact blob %q for %q", ErrCorrupted, art.SHA256, art.Path)
			}
			return RecoveryResult{}, fmt.Errorf("pitr: read backup artifact blob %q: %w", bKey, err)
		}
		if int64(len(data)) != art.SizeBytes {
			return RecoveryResult{}, fmt.Errorf("%w: artifact %q size mismatch: manifest=%d actual=%d", ErrCorrupted, art.Path, art.SizeBytes, len(data))
		}
		actualSHA := sha256Hex(data)
		if actualSHA != art.SHA256 {
			return RecoveryResult{}, fmt.Errorf("%w: artifact %q sha256 mismatch: manifest=%s actual=%s", ErrCorrupted, art.Path, art.SHA256, actualSHA)
		}
		if baseHandler != nil {
			if err := baseHandler(art, data); err != nil {
				return RecoveryResult{}, err
			}
		}
	}

	res := RecoveryResult{
		BackupID:     selected.manifest.BackupID,
		BaseLSN:      selected.manifest.BaseLSN,
		RecoveredLSN: selected.manifest.BaseLSN,
	}

	// If recovering to exact BaseLSN, no WAL replay beyond BaseLSN is needed.
	if target.Kind == TargetKindLSN && target.LSN == selected.manifest.BaseLSN {
		return res, nil
	}

	if len(walObjs) == 0 {
		return res, nil
	}

	decoder := NewSegmentDecoder()
	var prevHdr SegmentHeader
	var prevSHA [32]byte
	hasPrev := false
	bridgedBase := false
	stopped := false

	for _, obj := range walObjs {
		if err := ctx.Err(); err != nil {
			return RecoveryResult{}, err
		}
		raw, err := r.store.Get(ctx, obj.Key)
		if err != nil {
			return RecoveryResult{}, fmt.Errorf("pitr: read wal segment %q: %w", obj.Key, err)
		}

		// Verify header and checksum first, and enforce chain continuity across all retained segments.
		hdr, sum, err := decoder.DecodeHeader(raw)
		if err != nil {
			return RecoveryResult{}, fmt.Errorf("pitr: segment %q: %w", obj.Key, err)
		}
		if hasPrev {
			if hdr.FirstLSN != prevHdr.LastLSN+1 {
				return RecoveryResult{}, fmt.Errorf("%w: segment %q FirstLSN=%d != prev LastLSN+1=%d", ErrLSNGap, obj.Key, hdr.FirstLSN, prevHdr.LastLSN+1)
			}
			if hdr.PrevSegmentSHA256 != prevSHA {
				return RecoveryResult{}, fmt.Errorf("%w: segment %q PrevSegmentSHA256 mismatch", ErrChainBroken, obj.Key)
			}
		}
		prevHdr = hdr
		prevSHA = sum
		hasPrev = true

		// Skip segments entirely at or before BaseLSN (their headers/chain were still verified above).
		if hdr.LastLSN <= selected.manifest.BaseLSN {
			continue
		}

		// Ensure there is no gap between BaseLSN and the first segment containing LSN > BaseLSN.
		if !bridgedBase {
			if hdr.FirstLSN > selected.manifest.BaseLSN+1 {
				return RecoveryResult{}, fmt.Errorf("%w: missing LSNs between base backup LSN %d and segment %q FirstLSN %d", ErrLSNGap, selected.manifest.BaseLSN, obj.Key, hdr.FirstLSN)
			}
			bridgedBase = true
		}

		segmentContributed := false
		_, _, err = decoder.Decode(raw, func(rec WALRecord) error {
			if rec.LSN <= selected.manifest.BaseLSN {
				return nil
			}
			if stopped {
				// Keep letting Decode validate remaining records in this segment fail-closed.
				return nil
			}
			switch target.Kind {
			case TargetKindLSN:
				if rec.LSN > target.LSN {
					stopped = true
					return nil
				}
			case TargetKindTime:
				if rec.TimestampUnixNano > target.TimestampUnixNano {
					stopped = true
					return nil
				}
			}
			if recordHandler != nil {
				if err := recordHandler(rec); err != nil {
					return err
				}
			}
			res.RecoveredLSN = rec.LSN
			res.RecordsReplayed++
			segmentContributed = true
			return nil
		})
		if err != nil {
			return RecoveryResult{}, err
		}
		if segmentContributed {
			res.SegmentsReplayed++
		}
		if stopped || (target.Kind == TargetKindLSN && res.RecoveredLSN == target.LSN) {
			break
		}
	}

	if target.Kind == TargetKindLSN && res.RecoveredLSN < target.LSN {
		return RecoveryResult{}, fmt.Errorf("%w: target LSN %d exceeds archive LSN %d", ErrTargetOutOfRange, target.LSN, res.RecoveredLSN)
	}

	return res, nil
}

// PruneResult reports objects removed by PruneBefore.
type PruneResult struct {
	DeletedBackups  int
	DeletedBlobs    int
	DeletedSegments int
	RetainedBackups int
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
// WAL segments from store while preserving recoverability to cutoffLSN and later.
func PruneBefore(ctx context.Context, store ObjectStore, cutoffLSN uint64) (PruneResult, error) {
	if err := ctx.Err(); err != nil {
		return PruneResult{}, err
	}

	manifests, err := loadAllManifests(ctx, store)
	if err != nil {
		return PruneResult{}, err
	}
	if len(manifests) == 0 {
		return PruneResult{}, nil
	}

	// Find the latest backup with BaseLSN <= cutoffLSN (anchor needed to recover to cutoffLSN).
	anchorIdx := -1
	for i, m := range manifests {
		if m.manifest.BaseLSN <= cutoffLSN {
			anchorIdx = i
		}
	}

	var retained []loadedManifest
	var obsolete []loadedManifest
	for i, m := range manifests {
		if m.manifest.BaseLSN >= cutoffLSN || i == anchorIdx {
			retained = append(retained, m)
		} else {
			obsolete = append(obsolete, m)
		}
	}

	res := PruneResult{
		RetainedBackups: len(retained),
	}

	// Build reference counts for all blobs referenced by retained backups.
	retainedBlobs := make(map[string]int)
	minRetainedBaseLSN := retained[0].manifest.BaseLSN
	for _, m := range retained {
		if m.manifest.BaseLSN < minRetainedBaseLSN {
			minRetainedBaseLSN = m.manifest.BaseLSN
		}
		for _, art := range m.manifest.Artifacts {
			retainedBlobs[art.SHA256]++
		}
	}

	// Collect candidate blobs from obsolete manifests only, so in-flight blobs
	// uploaded by a concurrent ArchiveBaseBackup are never swept.
	candidateBlobs := make(map[string]struct{})
	for _, m := range obsolete {
		for _, art := range m.manifest.Artifacts {
			candidateBlobs[art.SHA256] = struct{}{}
		}
	}

	// Delete obsolete backup manifests first so no live manifest can ever dangle.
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
	candidateList := make([]string, 0, len(candidateBlobs))
	for digest := range candidateBlobs {
		if retainedBlobs[digest] == 0 {
			candidateList = append(candidateList, digest)
		}
	}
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
	decoder := NewSegmentDecoder()
	for _, obj := range walObjs {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		raw, err := store.Get(ctx, obj.Key)
		if err != nil {
			return res, fmt.Errorf("pitr: read wal segment %q for pruning: %w", obj.Key, err)
		}
		hdr, _, err := decoder.DecodeHeader(raw)
		if err != nil {
			return res, fmt.Errorf("pitr: verify wal segment %q for pruning: %w", obj.Key, err)
		}
		if hdr.LastLSN <= minRetainedBaseLSN {
			if err := store.Delete(ctx, obj.Key); err != nil {
				return res, fmt.Errorf("pitr: delete obsolete wal segment %q: %w", obj.Key, err)
			}
			res.DeletedSegments++
		}
	}

	return res, nil
}

type loadedManifest struct {
	key      string
	manifest *BaseBackupManifest
}

func loadAllManifests(ctx context.Context, store ObjectStore) ([]loadedManifest, error) {
	objs, err := store.List(ctx, prefixBackups)
	if err != nil {
		return nil, fmt.Errorf("pitr: list base backup manifests: %w", err)
	}
	manifests := make([]loadedManifest, 0, len(objs))
	for _, obj := range objs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		raw, err := store.Get(ctx, obj.Key)
		if err != nil {
			return nil, fmt.Errorf("pitr: read base backup manifest %q: %w", obj.Key, err)
		}
		m, err := UnmarshalBaseBackupManifest(raw)
		if err != nil {
			return nil, fmt.Errorf("pitr: decode base backup manifest %q: %w", obj.Key, err)
		}
		manifests = append(manifests, loadedManifest{key: obj.Key, manifest: m})
	}
	sort.Slice(manifests, func(i, j int) bool {
		if manifests[i].manifest.BaseLSN != manifests[j].manifest.BaseLSN {
			return manifests[i].manifest.BaseLSN < manifests[j].manifest.BaseLSN
		}
		if manifests[i].manifest.TimestampUnixNano != manifests[j].manifest.TimestampUnixNano {
			return manifests[i].manifest.TimestampUnixNano < manifests[j].manifest.TimestampUnixNano
		}
		return manifests[i].manifest.BackupID < manifests[j].manifest.BackupID
	})
	return manifests, nil
}

func selectBaseBackup(manifests []loadedManifest, target RecoveryTarget) *loadedManifest {
	var best *loadedManifest
	for i := range manifests {
		m := &manifests[i]
		switch target.Kind {
		case TargetKindLatest:
			best = m
		case TargetKindLSN:
			if m.manifest.BaseLSN <= target.LSN {
				best = m
			}
		case TargetKindTime:
			if m.manifest.TimestampUnixNano <= target.TimestampUnixNano {
				best = m
			}
		}
	}
	return best
}
