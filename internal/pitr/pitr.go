package pitr

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

// ArchiverOptions configures concurrency, bandwidth throttling, and transient
// I/O retries on a PITR Archiver.
type ArchiverOptions struct {
	MaxConcurrency int
	BytesPerSecond int64
	BurstBytes     int64
	Retry          RetryPolicy
}

// Archiver manages continuous archiving of base/incremental backups and chained
// WAL segments into an ObjectStore.
type Archiver struct {
	store          ObjectStore
	maxConcurrency int

	mu               sync.Mutex
	initialized      bool
	hasLast          bool
	lastHeader       SegmentHeader
	lastSHA256       [32]byte
	inFlightFirstLSN map[uint64]chan struct{}
}

// NewArchiver creates a new Archiver backed by store.
func NewArchiver(store ObjectStore) *Archiver {
	return &Archiver{
		store:          store,
		maxConcurrency: 1,
	}
}

// NewArchiverWithOptions creates an Archiver backed by store with optional
// concurrency limits, bandwidth throttling, and transient-error retries.
func NewArchiverWithOptions(store ObjectStore, opts ArchiverOptions) *Archiver {
	wrapped := store
	if store != nil && (opts.BytesPerSecond > 0 || opts.Retry.MaxAttempts > 1 || opts.MaxConcurrency > 1) {
		wrapped = NewResilientStore(store, ResilientStoreOptions{
			MaxConcurrency: opts.MaxConcurrency,
			BytesPerSecond: opts.BytesPerSecond,
			BurstBytes:     opts.BurstBytes,
			Retry:          opts.Retry,
		})
	}
	concurrency := opts.MaxConcurrency
	if concurrency <= 0 {
		concurrency = 1
	}
	if concurrency > maxStoreConcurrency {
		concurrency = maxStoreConcurrency
	}
	return &Archiver{
		store:          wrapped,
		maxConcurrency: concurrency,
	}
}

func putObjectWithSHA256(ctx context.Context, store ObjectStore, key string, data []byte, digestHex string) error {
	if pp, ok := store.(PrehashedPutter); ok && digestHex != "" {
		return pp.PutWithSHA256(ctx, key, data, digestHex)
	}
	return store.Put(ctx, key, data)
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
	return a.archiveBackup(ctx, backupID, "", baseLSN, timestampUnixNano, artifacts)
}

// ArchiveIncrementalBackup archives an incremental backup chained to a prior
// verified backup manifest (parentBackupID), skipping re-upload of unchanged
// content-addressed blobs while recording BaseBackupID, ParentBackupID,
// ChainDepth, ReusedChunkCount, NewChunkCount, and SavedBytes.
func (a *Archiver) ArchiveIncrementalBackup(
	ctx context.Context,
	backupID string,
	parentBackupID string,
	baseLSN uint64,
	timestampUnixNano int64,
	artifacts []ArtifactInput,
) (*BaseBackupManifest, error) {
	if err := validateBackupID(parentBackupID); err != nil {
		return nil, fmt.Errorf("%w: invalid parent backup id %q", ErrInvalidChain, parentBackupID)
	}
	return a.archiveBackup(ctx, backupID, parentBackupID, baseLSN, timestampUnixNano, artifacts)
}

func (a *Archiver) archiveBackup(
	ctx context.Context,
	backupID string,
	parentBackupID string,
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

	var (
		baseBackupID string
		chainDepth   uint32
	)
	if parentBackupID != "" {
		if parentBackupID == backupID {
			return nil, fmt.Errorf("%w: backup %q cannot reference itself as parent", ErrInvalidChain, backupID)
		}
		manifests, err := loadAllManifests(ctx, a.store)
		if err != nil {
			return nil, err
		}
		idx := buildManifestIndex(manifests)
		parent, ok := idx.get(parentBackupID)
		if !ok {
			return nil, fmt.Errorf("%w: parent backup %q not found", ErrInvalidChain, parentBackupID)
		}
		if baseLSN < parent.BaseLSN {
			return nil, fmt.Errorf("%w: incremental backup %q base LSN %d precedes parent %q base LSN %d",
				ErrInvalidChain, backupID, baseLSN, parentBackupID, parent.BaseLSN)
		}
		root, err := resolveManifestChainRoot(parent, &idx)
		if err != nil {
			return nil, err
		}
		baseBackupID = root.BackupID
		chainDepth = parent.ChainDepth + 1
		if chainDepth > maxBackupChainDepth {
			return nil, fmt.Errorf("%w: chain depth %d exceeds limit %d", ErrInvalidChain, chainDepth, maxBackupChainDepth)
		}
	}

	// Validate inputs upfront and compute deterministic artifact list.
	var seenPaths bytemap.Set
	if len(artifacts) > 0 {
		seenPaths.Reserve(len(artifacts))
	}
	type preparedArtifact struct {
		path   string
		digest string
		data   []byte
	}
	prepared := make([]preparedArtifact, 0, len(artifacts))
	for _, art := range artifacts {
		if err := ValidateKey(art.Path); err != nil {
			return nil, fmt.Errorf("pitr: invalid artifact path %q: %w", art.Path, err)
		}
		if !seenPaths.AddString(art.Path) {
			return nil, fmt.Errorf("%w: duplicate artifact path %q", ErrConflict, art.Path)
		}
		prepared = append(prepared, preparedArtifact{
			path:   art.Path,
			digest: sha256Hex(art.Data),
			data:   art.Data,
		})
	}
	sort.Slice(prepared, func(i, j int) bool {
		return prepared[i].path < prepared[j].path
	})

	manifestArtifacts := make([]BackupArtifact, len(prepared))
	for i, item := range prepared {
		manifestArtifacts[i] = BackupArtifact{
			Path:      item.path,
			SHA256:    item.digest,
			SizeBytes: int64(len(item.data)),
		}
	}

	// Fast idempotent retry check before uploading blobs again.
	mKey := backupManifestObjectKey(baseLSN, backupID)
	if existingRaw, err := a.store.Get(ctx, mKey); err == nil {
		existing, decErr := UnmarshalBaseBackupManifest(existingRaw)
		if decErr == nil && manifestsLogicallyEqual(existing, &BaseBackupManifest{
			Version:           manifestFormatVersion,
			BackupID:          backupID,
			BaseLSN:           baseLSN,
			TimestampUnixNano: timestampUnixNano,
			BaseBackupID:      baseBackupID,
			ParentBackupID:    parentBackupID,
			ChainDepth:        chainDepth,
			Artifacts:         manifestArtifacts,
		}) {
			return existing, nil
		}
		return nil, fmt.Errorf("%w: base backup manifest %q already exists with different content", ErrConflict, mKey)
	} else if !errors.Is(err, ErrNotFound) {
		return nil, fmt.Errorf("pitr: check existing base backup manifest %q: %w", mKey, err)
	}

	// Deduplicate identical digests within the same backup before upload so
	// concurrent workers never upload the same blob twice.
	type uploadOutcome struct {
		reused bool
		bytes  uint64
	}
	outcomes := make([]uploadOutcome, len(prepared))
	var (
		uploadMu     sync.Mutex
		seenInBackup bytemap.Set
	)
	if len(prepared) > 0 {
		seenInBackup.Reserve(len(prepared))
	}
	uploadOne := func(uctx context.Context, idx int) error {
		item := prepared[idx]
		bKey := blobObjectKey(item.digest)

		uploadMu.Lock()
		dupInBatch := !seenInBackup.AddString(item.digest)
		uploadMu.Unlock()
		if dupInBatch {
			outcomes[idx] = uploadOutcome{reused: true, bytes: uint64(len(item.data))}
			return nil
		}

		info, err := a.store.Head(uctx, bKey)
		if err != nil {
			if !errors.Is(err, ErrNotFound) {
				return fmt.Errorf("pitr: head blob %q: %w", bKey, err)
			}
			if err := putObjectWithSHA256(uctx, a.store, bKey, item.data, item.digest); err != nil {
				return fmt.Errorf("pitr: put blob %q: %w", bKey, err)
			}
			outcomes[idx] = uploadOutcome{reused: false, bytes: uint64(len(item.data))}
			return nil
		}
		if info.Size != int64(len(item.data)) || (isValidSHA256Hex(info.ETag) && info.ETag != item.digest) {
			if err := putObjectWithSHA256(uctx, a.store, bKey, item.data, item.digest); err != nil {
				return fmt.Errorf("pitr: repair blob %q: %w", bKey, err)
			}
			outcomes[idx] = uploadOutcome{reused: false, bytes: uint64(len(item.data))}
			return nil
		}
		outcomes[idx] = uploadOutcome{reused: true, bytes: uint64(len(item.data))}
		return nil
	}

	concurrency := a.maxConcurrency
	if concurrency <= 1 || len(prepared) <= 1 {
		for i := range prepared {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if err := uploadOne(ctx, i); err != nil {
				return nil, err
			}
		}
	} else {
		if concurrency > len(prepared) {
			concurrency = len(prepared)
		}
		workerCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		jobs := make(chan int, len(prepared))
		for i := range prepared {
			jobs <- i
		}
		close(jobs)
		var errMu sync.Mutex
		var firstErr error
		var wg sync.WaitGroup
		wg.Add(concurrency)
		for range concurrency {
			go func() {
				defer wg.Done()
				for idx := range jobs {
					if err := workerCtx.Err(); err != nil {
						errMu.Lock()
						if firstErr == nil {
							firstErr = err
						}
						errMu.Unlock()
						return
					}
					if err := uploadOne(workerCtx, idx); err != nil {
						errMu.Lock()
						if firstErr == nil {
							firstErr = err
							cancel()
						}
						errMu.Unlock()
						return
					}
				}
			}()
		}
		wg.Wait()
		if firstErr != nil {
			return nil, firstErr
		}
	}

	var reusedCount, newCount, savedBytes uint64
	for _, out := range outcomes {
		if out.reused {
			reusedCount++
			savedBytes += out.bytes
		} else {
			newCount++
		}
	}

	manifest := &BaseBackupManifest{
		Version:           manifestFormatVersion,
		BackupID:          backupID,
		BaseLSN:           baseLSN,
		TimestampUnixNano: timestampUnixNano,
		BaseBackupID:      baseBackupID,
		ParentBackupID:    parentBackupID,
		ChainDepth:        chainDepth,
		ReusedChunkCount:  reusedCount,
		NewChunkCount:     newCount,
		SavedBytes:        savedBytes,
		Artifacts:         manifestArtifacts,
	}
	raw, err := MarshalBaseBackupManifest(manifest)
	if err != nil {
		return nil, err
	}

	if existing, err := a.store.Get(ctx, mKey); err == nil {
		if bytes.Equal(existing, raw) {
			return manifest, nil
		}
		if decoded, decErr := UnmarshalBaseBackupManifest(existing); decErr == nil && manifestsLogicallyEqual(decoded, manifest) {
			return decoded, nil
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

func manifestsLogicallyEqual(a, b *BaseBackupManifest) bool {
	if a == nil || b == nil {
		return false
	}
	if a.Version != b.Version || a.BackupID != b.BackupID || a.BaseLSN != b.BaseLSN ||
		a.TimestampUnixNano != b.TimestampUnixNano || a.BaseBackupID != b.BaseBackupID ||
		a.ParentBackupID != b.ParentBackupID || a.ChainDepth != b.ChainDepth ||
		len(a.Artifacts) != len(b.Artifacts) {
		return false
	}
	for i := range a.Artifacts {
		if a.Artifacts[i] != b.Artifacts[i] {
			return false
		}
	}
	return true
}

type manifestIndex struct {
	byID      bytemap.Table[uint32]
	manifests []loadedManifest
}

func buildManifestIndex(manifests []loadedManifest) manifestIndex {
	idx := manifestIndex{manifests: manifests}
	if len(manifests) > 0 {
		idx.byID.Reserve(len(manifests))
		for i, m := range manifests {
			idx.byID.PutString(m.manifest.BackupID, uint32(i))
		}
	}
	return idx
}

func (idx *manifestIndex) get(backupID string) (*BaseBackupManifest, bool) {
	pos, ok := idx.byID.GetString(backupID)
	if !ok {
		return nil, false
	}
	return idx.manifests[pos].manifest, true
}

func (idx *manifestIndex) getPos(backupID string) (int, bool) {
	pos, ok := idx.byID.GetString(backupID)
	if !ok {
		return 0, false
	}
	return int(pos), true
}

func resolveManifestChainRoot(m *BaseBackupManifest, idx *manifestIndex) (*BaseBackupManifest, error) {
	var visited bytemap.Set
	cur := m
	for {
		if !visited.AddString(cur.BackupID) {
			return nil, fmt.Errorf("%w: cycle in incremental backup chain at %q", ErrInvalidChain, cur.BackupID)
		}
		if cur.ChainDepth == 0 {
			return cur, nil
		}
		parent, ok := idx.get(cur.ParentBackupID)
		if !ok {
			return nil, fmt.Errorf("%w: backup %q references missing parent %q", ErrInvalidChain, cur.BackupID, cur.ParentBackupID)
		}
		if cur.ChainDepth != parent.ChainDepth+1 {
			return nil, fmt.Errorf("%w: backup %q chain depth %d != parent %q depth+1 (%d)",
				ErrInvalidChain, cur.BackupID, cur.ChainDepth, parent.BackupID, parent.ChainDepth+1)
		}
		if cur.BaseLSN < parent.BaseLSN {
			return nil, fmt.Errorf("%w: backup %q base LSN %d precedes parent %q base LSN %d",
				ErrInvalidChain, cur.BackupID, cur.BaseLSN, parent.BackupID, parent.BaseLSN)
		}
		if parent.ChainDepth > 0 && cur.BaseBackupID != parent.BaseBackupID {
			return nil, fmt.Errorf("%w: backup %q base_backup_id %q != parent %q base_backup_id %q",
				ErrInvalidChain, cur.BackupID, cur.BaseBackupID, parent.BackupID, parent.BaseBackupID)
		}
		if parent.ChainDepth == 0 && cur.BaseBackupID != parent.BackupID {
			return nil, fmt.Errorf("%w: backup %q base_backup_id %q != root %q",
				ErrInvalidChain, cur.BackupID, cur.BaseBackupID, parent.BackupID)
		}
		cur = parent
	}
}

// NextChainState returns the expected next segment ID, next first LSN, and previous
// segment SHA-256 for callers building the next chained WAL segment.
func (a *Archiver) NextChainState(ctx context.Context) (nextSegmentID uint64, nextFirstLSN uint64, prevSHA [32]byte, err error) {
	if err := ctx.Err(); err != nil {
		return 0, 0, [32]byte{}, err
	}
	hasLast, lastHeader, lastSHA256, err := a.ensureChainLoaded(ctx)
	if err != nil {
		return 0, 0, [32]byte{}, err
	}
	if !hasLast {
		return 1, 1, [32]byte{}, nil
	}
	return lastHeader.SegmentID + 1, lastHeader.LastLSN + 1, lastSHA256, nil
}

// ArchiveWALSegment verifies and stores a binary WAL segment, enforcing strict
// monotonic LSN continuity (FirstLSN == prev.LastLSN + 1) and cryptographic
// PrevSegmentSHA256 chaining. Re-archiving an identical segment (same key and
// SHA-256) succeeds idempotently.
func (a *Archiver) ArchiveWALSegment(ctx context.Context, encodedSegment []byte) (SegmentHeader, [32]byte, error) {
	if err := ctx.Err(); err != nil {
		return SegmentHeader{}, [32]byte{}, err
	}

	// Validate the binary header + trailing SHA-256 and compute the full-object
	// SHA-256 in a single pass without decompressing or holding a.mu.
	hdr, sum, fullSum, err := decodeSegmentHeaderWithFullSHA(encodedSegment)
	if err != nil {
		return SegmentHeader{}, [32]byte{}, err
	}

	// Serialize concurrent archival attempts for the same FirstLSN without holding
	// a.mu across waits or object-store I/O, preventing conflicting writes or
	// overlapping LSN ranges from racing past Head/chain checks.
	releaseSlot, err := a.acquireFirstLSNSlot(ctx, hdr.FirstLSN)
	if err != nil {
		return SegmentHeader{}, [32]byte{}, err
	}
	defer releaseSlot()

	hasLast, lastHeader, lastSHA256, err := a.ensureChainLoaded(ctx)
	if err != nil {
		return SegmentHeader{}, [32]byte{}, err
	}

	segKey := walSegmentObjectKey(hdr.FirstLSN, hdr.LastLSN, hdr.SegmentID)
	fullSumHex := hex.EncodeToString(fullSum[:])

	// Check for idempotent retry or conflict via Head (avoiding full object download).
	info, err := a.store.Head(ctx, segKey)
	if err == nil {
		if info.Size != int64(len(encodedSegment)) {
			return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: segment %q already exists with different size (%d != %d)", ErrConflict, segKey, info.Size, len(encodedSegment))
		}
		if isValidSHA256Hex(info.ETag) {
			if info.ETag == fullSumHex {
				return hdr, sum, nil
			}
			return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: segment %q already exists with different sha256", ErrConflict, segKey)
		}
		if hasLast && lastHeader.SegmentID == hdr.SegmentID && lastHeader.FirstLSN == hdr.FirstLSN && lastHeader.LastLSN == hdr.LastLSN {
			if lastSHA256 == sum {
				return hdr, sum, nil
			}
			return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: segment %q already exists with different sha256", ErrConflict, segKey)
		}
		// Rare cross-archiver retry/conflict where ETag does not carry SHA-256:
		// fall back to Get to verify exact segment checksum fail-closed.
		existing, getErr := a.store.Get(ctx, segKey)
		if getErr != nil {
			return SegmentHeader{}, [32]byte{}, fmt.Errorf("pitr: read existing segment %q: %w", segKey, getErr)
		}
		_, existingSum, decErr := decodeSegmentHeader(existing)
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
	if hasLast {
		if hdr.FirstLSN != lastHeader.LastLSN+1 {
			return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: expected FirstLSN=%d, got %d", ErrLSNGap, lastHeader.LastLSN+1, hdr.FirstLSN)
		}
		if hdr.PrevSegmentSHA256 != lastSHA256 {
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

	if err := putObjectWithSHA256(ctx, a.store, segKey, encodedSegment, fullSumHex); err != nil {
		return SegmentHeader{}, [32]byte{}, fmt.Errorf("pitr: put wal segment %q: %w", segKey, err)
	}

	a.mu.Lock()
	if !a.hasLast || hdr.LastLSN > a.lastHeader.LastLSN {
		a.hasLast = true
		a.lastHeader = hdr
		a.lastSHA256 = sum
	}
	a.mu.Unlock()
	return hdr, sum, nil
}

func (a *Archiver) acquireFirstLSNSlot(ctx context.Context, firstLSN uint64) (func(), error) {
	for {
		a.mu.Lock()
		if a.inFlightFirstLSN == nil {
			a.inFlightFirstLSN = make(map[uint64]chan struct{})
		}
		waitCh, busy := a.inFlightFirstLSN[firstLSN]
		if !busy {
			done := make(chan struct{})
			a.inFlightFirstLSN[firstLSN] = done
			a.mu.Unlock()
			return func() {
				a.mu.Lock()
				delete(a.inFlightFirstLSN, firstLSN)
				close(done)
				a.mu.Unlock()
			}, nil
		}
		a.mu.Unlock()

		select {
		case <-waitCh:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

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

func (a *Archiver) ensureChainLoaded(ctx context.Context) (hasLast bool, lastHeader SegmentHeader, lastSHA256 [32]byte, err error) {
	a.mu.Lock()
	if a.initialized {
		hasLast = a.hasLast
		lastHeader = a.lastHeader
		lastSHA256 = a.lastSHA256
		a.mu.Unlock()
		return hasLast, lastHeader, lastSHA256, nil
	}
	a.mu.Unlock()

	objs, err := a.store.List(ctx, prefixWAL)
	if err != nil {
		return false, SegmentHeader{}, [32]byte{}, fmt.Errorf("pitr: list existing wal segments: %w", err)
	}
	var loadedHasLast bool
	var loadedHeader SegmentHeader
	var loadedSHA [32]byte
	if len(objs) > 0 {
		// Objects are sorted lexicographically by FirstLSN; the last entry is the latest segment.
		lastKey := objs[len(objs)-1].Key
		raw, err := a.store.Get(ctx, lastKey)
		if err != nil {
			return false, SegmentHeader{}, [32]byte{}, fmt.Errorf("pitr: load latest wal segment %q: %w", lastKey, err)
		}
		hdr, sum, err := decodeSegmentHeader(raw)
		if err != nil {
			return false, SegmentHeader{}, [32]byte{}, fmt.Errorf("pitr: verify latest wal segment %q: %w", lastKey, err)
		}
		loadedHasLast = true
		loadedHeader = hdr
		loadedSHA = sum
	}

	a.mu.Lock()
	if !a.initialized {
		a.initialized = true
		a.hasLast = loadedHasLast
		a.lastHeader = loadedHeader
		a.lastSHA256 = loadedSHA
	}
	hasLast = a.hasLast
	lastHeader = a.lastHeader
	lastSHA256 = a.lastSHA256
	a.mu.Unlock()
	return hasLast, lastHeader, lastSHA256, nil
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

// RecoveryResult summarizes a completed PITR recovery. RecoveredTimestampUnixNano
// is the archive timestamp of the last replayed record (or of the base backup
// when no record was replayed).
type RecoveryResult struct {
	BackupID                   string
	BaseLSN                    uint64
	RecoveredLSN               uint64
	RecoveredTimestampUnixNano int64
	SegmentsReplayed           int
	RecordsReplayed            int64
}

func formatRecoveryTime(ns int64) string {
	return time.Unix(0, ns).UTC().Format(time.RFC3339Nano)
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
			lastKey := walObjs[len(walObjs)-1].Key
			_, lastLSN, _, keyOK := parseWALSegmentObjectKey(lastKey)
			if !keyOK {
				lastHdr, err := readSegmentHeaderFromStore(ctx, r.store, lastKey)
				if err != nil {
					return RecoveryResult{}, err
				}
				lastLSN = lastHdr.LastLSN
			}
			if lastLSN < target.LSN {
				return RecoveryResult{}, fmt.Errorf("%w: target LSN %d exceeds archive LSN %d", ErrTargetOutOfRange, target.LSN, lastLSN)
			}
		}
		if target.Kind == TargetKindTime {
			latest := selected.manifest.TimestampUnixNano
			if len(walObjs) > 0 {
				lastHdr, err := readSegmentHeaderFromStore(ctx, r.store, walObjs[len(walObjs)-1].Key)
				if err != nil {
					return RecoveryResult{}, err
				}
				latest = max(latest, lastHdr.MaxTimestamp)
			}
			if target.TimestampUnixNano > latest {
				return RecoveryResult{}, fmt.Errorf("%w: target time %s is after the latest archived record; the latest recoverable time is %s",
					ErrTargetOutOfRange, formatRecoveryTime(target.TimestampUnixNano), formatRecoveryTime(latest))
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
		BackupID:                   selected.manifest.BackupID,
		BaseLSN:                    selected.manifest.BaseLSN,
		RecoveredLSN:               selected.manifest.BaseLSN,
		RecoveredTimestampUnixNano: selected.manifest.TimestampUnixNano,
	}
	tracker := newContinuityTracker()
	var lastTimestamp int64

	// If recovering to exact BaseLSN, no WAL replay beyond BaseLSN is needed.
	if target.Kind == TargetKindLSN && target.LSN == selected.manifest.BaseLSN {
		return res, nil
	}

	if len(walObjs) == 0 {
		return res, nil
	}

	decoder := getPooledDecoder()
	defer putPooledDecoder(decoder)
	var prevHdr SegmentHeader
	var prevSHA [32]byte
	hasPrev := false
	bridgedBase := false
	stopped := false

	for _, obj := range walObjs {
		if err := ctx.Err(); err != nil {
			return RecoveryResult{}, err
		}

		// Parse (FirstLSN, LastLSN, SegmentID) from object key to skip segments
		// entirely at or before BaseLSN without downloading or hashing them.
		keyFirst, keyLast, keySegID, keyOK := parseWALSegmentObjectKey(obj.Key)
		if keyOK && keyLast <= selected.manifest.BaseLSN {
			continue
		}

		raw, err := r.store.Get(ctx, obj.Key)
		if err != nil {
			return RecoveryResult{}, fmt.Errorf("pitr: read wal segment %q: %w", obj.Key, err)
		}

		// Verify header and SHA-256 exactly ONCE per segment.
		hdr, sum, err := decoder.DecodeHeader(raw)
		if err != nil {
			return RecoveryResult{}, fmt.Errorf("pitr: segment %q: %w", obj.Key, err)
		}
		if keyOK && (hdr.FirstLSN != keyFirst || hdr.LastLSN != keyLast || hdr.SegmentID != keySegID) {
			return RecoveryResult{}, fmt.Errorf("%w: segment %q key metadata (%d,%d,%d) != header (%d,%d,%d)",
				ErrCorrupted, obj.Key, keyFirst, keyLast, keySegID, hdr.FirstLSN, hdr.LastLSN, hdr.SegmentID)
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

		// Skip segments entirely at or before BaseLSN (fallback when key did not parse).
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
		err = decoder.decodePayload(raw, hdr, func(rec WALRecord) error {
			if rec.LSN <= selected.manifest.BaseLSN {
				return nil
			}
			if stopped {
				// Keep letting decodePayload validate remaining records in this segment fail-closed.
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
			gap, gapErr := tracker.observe(rec)
			if gapErr != nil {
				return gapErr
			}
			if gap != nil {
				return gapError(gap, selected.manifest.BaseLSN)
			}
			lastTimestamp = rec.TimestampUnixNano
			if recordHandler != nil {
				if err := recordHandler(rec); err != nil {
					return err
				}
			}
			res.RecoveredLSN = rec.LSN
			res.RecoveredTimestampUnixNano = lastTimestamp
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

type loadedManifest struct {
	key      string
	manifest *BaseBackupManifest
}

func readSegmentHeaderFromStore(ctx context.Context, store ObjectStore, key string) (SegmentHeader, error) {
	raw, err := store.Get(ctx, key)
	if err != nil {
		return SegmentHeader{}, fmt.Errorf("pitr: read latest wal segment %q: %w", key, err)
	}
	hdr, _, err := decodeSegmentHeader(raw)
	if err != nil {
		return SegmentHeader{}, fmt.Errorf("pitr: segment %q: %w", key, err)
	}
	return hdr, nil
}

func sortManifests(manifests []loadedManifest) {
	sort.Slice(manifests, func(i, j int) bool {
		if manifests[i].manifest.BaseLSN != manifests[j].manifest.BaseLSN {
			return manifests[i].manifest.BaseLSN < manifests[j].manifest.BaseLSN
		}
		if manifests[i].manifest.TimestampUnixNano != manifests[j].manifest.TimestampUnixNano {
			return manifests[i].manifest.TimestampUnixNano < manifests[j].manifest.TimestampUnixNano
		}
		return manifests[i].manifest.BackupID < manifests[j].manifest.BackupID
	})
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
	sortManifests(manifests)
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
