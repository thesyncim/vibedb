package pitr

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"sync"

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
