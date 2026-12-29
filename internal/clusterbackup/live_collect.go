package clusterbackup

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
)

const liveCollectMaxWorkers = 8

type LiveArtifactExporter interface {
	Export(context.Context, LiveRequest, io.Writer) (GroupCut, error)
}

type LiveArtifactSource struct {
	Group        raftmember.GroupKey
	SourceMember uint64
	Exporter     LiveArtifactExporter
}

type sharedBoundedArtifactWriter struct {
	repo          *BackupRepository
	destination   io.Writer
	digest        hash.Hash
	written       uint64
	maxArtifact   uint64
	reservedTotal *atomic.Int64
	boundErr      error
}

func (writer *sharedBoundedArtifactWriter) Write(raw []byte) (int, error) {
	if len(raw) == 0 {
		return 0, nil
	}
	want := uint64(len(raw))
	if want > writer.maxArtifact-writer.written {
		writer.boundErr = ErrBound
		return 0, ErrBound
	}
	if err := writer.repo.reserveStagedBytes(want); err != nil {
		if errors.Is(err, ErrBound) {
			writer.boundErr = err
		}
		return 0, err
	}
	writer.reservedTotal.Add(int64(want))
	n, err := writer.destination.Write(raw)
	if n > 0 {
		writer.written += uint64(n)
		_, _ = writer.digest.Write(raw[:n])
	}
	if uint64(n) < want {
		unused := want - uint64(n)
		writer.reservedTotal.Add(-int64(unused))
		writer.repo.releaseStagedBytes(unused)
	}
	return n, err
}

// CertifyCuts decides, after every group is exported and before anything is
// published, whether the exported vector may be certified. An error discards
// every draft and publishes nothing.
type CertifyCuts func(context.Context, []GroupCut) error

type liveCollectCommitOptions struct {
	// extraReservedBytes reserves deterministic metadata bytes (such as the
	// consistent HLC sidecar) upfront before any shard export begins.
	extraReservedBytes uint64

	// checkExisting validates an already-published record matching operation
	// (invoked with r.mu held).
	checkExisting func(record backupRecord) error

	// prepareSidecar builds and verifies the consistency sidecar bytes outside
	// r.mu after all shards are exported, certified, and Certify() succeeds.
	prepareSidecar func(cert Certificate) (raw []byte, snapshotTimestamp hlc.Timestamp, err error)
}

// CollectLive streams a complete catalog inventory directly into isolated
// repository drafts concurrently outside the repository write lock, avoiding a
// second staging copy and keeping List/Stats/OpenBackupArtifact unblocked while
// shards stream. Certificate publication remains the only commit point. A crash
// before it leaves drafts that recover removes; a crash after it is handled by
// the ordinary exact artifact-set recovery. certify runs once over the complete
// exported vector in deterministic catalog order before certification.
func (r *BackupRepository) CollectLive(ctx context.Context, operation [sha256.Size]byte,
	authority CatalogCut, sources []LiveArtifactSource, certify CertifyCuts,
) (Certificate, error) {
	return r.collectLiveInternal(ctx, operation, authority, sources, certify, liveCollectCommitOptions{
		checkExisting: func(record backupRecord) error {
			_, consistent, err := r.verifyConsistentSidecarLocked(record)
			if err != nil {
				return err
			}
			if consistent {
				return ConsistentBackupModeError(operation)
			}
			return nil
		},
	})
}

func (r *BackupRepository) collectLiveInternal(ctx context.Context, operation [sha256.Size]byte,
	authority CatalogCut, sources []LiveArtifactSource, certify CertifyCuts,
	opts liveCollectCommitOptions,
) (Certificate, error) {
	if r == nil || ctx == nil || certify == nil || operation == ([sha256.Size]byte{}) || len(sources) == 0 ||
		len(sources) != len(authority.Groups) || len(sources) > AbsoluteMaxGroupCuts {
		return Certificate{}, ErrCatalogCut
	}
	certificateBytes := uint64(HeaderBytes + len(sources)*GroupCutBytes + TrailerBytes)
	if opts.extraReservedBytes > math.MaxUint64-certificateBytes {
		return Certificate{}, ErrBound
	}
	fixedOverhead := certificateBytes + opts.extraReservedBytes

	// Phase 1: check repository state, idempotent existing publication, source
	// validity, and reserve fixed metadata overhead under brief r.mu.Lock().
	r.mu.Lock()
	if r.closed || r.failed {
		r.mu.Unlock()
		return Certificate{}, ErrRepository
	}
	if existing, found, err := r.matchPublishedOperationLocked(operation, authority, opts.checkExisting); err != nil {
		r.mu.Unlock()
		return Certificate{}, err
	} else if found {
		r.mu.Unlock()
		return existing, nil
	}
	for index, source := range sources {
		if source.Exporter == nil || source.SourceMember == 0 || source.Group != authority.Groups[index] {
			r.mu.Unlock()
			return Certificate{}, ErrCatalogCut
		}
	}
	if r.recordCountLocked() >= r.limits.MaxBackups || len(sources) > r.limits.MaxArtifacts-r.artifacts {
		r.mu.Unlock()
		return Certificate{}, ErrBound
	}
	usedDisk := r.diskBytes + r.stagedDiskBytes
	if usedDisk > r.limits.MaxDiskBytes || fixedOverhead > r.limits.MaxDiskBytes-usedDisk ||
		r.limits.MaxDiskBytes-usedDisk-fixedOverhead < uint64(len(sources)) {
		r.mu.Unlock()
		return Certificate{}, ErrBound
	}
	r.stagedDiskBytes += fixedOverhead
	r.mu.Unlock()

	draftID := r.nextDraftID(operation)
	var reservedBytes atomic.Int64
	reservedBytes.Store(int64(fixedOverhead))
	cleanup := true
	defer func() {
		if cleanup {
			r.cleanupLiveDrafts(draftID, len(sources))
			if rem := reservedBytes.Swap(0); rem > 0 {
				r.releaseStagedBytes(uint64(rem))
			}
		}
	}()

	if cause := context.Cause(ctx); cause != nil {
		return Certificate{}, cause
	}

	// Phase 2: stream every shard into its own isolated draft file concurrently
	// outside r.mu.Lock(), preserving deterministic manifest index ordering.
	cuts := make([]GroupCut, len(sources))
	var artifactBytes atomic.Uint64
	workers := min(len(sources), liveCollectMaxWorkers)
	if err := runWorkers(ctx, len(sources), workers, func(exportCtx context.Context, index int) error {
		source := sources[index]
		file, err := r.openLiveDraft(draftID, index)
		if err != nil {
			return err
		}
		writer := &sharedBoundedArtifactWriter{
			repo:          r,
			destination:   file,
			digest:        sha256.New(),
			maxArtifact:   r.limits.MaxArtifactBytes,
			reservedTotal: &reservedBytes,
		}
		var cut GroupCut
		var exportErr error
		for busy := 0; ; busy++ {
			cut, exportErr = source.Exporter.Export(exportCtx, LiveRequest{
				Operation:    operation,
				Group:        source.Group,
				SourceMember: source.SourceMember,
			}, writer)
			// A shard whose stream slots are all in use refuses before any
			// artifact byte; wait for a slot rather than fail the backup.
			if !errors.Is(exportErr, ErrSourceBusy) || writer.written != 0 || writer.boundErr != nil {
				break
			}
			if waitErr := waitSourceSlot(exportCtx, busy); waitErr != nil {
				exportErr = waitErr
				break
			}
		}
		syncErr := file.Sync()
		closeErr := file.Close()
		var digest [sha256.Size]byte
		copy(digest[:], writer.digest.Sum(nil))
		// Report the cause alone, on one line: a repository bound first, then
		// the source's own refusal, then local draft I/O. Evidence mismatch
		// is the reason only when the export itself reported success.
		for _, cause := range [...]error{writer.boundErr, exportErr, syncErr, closeErr} {
			if cause != nil {
				return fmt.Errorf("%w (group %d of %d)", cause, index+1, len(sources))
			}
		}
		if cut.Group != source.Group || cut.SourceMember != source.SourceMember ||
			cut.ArtifactBytes != writer.written || cut.ArtifactHash != digest || !cut.Valid() {
			return fmt.Errorf("%w: group %d of %d returned a cut for %d bytes that does not match the %d bytes streamed",
				ErrArtifactEvidence, index+1, len(sources), cut.ArtifactBytes, writer.written)
		}
		cuts[index] = cut
		artifactBytes.Add(writer.written)
		return nil
	}); err != nil {
		return Certificate{}, err
	}
	if cause := context.Cause(ctx); cause != nil {
		return Certificate{}, cause
	}

	if err := certify(ctx, cuts); err != nil {
		return Certificate{}, err
	}
	certificate, err := Certify(operation, authority, cuts)
	if err != nil {
		return Certificate{}, err
	}
	raw, err := AppendCertificate(nil, certificate)
	if err != nil {
		return Certificate{}, err
	}
	var (
		sidecarRaw        []byte
		sidecarSnapshotTS hlc.Timestamp
	)
	if opts.prepareSidecar != nil {
		sidecarRaw, sidecarSnapshotTS, err = opts.prepareSidecar(certificate)
		if err != nil {
			return Certificate{}, err
		}
		if uint64(len(sidecarRaw)) != opts.extraReservedBytes {
			return Certificate{}, ErrRepository
		}
	}

	// Phase 3: atomically promote staged drafts, write/fsync any consistency
	// sidecar BEFORE certificate rename, and commit c-<digest> under r.mu.Lock().
	committedCert, committed, err := r.commitLiveTable(
		draftID, operation, authority, certificate, raw,
		artifactBytes.Load(), sidecarRaw, sidecarSnapshotTS,
		&reservedBytes, opts.checkExisting,
	)
	if committed {
		cleanup = false
	}
	if err != nil {
		return Certificate{}, err
	}
	return committedCert, nil
}

func (r *BackupRepository) openLiveDraft(draftID [sha256.Size]byte, index int) (*os.File, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed || r.failed {
		return nil, ErrRepository
	}
	return openBackupRegular(r.root, liveDraftName(draftID, index),
		os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
}

func (r *BackupRepository) cleanupLiveDrafts(draftID [sha256.Size]byte, count int) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed || r.root == nil {
		return
	}
	removed := false
	for index := range count {
		if err := r.root.Remove(liveDraftName(draftID, index)); err == nil {
			removed = true
		}
	}
	if removed {
		_ = syncBackupRoot(r.root)
	}
}

func (r *BackupRepository) matchPublishedOperationLocked(
	operation [sha256.Size]byte,
	authority CatalogCut,
	checkExisting func(backupRecord) error,
) (Certificate, bool, error) {
	slot, matches := r.findRecordByOperationLocked(operation)
	if matches == 0 {
		return Certificate{}, false, nil
	}
	record := r.records[slot]
	if record.certificate.CatalogGeneration != authority.Generation ||
		record.certificate.CatalogDigest != authority.Digest ||
		record.certificate.PolicyGeneration != authority.PolicyGeneration {
		return Certificate{}, false, ErrCatalogCut
	}
	if checkExisting != nil {
		if err := checkExisting(record); err != nil {
			return Certificate{}, false, err
		}
	}
	return cloneCertificate(record.certificate), true, nil
}

func (r *BackupRepository) commitLiveTable(
	draftID [sha256.Size]byte,
	operation [sha256.Size]byte,
	authority CatalogCut,
	certificate Certificate,
	raw []byte,
	artifactBytes uint64,
	sidecarRaw []byte,
	sidecarSnapshotTS hlc.Timestamp,
	reservedBytes *atomic.Int64,
	checkExisting func(backupRecord) error,
) (Certificate, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.failed {
		return Certificate{}, false, ErrRepository
	}
	if existing, found, err := r.matchPublishedOperationLocked(operation, authority, checkExisting); err != nil {
		return Certificate{}, false, err
	} else if found {
		return existing, false, nil
	}
	if r.recordIdx.Has(certificate.Digest[:]) {
		return Certificate{}, false, ErrRepository
	}
	groupCount := len(certificate.Groups)
	if r.recordCountLocked() >= r.limits.MaxBackups || groupCount > r.limits.MaxArtifacts-r.artifacts {
		return Certificate{}, false, ErrBound
	}
	totalBytes := artifactBytes + uint64(len(raw)) + uint64(len(sidecarRaw))
	if totalBytes > r.limits.MaxDiskBytes-r.diskBytes {
		return Certificate{}, false, ErrBound
	}

	innerCleanup := true
	committedDigest := certificate.Digest
	defer func() {
		if innerCleanup {
			for index := range groupCount {
				_ = r.root.Remove(liveDraftName(draftID, index))
				_ = r.root.Remove(artifactName(committedDigest, index))
			}
			if len(sidecarRaw) != 0 {
				sidecarName := consistentSidecarName(committedDigest)
				_ = r.root.Remove(sidecarName + ".tmp")
				_ = r.root.Remove(sidecarName)
			}
			_ = r.root.Remove(certificateTempName(committedDigest))
			_ = syncBackupRoot(r.root)
		}
	}()

	for index := range groupCount {
		if err := replaceBackupEntry(r.root, liveDraftName(draftID, index),
			artifactName(certificate.Digest, index)); err != nil {
			return Certificate{}, false, err
		}
	}
	if len(sidecarRaw) != 0 {
		if err := r.injectFault(faultBeforeSidecarWrite); err != nil {
			return Certificate{}, false, err
		}
		scName := consistentSidecarName(certificate.Digest)
		if err := publishAtomicFile(r.root, scName+".tmp", scName, sidecarRaw, false, false); err != nil {
			return Certificate{}, false, err
		}
	}
	renamed, err := r.commitCertificateLocked(certificate.Digest, raw, len(sidecarRaw) != 0)
	if renamed {
		innerCleanup = false
		if rem := reservedBytes.Swap(0); rem > 0 {
			r.releaseStagedBytesLocked(uint64(rem))
		}
	}
	if err != nil {
		return Certificate{}, renamed, err
	}
	if err = r.finalizeCertificateCommitLocked(); err != nil {
		return Certificate{}, true, err
	}
	stored := cloneCertificate(certificate)
	r.recordPutLocked(certificate.Digest, backupRecord{
		certificate:       stored,
		rawBytes:          totalBytes,
		sidecarBytes:      uint64(len(sidecarRaw)),
		consistent:        len(sidecarRaw) != 0,
		snapshotTimestamp: sidecarSnapshotTS,
	})
	r.artifacts += groupCount
	r.diskBytes += totalBytes
	return cloneCertificate(stored), true, nil
}

const (
	sourceSlotInitialWait = 2 * time.Millisecond
	sourceSlotMaxWait     = 250 * time.Millisecond
)

// waitSourceSlot paces retries against a shard whose backup stream slots are
// busy: exponential from sourceSlotInitialWait to sourceSlotMaxWait, with
// jitter so waiters on one shard spread out. Only ctx bounds the wait, so the
// coordinator's concurrency adapts to whatever the shard admits.
func waitSourceSlot(ctx context.Context, attempt int) error {
	wait := sourceSlotMaxWait
	if attempt < 8 {
		wait = min(sourceSlotInitialWait<<attempt, sourceSlotMaxWait)
	}
	wait = wait/2 + rand.N(wait/2+1)
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-timer.C:
		return nil
	}
}
