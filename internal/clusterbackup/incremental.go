package clusterbackup

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

// BackupPublishOptions configures content-addressed chunk deduplication,
// incremental parent chaining, LZ4 chunk compression, and transfer I/O
// controls (concurrency, rate limiting, retries, and resumable checkpoints).
type BackupPublishOptions struct {
	// ParentBackupID is the certificate digest of the immediate parent backup
	// for an incremental backup. Leave zero for a full chunked backup.
	ParentBackupID [sha256.Size]byte
	// ChunkBytes controls the content-addressed chunk size (0 uses
	// DefaultDedupChunkBytes = 64 KiB).
	ChunkBytes int
	// CompressLZ4 enables deterministic per-chunk LZ4 block compression when it
	// reduces on-disk chunk size.
	CompressLZ4 bool
	// IO configures concurrency, bandwidth throttling, retries, and resumable
	// checkpointing.
	IO TransferOptions
}

// PublishBackup publishes a full (ParentBackupID == zero) or incremental
// (ParentBackupID != zero) content-addressed chunked backup into the
// repository, skipping re-writes of identical chunks while recording exact
// provenance and deduplication metrics in the canonical Certificate.
func (r *BackupRepository) PublishBackup(
	ctx context.Context,
	operation [sha256.Size]byte,
	authority CatalogCut,
	cuts []GroupCut,
	artifacts []ArtifactInput,
	opts BackupPublishOptions,
) (Certificate, error) {
	if r == nil || ctx == nil {
		return Certificate{}, ErrRepository
	}
	if cause := context.Cause(ctx); cause != nil {
		return Certificate{}, cause
	}
	if operation == ([sha256.Size]byte{}) || len(cuts) == 0 || len(cuts) != len(authority.Groups) ||
		len(artifacts) != len(cuts) || len(cuts) > AbsoluteMaxGroupCuts {
		return Certificate{}, ErrCatalogCut
	}
	chunkBytes, err := normalizeDedupChunkBytes(opts.ChunkBytes)
	if err != nil {
		return Certificate{}, err
	}

	sources := make([]LiveArtifactSource, len(cuts))
	for i, cut := range cuts {
		if !cut.Valid() || cut.Group != authority.Groups[i] {
			return Certificate{}, ErrCatalogCut
		}
		artInput := artifacts[i]
		expectedCut := cut
		sources[i] = LiveArtifactSource{
			Group:        cut.Group,
			SourceMember: cut.SourceMember,
			Exporter: publishReaderExporter{
				cut:   expectedCut,
				input: artInput,
			},
		}
	}
	return r.collectChunked(ctx, operation, authority, sources, func(context.Context, []GroupCut) error { return nil }, opts, chunkBytes, cuts)
}

type publishReaderExporter struct {
	cut   GroupCut
	input ArtifactInput
}

func (e publishReaderExporter) Export(ctx context.Context, req LiveRequest, dst io.Writer) (GroupCut, error) {
	if e.input.Reader == nil {
		return GroupCut{}, ErrArtifactEvidence
	}
	if seeker, ok := e.input.Reader.(io.Seeker); ok {
		if _, err := seeker.Seek(0, io.SeekStart); err != nil {
			return GroupCut{}, err
		}
	}
	written, err := copyExact(dst, ThrottleReader(ctx, e.input.Reader, nil), e.cut.ArtifactBytes)
	if err != nil || written != e.cut.ArtifactBytes {
		return GroupCut{}, errors.Join(ErrArtifactEvidence, err)
	}
	return e.cut, nil
}

// CollectIncrementalLive streams a complete catalog inventory from live shard
// exporters into content-addressed deduplicated chunks with bounded
// concurrency, token-bucket bandwidth throttling, idempotent exponential-backoff
// retries, and optional atomic resumable checkpoints.
func (r *BackupRepository) CollectIncrementalLive(
	ctx context.Context,
	operation [sha256.Size]byte,
	authority CatalogCut,
	sources []LiveArtifactSource,
	certify CertifyCuts,
	opts BackupPublishOptions,
) (Certificate, error) {
	if r == nil || ctx == nil || certify == nil {
		return Certificate{}, ErrRepository
	}
	if cause := context.Cause(ctx); cause != nil {
		return Certificate{}, cause
	}
	if operation == ([sha256.Size]byte{}) || len(sources) == 0 ||
		len(sources) != len(authority.Groups) || len(sources) > AbsoluteMaxGroupCuts {
		return Certificate{}, ErrCatalogCut
	}
	chunkBytes, err := normalizeDedupChunkBytes(opts.ChunkBytes)
	if err != nil {
		return Certificate{}, err
	}
	return r.collectChunked(ctx, operation, authority, sources, certify, opts, chunkBytes, nil)
}

func (r *BackupRepository) collectChunked(
	ctx context.Context,
	operation [sha256.Size]byte,
	authority CatalogCut,
	sources []LiveArtifactSource,
	certify CertifyCuts,
	opts BackupPublishOptions,
	chunkBytes int,
	knownCuts []GroupCut,
) (Certificate, error) {
	if authority.Generation == 0 || authority.Digest == ([sha256.Size]byte{}) || authority.PolicyGeneration == 0 {
		return Certificate{}, ErrCatalogCut
	}
	for i, src := range sources {
		if src.Exporter == nil || src.SourceMember == 0 || src.Group != authority.Groups[i] ||
			!validGroup(authority.Groups[i]) || (i != 0 && compareGroup(authority.Groups[i-1], authority.Groups[i]) >= 0) {
			return Certificate{}, ErrCatalogCut
		}
	}

	r.mu.Lock()
	if r.closed || r.failed {
		r.mu.Unlock()
		return Certificate{}, ErrRepository
	}
	for i := range r.records {
		rec := &r.records[i]
		if !rec.live {
			continue
		}
		if rec.certificate.Operation == operation {
			if rec.certificate.CatalogGeneration == authority.Generation &&
				rec.certificate.CatalogDigest == authority.Digest &&
				rec.certificate.PolicyGeneration == authority.PolicyGeneration &&
				rec.certificate.ParentBackupID == opts.ParentBackupID {
				certCopy := rec.certificate
				certCopy.Groups = append([]GroupCut(nil), certCopy.Groups...)
				r.mu.Unlock()
				return certCopy, nil
			}
			r.mu.Unlock()
			return Certificate{}, ErrCatalogCut
		}
	}
	if r.inFlightOps.Has(operation[:]) {
		r.mu.Unlock()
		return Certificate{}, ErrRepository
	}
	if r.recordCountLocked() >= r.limits.MaxBackups || len(sources) > r.limits.MaxArtifacts-r.artifacts {
		r.mu.Unlock()
		return Certificate{}, ErrBound
	}
	parent, err := r.resolveParentLocked(opts.ParentBackupID)
	if err != nil {
		r.mu.Unlock()
		return Certificate{}, err
	}

	// Load compatible resumable checkpoint if Resumable is enabled.
	var resumedByIdx []int
	var resumeCP resumableCheckpoint
	if opts.IO.Resumable {
		resumeCP = resumableCheckpoint{
			Operation:         operation,
			ParentBackupID:    opts.ParentBackupID,
			CatalogGeneration: authority.Generation,
			CatalogDigest:     authority.Digest,
			PolicyGeneration:  authority.PolicyGeneration,
			GroupCount:        uint32(len(sources)),
			ChunkBytes:        uint32(chunkBytes),
			CompressLZ4:       opts.CompressLZ4,
		}
		if existingCP, ok := r.resumeGetLocked(operation); ok &&
			existingCP.ParentBackupID == opts.ParentBackupID &&
			existingCP.CatalogGeneration == authority.Generation &&
			existingCP.CatalogDigest == authority.Digest &&
			existingCP.PolicyGeneration == authority.PolicyGeneration &&
			existingCP.GroupCount == uint32(len(sources)) &&
			existingCP.ChunkBytes == uint32(chunkBytes) &&
			existingCP.CompressLZ4 == opts.CompressLZ4 {
			resumeCP = existingCP
			resumedByIdx = make([]int, len(sources))
			for i := range resumedByIdx {
				resumedByIdx[i] = -1
			}
			for ci, item := range existingCP.Completed {
				resumedByIdx[int(item.GroupIndex)] = ci
			}
		}
	}

	r.inFlightOps.Add(operation[:])
	maxArtifactBytes := r.limits.MaxArtifactBytes
	r.mu.Unlock()

	// Track all chunks pinned during this operation so we always unpin them on
	// return and sweep unreferenced newly written chunks on failure (unless
	// preserved by a resumable checkpoint).
	var stagedMu sync.Mutex
	allStagedHashes := make([][sha256.Size]byte, 0)
	recordStaged := func(hashes [][sha256.Size]byte) {
		if len(hashes) == 0 {
			return
		}
		stagedMu.Lock()
		allStagedHashes = append(allStagedHashes, hashes...)
		stagedMu.Unlock()
	}

	committed := false
	defer func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.inFlightOps.Delete(operation[:])
		stagedMu.Lock()
		hashes := allStagedHashes
		stagedMu.Unlock()
		removedAny := false
		for _, h := range hashes {
			decChunkPin(&r.stagingChunks, h)
			if !committed && !r.closed && !r.failed && r.root != nil {
				if !r.chunks.Has(h[:]) &&
					chunkPinCount(&r.activeChunkPins, h) == 0 &&
					chunkPinCount(&r.stagingChunks, h) == 0 &&
					!r.isChunkPinnedByResumeLocked(h) {
					_ = r.root.Remove(chunkName(h))
					removedAny = true
				}
			}
		}
		if removedAny && r.root != nil {
			_ = syncBackupRoot(r.root)
		}
	}()

	results := make([]groupChunkResult, len(sources))
	limiter := NewRateLimiter(opts.IO.BytesPerSecond, opts.IO.BurstBytes)
	var createdByOpMu sync.Mutex
	var createdByOp bytemap.Table[chunkMeta]
	defer createdByOp.Close()
	var resumeMu sync.Mutex

	// Pre-populate resumed groups and unchanged known-cut parent-reusable groups.
	pendingIndices := make([]int, 0, len(sources))
	for i := range sources {
		if resumedByIdx != nil && resumedByIdx[i] >= 0 {
			resumed := resumeCP.Completed[resumedByIdx[i]]
			r.mu.Lock()
			staged := make([][sha256.Size]byte, 0, len(resumed.Recipe.Chunks))
			for _, entry := range resumed.Recipe.Chunks {
				incChunkPin(&r.stagingChunks, entry.ChunkHash)
				staged = append(staged, entry.ChunkHash)
			}
			r.mu.Unlock()
			recordStaged(staged)
			results[i] = groupChunkResult{
				cut:          resumed.Cut,
				recipe:       resumed.Recipe,
				reusedChunks: resumed.ReusedChunks,
				newChunks:    resumed.NewChunks,
				savedBytes:   resumed.SavedBytes,
				stagedHashes: staged,
			}
			continue
		}
		if knownCuts != nil {
			if pubExp, ok := sources[i].Exporter.(publishReaderExporter); ok && pubExp.input.ReuseUnchanged {
				r.mu.Lock()
				reusedRes, reused := r.tryReuseParentGroupLocked(parent, knownCuts[i])
				r.mu.Unlock()
				if reused {
					recordStaged(reusedRes.stagedHashes)
					results[i] = reusedRes
					if opts.IO.Resumable {
						resumeMu.Lock()
						resumeCP.Completed = append(resumeCP.Completed, resumableGroupState{
							GroupIndex:   uint32(i),
							Cut:          reusedRes.cut,
							Recipe:       reusedRes.recipe,
							ReusedChunks: reusedRes.reusedChunks,
							NewChunks:    reusedRes.newChunks,
							SavedBytes:   reusedRes.savedBytes,
						})
						r.mu.Lock()
						cpErr := r.writeResumeCheckpointLocked(resumeCP)
						r.mu.Unlock()
						resumeMu.Unlock()
						if cpErr != nil {
							return Certificate{}, cpErr
						}
					}
					continue
				}
			}
		}
		pendingIndices = append(pendingIndices, i)
	}

	// Process remaining groups using a bounded worker pool that cancels all
	// siblings on first permanent error and waits for every goroutine to exit.
	if len(pendingIndices) > 0 {
		workerCtx, cancelWorkers := context.WithCancelCause(ctx)
		defer cancelWorkers(nil)

		concurrency := normalizeConcurrency(opts.IO.MaxConcurrency, len(pendingIndices))
		jobs := make(chan int, len(pendingIndices))
		for _, idx := range pendingIndices {
			jobs <- idx
		}
		close(jobs)

		var errMu sync.Mutex
		var firstErr error
		setErr := func(e error) {
			errMu.Lock()
			if firstErr == nil {
				firstErr = e
				cancelWorkers(e)
			}
			errMu.Unlock()
		}

		var wg sync.WaitGroup
		wg.Add(concurrency)
		for range concurrency {
			go func() {
				defer wg.Done()
				for idx := range jobs {
					if cause := context.Cause(workerCtx); cause != nil {
						setErr(cause)
						return
					}
					src := sources[idx]
					var groupRes groupChunkResult
					err := Retry(workerCtx, opts.IO.Retry, func(_ int) error {
						sc := acquireChunkCodecScratch()
						if cap(sc.rawBuf) < chunkBytes {
							sc.rawBuf = make([]byte, 0, chunkBytes)
						} else {
							sc.rawBuf = sc.rawBuf[:0]
						}
						csw := &chunkStreamWriter{
							ctx:           workerCtx,
							repo:          r,
							chunkBytes:    chunkBytes,
							compressLZ4:   opts.CompressLZ4,
							maxBytes:      maxArtifactBytes,
							artifactHash:  sha256.New(),
							buf:           sc.rawBuf,
							blobBuf:       sc.encBuf[:0],
							compBuf:       sc.compBuf[:0],
							lz4Comp:       &sc.comp,
							codecScratch:  sc,
							createdByOp:   &createdByOp,
							createdByOpMu: &createdByOpMu,
						}
						defer func() {
							sc.rawBuf = csw.buf[:0]
							sc.encBuf = csw.blobBuf[:0]
							sc.compBuf = csw.compBuf[:0]
							releaseChunkCodecScratch(sc)
						}()
						dstWriter := ThrottleWriter(workerCtx, csw, limiter)
						cut, exportErr := src.Exporter.Export(workerCtx, LiveRequest{
							Operation:    operation,
							Group:        src.Group,
							SourceMember: src.SourceMember,
						}, dstWriter)
						recordStaged(csw.stagedHashes)
						if exportErr != nil {
							return exportErr
						}
						recipe, flushErr := csw.Flush()
						recordStaged(csw.stagedHashes)
						if flushErr != nil {
							return flushErr
						}
						if cut.Group != src.Group || cut.SourceMember != src.SourceMember ||
							cut.ArtifactBytes != recipe.ArtifactBytes || cut.ArtifactHash != recipe.ArtifactHash || !cut.Valid() {
							return ErrArtifactEvidence
						}
						groupRes = groupChunkResult{
							cut:          cut,
							recipe:       recipe,
							reusedChunks: csw.reusedChunks,
							newChunks:    csw.newChunks,
							savedBytes:   csw.savedBytes,
							stagedHashes: csw.stagedHashes,
						}
						return nil
					})
					if err != nil {
						setErr(err)
						return
					}
					results[idx] = groupRes
					if opts.IO.Resumable {
						resumeMu.Lock()
						resumeCP.Completed = append(resumeCP.Completed, resumableGroupState{
							GroupIndex:   uint32(idx),
							Cut:          groupRes.cut,
							Recipe:       groupRes.recipe,
							ReusedChunks: groupRes.reusedChunks,
							NewChunks:    groupRes.newChunks,
							SavedBytes:   groupRes.savedBytes,
						})
						slices.SortFunc(resumeCP.Completed, func(a, b resumableGroupState) int {
							if a.GroupIndex < b.GroupIndex {
								return -1
							}
							if a.GroupIndex > b.GroupIndex {
								return 1
							}
							return 0
						})
						r.mu.Lock()
						cpErr := r.writeResumeCheckpointLocked(resumeCP)
						r.mu.Unlock()
						resumeMu.Unlock()
						if cpErr != nil {
							setErr(cpErr)
							return
						}
					}
				}
			}()
		}
		wg.Wait()
		if firstErr != nil {
			return Certificate{}, firstErr
		}
	}

	cuts := make([]GroupCut, len(sources))
	var totalReused, totalNew, totalSaved uint64
	for i, res := range results {
		cuts[i] = res.cut
		totalReused += res.reusedChunks
		totalNew += res.newChunks
		totalSaved += res.savedBytes
	}

	if err := certify(ctx, cuts); err != nil {
		return Certificate{}, err
	}

	provenance := ChainProvenance{
		BaseBackupID:     parent.baseID,
		ParentBackupID:   opts.ParentBackupID,
		ChainDepth:       parent.chainDepth,
		ReusedChunkCount: totalReused,
		NewChunkCount:    totalNew,
		SavedBytes:       totalSaved,
	}
	certificate, err := CertifyIncremental(operation, authority, cuts, provenance)
	if err != nil {
		return Certificate{}, err
	}
	certRaw, err := AppendCertificate(nil, certificate)
	if err != nil {
		return Certificate{}, err
	}

	// Encode all group recipes before acquiring lock for atomic commit.
	recipeRaws := make([][]byte, len(results))
	var ownBytes uint64 = uint64(len(certRaw))
	for i, res := range results {
		rawRecipe, err := AppendChunkRecipe(nil, res.recipe)
		if err != nil {
			return Certificate{}, err
		}
		recipeRaws[i] = rawRecipe
		ownBytes += uint64(len(rawRecipe))
	}

	// Atomic publication phase under repository lock.
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.failed {
		return Certificate{}, ErrRepository
	}
	if r.recordIdx.Has(certificate.Digest[:]) {
		committed = true
		return certificate, nil
	}
	if opts.ParentBackupID != ([sha256.Size]byte{}) {
		if !r.recordIdx.Has(opts.ParentBackupID[:]) {
			return Certificate{}, ErrInvalidChain
		}
	}
	if r.recordCountLocked() >= r.limits.MaxBackups || len(cuts) > r.limits.MaxArtifacts-r.artifacts {
		return Certificate{}, ErrBound
	}

	// Compute exact net new chunk disk bytes needed for this backup.
	var newChunksToAdd bytemap.Table[chunkMeta]
	defer newChunksToAdd.Close()
	var refIncrements bytemap.Table[int]
	defer refIncrements.Close()
	var addedChunkBytes uint64
	for _, res := range results {
		if res.recipe.HasParentRef {
			continue
		}
		for _, entry := range res.recipe.Chunks {
			if !r.chunks.Has(entry.ChunkHash[:]) {
				if !newChunksToAdd.Has(entry.ChunkHash[:]) {
					newChunksToAdd.Put(entry.ChunkHash[:], chunkMeta{
						storedBytes: uint64(entry.StoredBytes),
						rawBytes:    entry.RawBytes,
					})
					if uint64(entry.StoredBytes) > r.limits.MaxDiskBytes-addedChunkBytes {
						return Certificate{}, ErrBound
					}
					addedChunkBytes += uint64(entry.StoredBytes)
				}
			}
			incChunkPin(&refIncrements, entry.ChunkHash)
		}
	}
	usedDisk := r.diskBytes + r.stagedDiskBytes
	if usedDisk > r.limits.MaxDiskBytes || ownBytes > r.limits.MaxDiskBytes-addedChunkBytes || ownBytes+addedChunkBytes > r.limits.MaxDiskBytes-usedDisk {
		return Certificate{}, ErrBound
	}

	cleanupRecipes := true
	defer func() {
		if cleanupRecipes {
			for i := range results {
				_ = r.root.Remove(recipeTempName(certificate.Digest, i))
				_ = r.root.Remove(recipeName(certificate.Digest, i))
			}
			_ = r.root.Remove(certificateTempName(certificate.Digest))
		}
	}()

	for i, rawRecipe := range recipeRaws {
		tmpName := recipeTempName(certificate.Digest, i)
		f, err := openBackupRegular(r.root, tmpName, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			return Certificate{}, err
		}
		writeErr := writeBackupFull(f, rawRecipe)
		syncErr := f.Sync()
		closeErr := f.Close()
		if writeErr != nil || syncErr != nil || closeErr != nil {
			return Certificate{}, errors.Join(writeErr, syncErr, closeErr)
		}
		if err := replaceBackupEntry(r.root, tmpName, recipeName(certificate.Digest, i)); err != nil {
			return Certificate{}, err
		}
	}
	if err := syncBackupRoot(r.root); err != nil {
		return Certificate{}, err
	}
	if r.fault != nil {
		if err := r.fault(faultAfterArtifactsSync); err != nil {
			return Certificate{}, err
		}
	}

	certTmp := certificateTempName(certificate.Digest)
	cFile, err := openBackupRegular(r.root, certTmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return Certificate{}, err
	}
	writeErr := writeBackupFull(cFile, certRaw)
	syncErr := cFile.Sync()
	closeErr := cFile.Close()
	if writeErr != nil || syncErr != nil || closeErr != nil {
		return Certificate{}, errors.Join(writeErr, syncErr, closeErr)
	}
	if err := replaceBackupEntry(r.root, certTmp, certificateName(certificate.Digest)); err != nil {
		return Certificate{}, err
	}
	cleanupRecipes = false // Certificate rename is the sole atomic commit point.
	if r.fault != nil {
		if err := r.fault(faultAfterCertificateRename); err != nil {
			r.failed = true
			return Certificate{}, err
		}
	}
	if err := syncBackupRoot(r.root); err != nil {
		r.failed = true
		return Certificate{}, err
	}

	// Clean up completed resumable checkpoint if one existed.
	if r.resumeIdx.Has(operation[:]) {
		r.resumeDeleteLocked(operation)
		_ = r.root.Remove(resumeName(operation))
		_ = r.root.Remove(resumeTempName(operation))
		_ = syncBackupRoot(r.root)
	}

	newChunksToAdd.Iterate(func(key []byte, meta chunkMeta) bool {
		r.chunks.Put(key, chunkMeta{storedBytes: meta.storedBytes, rawBytes: meta.rawBytes, refs: 0})
		return true
	})
	refIncrements.Iterate(func(key []byte, inc int) bool {
		if metaPtr, ok := r.chunks.GetPtr(key); ok {
			metaPtr.refs += inc
		}
		return true
	})
	recipes := make([]ChunkRecipe, len(results))
	for i, res := range results {
		recipes[i] = res.recipe
	}
	r.recordPutLocked(certificate.Digest, backupRecord{
		certificate: certificate,
		rawBytes:    ownBytes,
		recipes:     recipes,
		isChunked:   true,
	})
	r.artifacts += len(cuts)
	r.chunkBytes += addedChunkBytes
	r.diskBytes += ownBytes + addedChunkBytes
	committed = true
	return certificate, nil
}
