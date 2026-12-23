package clusterbackup

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"slices"
	"sync"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb/internal/raftmember"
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

func verifyChunkBlobFile(root *os.Root, chunkHash [sha256.Size]byte, expectedRawBytes, expectedStoredBytes uint32) (chunkMeta, error) {
	file, err := openBackupRegular(root, chunkName(chunkHash), os.O_RDONLY, 0)
	if err != nil {
		return chunkMeta{}, errors.Join(ErrChunkCorrupt, err)
	}
	info, statErr := file.Stat()
	maxFileBytes := int64(chunkBlobHeaderBytes) + int64(MaxDedupChunkBytes) + int64(chunkBlobTrailerBytes)
	if statErr != nil || info.Size() <= int64(chunkBlobHeaderBytes+chunkBlobTrailerBytes) || info.Size() > maxFileBytes {
		_ = file.Close()
		return chunkMeta{}, errors.Join(ErrChunkCorrupt, statErr)
	}
	if expectedStoredBytes != 0 && uint64(info.Size()) != uint64(expectedStoredBytes) {
		_ = file.Close()
		return chunkMeta{}, fmt.Errorf("%w: chunk %x size %d != expected %d", ErrChunkCorrupt, chunkHash[:8], info.Size(), expectedStoredBytes)
	}
	raw := make([]byte, info.Size())
	_, readErr := io.ReadFull(file, raw)
	closeErr := file.Close()
	if readErr != nil || closeErr != nil {
		return chunkMeta{}, errors.Join(ErrChunkCorrupt, readErr, closeErr)
	}
	_, hdr, decErr := decodeChunkBlob(raw, chunkHash, nil)
	if decErr != nil {
		return chunkMeta{}, decErr
	}
	if expectedRawBytes != 0 && hdr.RawBytes != expectedRawBytes {
		return chunkMeta{}, fmt.Errorf("%w: chunk %x raw bytes %d != expected %d", ErrChunkCorrupt, chunkHash[:8], hdr.RawBytes, expectedRawBytes)
	}
	return chunkMeta{storedBytes: uint64(len(raw)), rawBytes: hdr.RawBytes}, nil
}

func (r *BackupRepository) loadAndValidateResumeCheckpointLocked(
	op [sha256.Size]byte,
	diskChunks map[[sha256.Size]byte]struct{},
	verifiedChunks map[[sha256.Size]byte]chunkMeta,
) (resumableCheckpoint, bool) {
	f, err := openBackupRegular(r.root, resumeName(op), os.O_RDONLY, 0)
	if err != nil {
		return resumableCheckpoint{}, false
	}
	info, statErr := f.Stat()
	if statErr != nil || info.Size() <= 0 || info.Size() > AbsoluteMaxResumeCheckpointBytes {
		_ = f.Close()
		return resumableCheckpoint{}, false
	}
	raw := make([]byte, info.Size())
	_, readErr := io.ReadFull(f, raw)
	closeErr := f.Close()
	if readErr != nil || closeErr != nil {
		return resumableCheckpoint{}, false
	}
	cp, err := openResumableCheckpoint(raw)
	if err != nil {
		return resumableCheckpoint{}, false
	}
	if cp.Operation != op {
		return resumableCheckpoint{}, false
	}
	// If already committed as a live backup, checkpoint is stale.
	for _, rec := range r.records {
		if rec.certificate.Operation == op {
			return resumableCheckpoint{}, false
		}
	}
	if cp.ParentBackupID != ([sha256.Size]byte{}) {
		if _, exists := r.records[cp.ParentBackupID]; !exists {
			return resumableCheckpoint{}, false
		}
	}
	for _, item := range cp.Completed {
		if item.Recipe.HasParentRef {
			parentRec, ok := r.records[item.Recipe.ParentRefDigest]
			if !ok || int(item.Recipe.ParentRefGroupIndex) >= len(parentRec.certificate.Groups) {
				return resumableCheckpoint{}, false
			}
			continue
		}
		for _, entry := range item.Recipe.Chunks {
			if _, ok := diskChunks[entry.ChunkHash]; !ok {
				return resumableCheckpoint{}, false
			}
			meta, alreadyVerified := verifiedChunks[entry.ChunkHash]
			if !alreadyVerified {
				vMeta, vErr := verifyChunkBlobFile(r.root, entry.ChunkHash, entry.RawBytes, entry.StoredBytes)
				if vErr != nil {
					return resumableCheckpoint{}, false
				}
				meta = vMeta
				verifiedChunks[entry.ChunkHash] = meta
			}
			if meta.rawBytes != entry.RawBytes || meta.storedBytes != uint64(entry.StoredBytes) {
				return resumableCheckpoint{}, false
			}
		}
	}
	return cp, true
}

// chunkedArtifactReader streams a chunked artifact with bounded O(chunkSize)
// memory and independent root ownership so closing BackupRepository never
// invalidates an already opened artifact view.
type chunkedArtifactReader struct {
	root        *os.Root
	recipe      ChunkRecipe
	chunkIdx    int
	buf         []byte
	bufOff      int
	readBuf     []byte
	decompBuf   []byte
	hasher      hash.Hash
	totalRead   uint64
	finished    bool
	closed      bool
	releasePins func()
}

func (r *BackupRepository) openChunkedArtifactLocked(recipe ChunkRecipe) (*PublishedArtifact, error) {
	if r.path == "" {
		return nil, ErrRepository
	}
	independentRoot, err := os.OpenRoot(r.path)
	if err != nil {
		return nil, errors.Join(ErrRepository, err)
	}
	pinned := make([][sha256.Size]byte, 0, len(recipe.Chunks))
	seen := make(map[[sha256.Size]byte]struct{}, len(recipe.Chunks))
	for _, entry := range recipe.Chunks {
		if _, dup := seen[entry.ChunkHash]; dup {
			continue
		}
		seen[entry.ChunkHash] = struct{}{}
		r.activeChunkPins[entry.ChunkHash]++
		pinned = append(pinned, entry.ChunkHash)
	}
	var unpinOnce sync.Once
	releasePins := func() {
		unpinOnce.Do(func() {
			r.mu.Lock()
			defer r.mu.Unlock()
			removedAny := false
			for _, hash := range pinned {
				if r.activeChunkPins[hash] > 1 {
					r.activeChunkPins[hash]--
					continue
				}
				delete(r.activeChunkPins, hash)
				if !r.closed && !r.failed && r.root != nil {
					if _, live := r.chunks[hash]; !live &&
						r.stagingChunks[hash] == 0 &&
						!r.isChunkPinnedByResumeLocked(hash) {
						_ = r.root.Remove(chunkName(hash))
						removedAny = true
					}
				}
			}
			if removedAny && r.root != nil {
				_ = syncBackupRoot(r.root)
			}
		})
	}
	reader := &chunkedArtifactReader{
		root:        independentRoot,
		recipe:      recipe,
		hasher:      sha256.New(),
		releasePins: releasePins,
	}
	return &PublishedArtifact{chunked: reader}, nil
}

func (cr *chunkedArtifactReader) Read(dst []byte) (int, error) {
	if cr.closed {
		return 0, io.EOF
	}
	if cr.finished {
		return 0, io.EOF
	}
	for cr.bufOff >= len(cr.buf) {
		if cr.chunkIdx >= len(cr.recipe.Chunks) {
			var got [sha256.Size]byte
			copy(got[:], cr.hasher.Sum(nil))
			if cr.totalRead != cr.recipe.ArtifactBytes || got != cr.recipe.ArtifactHash {
				return 0, ErrArtifactEvidence
			}
			cr.finished = true
			return 0, io.EOF
		}
		entry := cr.recipe.Chunks[cr.chunkIdx]
		cr.chunkIdx++
		f, err := openBackupRegular(cr.root, chunkName(entry.ChunkHash), os.O_RDONLY, 0)
		if err != nil {
			return 0, errors.Join(ErrChunkCorrupt, err)
		}
		info, statErr := f.Stat()
		if statErr != nil || info.Size() != int64(entry.StoredBytes) {
			_ = f.Close()
			return 0, errors.Join(ErrChunkCorrupt, statErr)
		}
		if cap(cr.readBuf) < int(entry.StoredBytes) {
			cr.readBuf = make([]byte, int(entry.StoredBytes))
		} else {
			cr.readBuf = cr.readBuf[:int(entry.StoredBytes)]
		}
		_, readErr := io.ReadFull(f, cr.readBuf)
		closeErr := f.Close()
		if readErr != nil || closeErr != nil {
			return 0, errors.Join(ErrChunkCorrupt, readErr, closeErr)
		}
		raw, hdr, decErr := decodeChunkBlob(cr.readBuf, entry.ChunkHash, cr.decompBuf)
		if decErr != nil {
			return 0, decErr
		}
		if hdr.RawBytes != entry.RawBytes {
			return 0, ErrChunkCorrupt
		}
		if hdr.CompressedLZ4() {
			cr.decompBuf = raw
		}
		cr.buf = raw
		cr.bufOff = 0
		_, _ = cr.hasher.Write(raw)
		cr.totalRead += uint64(len(raw))
	}
	n := copy(dst, cr.buf[cr.bufOff:])
	cr.bufOff += n
	if cr.bufOff >= len(cr.buf) && cr.chunkIdx >= len(cr.recipe.Chunks) {
		var got [sha256.Size]byte
		copy(got[:], cr.hasher.Sum(nil))
		if cr.totalRead != cr.recipe.ArtifactBytes || got != cr.recipe.ArtifactHash {
			return n, ErrArtifactEvidence
		}
		cr.finished = true
		return n, io.EOF
	}
	return n, nil
}

func (cr *chunkedArtifactReader) verifiedDigest() ([sha256.Size]byte, uint64, bool) {
	if cr == nil || !cr.finished {
		return [sha256.Size]byte{}, 0, false
	}
	return cr.recipe.ArtifactHash, cr.totalRead, true
}

func (cr *chunkedArtifactReader) Close() error {
	if cr.closed {
		return nil
	}
	cr.closed = true
	var err error
	if cr.root != nil {
		err = cr.root.Close()
		cr.root = nil
	}
	if cr.releasePins != nil {
		cr.releasePins()
	}
	cr.buf = nil
	cr.readBuf = nil
	cr.decompBuf = nil
	return err
}

// parentContext caches immutable parent metadata for an incremental backup run.
type parentContext struct {
	hasParent  bool
	parentCert Certificate
	baseID     [sha256.Size]byte
	chainDepth uint32
	isChunked  bool
	byGroup    map[raftmember.GroupKey]parentGroupRef
}

type parentGroupRef struct {
	groupIndex int
	cut        GroupCut
	hasRecipe  bool
	recipe     ChunkRecipe
}

func (r *BackupRepository) resolveParentLocked(parentID [sha256.Size]byte) (parentContext, error) {
	if parentID == ([sha256.Size]byte{}) {
		return parentContext{}, nil
	}
	parentRec, ok := r.records[parentID]
	if !ok {
		return parentContext{}, fmt.Errorf("%w: parent backup %x not found", ErrInvalidChain, parentID[:8])
	}
	// Walk the parent chain to verify full closure back to the root base backup.
	visited := make(map[[sha256.Size]byte]struct{}, parentRec.certificate.ChainDepth+1)
	cur := parentRec.certificate
	for {
		if _, cycle := visited[cur.Digest]; cycle {
			return parentContext{}, fmt.Errorf("%w: cycle in parent chain at %x", ErrInvalidChain, cur.Digest[:8])
		}
		visited[cur.Digest] = struct{}{}
		if cur.ChainDepth == 0 {
			break
		}
		nextRec, exists := r.records[cur.ParentBackupID]
		if !exists {
			return parentContext{}, fmt.Errorf("%w: missing ancestor %x in parent chain", ErrInvalidChain, cur.ParentBackupID[:8])
		}
		if cur.ChainDepth != nextRec.certificate.ChainDepth+1 {
			return parentContext{}, fmt.Errorf("%w: chain depth discontinuity at %x", ErrInvalidChain, cur.Digest[:8])
		}
		cur = nextRec.certificate
	}
	rootBaseID := cur.Digest
	nextDepth := parentRec.certificate.ChainDepth + 1
	if nextDepth > AbsoluteMaxChainDepth {
		return parentContext{}, fmt.Errorf("%w: chain depth %d exceeds limit %d", ErrInvalidChain, nextDepth, AbsoluteMaxChainDepth)
	}
	if parentRec.certificate.ChainDepth > 0 && parentRec.certificate.BaseBackupID != rootBaseID {
		return parentContext{}, fmt.Errorf("%w: base backup mismatch", ErrInvalidChain)
	}
	byGroup := make(map[raftmember.GroupKey]parentGroupRef, len(parentRec.certificate.Groups))
	for i, cut := range parentRec.certificate.Groups {
		ref := parentGroupRef{groupIndex: i, cut: cut}
		if recipe, ok := parentRec.recipes[i]; ok {
			ref.hasRecipe = true
			ref.recipe = recipe
		}
		byGroup[cut.Group] = ref
	}
	return parentContext{
		hasParent:  true,
		parentCert: parentRec.certificate,
		baseID:     rootBaseID,
		chainDepth: nextDepth,
		isChunked:  parentRec.isChunked,
		byGroup:    byGroup,
	}, nil
}

// groupChunkResult captures one group's deduplicated chunk recipe and savings.
type groupChunkResult struct {
	cut          GroupCut
	recipe       ChunkRecipe
	reusedChunks uint64
	newChunks    uint64
	savedBytes   uint64
	stagedHashes [][sha256.Size]byte
}

// chunkStreamWriter consumes an artifact stream in fixed-size chunks with
// bounded O(chunkBytes) memory, deduplicating identical chunks against the
// repository's content-addressed chunk store.
type chunkStreamWriter struct {
	ctx            context.Context
	repo           *BackupRepository
	chunkBytes     int
	compressLZ4    bool
	maxBytes       uint64
	written        uint64
	artifactHash   hash.Hash
	buf            []byte
	blobBuf        []byte
	compBuf        []byte
	lz4Comp        *lz4.Compressor
	codecScratch   *chunkCodecScratch
	entries        []ChunkRecipeEntry
	reusedChunks   uint64
	newChunks      uint64
	savedBytes     uint64
	stagedHashes   [][sha256.Size]byte
	createdByOp    map[[sha256.Size]byte]chunkMeta
	createdByOpMu  *sync.Mutex
	onFirstFailErr error
}

func (w *chunkStreamWriter) Write(src []byte) (int, error) {
	if w.onFirstFailErr != nil {
		return 0, w.onFirstFailErr
	}
	if w.ctx != nil {
		if cause := context.Cause(w.ctx); cause != nil {
			w.onFirstFailErr = cause
			return 0, cause
		}
	}
	if uint64(len(src)) > w.maxBytes-w.written {
		w.onFirstFailErr = ErrBound
		return 0, ErrBound
	}
	consumed := 0
	for len(src) > 0 {
		space := w.chunkBytes - len(w.buf)
		take := min(space, len(src))
		w.buf = append(w.buf, src[:take]...)
		_, _ = w.artifactHash.Write(src[:take])
		w.written += uint64(take)
		consumed += take
		src = src[take:]
		if len(w.buf) == w.chunkBytes {
			if err := w.flushChunk(); err != nil {
				w.onFirstFailErr = err
				return consumed, err
			}
		}
	}
	return consumed, nil
}

func (w *chunkStreamWriter) Flush() (ChunkRecipe, error) {
	if w.onFirstFailErr != nil {
		return ChunkRecipe{}, w.onFirstFailErr
	}
	if len(w.buf) > 0 {
		if err := w.flushChunk(); err != nil {
			w.onFirstFailErr = err
			return ChunkRecipe{}, err
		}
	}
	if w.written == 0 || len(w.entries) == 0 {
		return ChunkRecipe{}, ErrArtifactEvidence
	}
	var artHash [sha256.Size]byte
	copy(artHash[:], w.artifactHash.Sum(nil))
	return ChunkRecipe{
		ArtifactBytes: w.written,
		ArtifactHash:  artHash,
		Chunks:        w.entries,
	}, nil
}

func (w *chunkStreamWriter) flushChunk() error {
	if w.ctx != nil {
		if cause := context.Cause(w.ctx); cause != nil {
			return cause
		}
	}
	if len(w.entries) >= AbsoluteMaxChunksPerArtifact {
		return ErrBound
	}
	raw := w.buf
	chunkHash := sha256.Sum256(raw)
	rawLen := uint32(len(raw))

	// Fast path: check if this content-addressed chunk is already committed in
	// the repository (or already staged by another group/earlier chunk in this op).
	w.repo.mu.Lock()
	if w.repo.closed || w.repo.failed {
		w.repo.mu.Unlock()
		return ErrRepository
	}
	if meta, exists := w.repo.chunks[chunkHash]; exists {
		if meta.rawBytes != rawLen {
			w.repo.mu.Unlock()
			return ErrChunkCorrupt
		}
		w.repo.stagingChunks[chunkHash]++
		w.repo.mu.Unlock()
		w.stagedHashes = append(w.stagedHashes, chunkHash)
		w.entries = append(w.entries, ChunkRecipeEntry{
			ChunkHash:   chunkHash,
			RawBytes:    rawLen,
			StoredBytes: uint32(meta.storedBytes),
		})
		w.reusedChunks++
		w.savedBytes += uint64(rawLen)
		w.buf = w.buf[:0]
		return nil
	}
	w.repo.mu.Unlock()

	if w.createdByOpMu != nil {
		w.createdByOpMu.Lock()
		if meta, exists := w.createdByOp[chunkHash]; exists {
			w.createdByOpMu.Unlock()
			w.repo.mu.Lock()
			if w.repo.closed || w.repo.failed {
				w.repo.mu.Unlock()
				return ErrRepository
			}
			w.repo.stagingChunks[chunkHash]++
			w.repo.mu.Unlock()
			w.stagedHashes = append(w.stagedHashes, chunkHash)
			w.entries = append(w.entries, ChunkRecipeEntry{
				ChunkHash:   chunkHash,
				RawBytes:    rawLen,
				StoredBytes: uint32(meta.storedBytes),
			})
			w.reusedChunks++
			w.savedBytes += uint64(rawLen)
			w.buf = w.buf[:0]
			return nil
		}
		w.createdByOpMu.Unlock()
	}

	// Encode and atomically persist the new content-addressed chunk blob.
	if w.compressLZ4 && w.lz4Comp == nil {
		if w.codecScratch == nil {
			w.codecScratch = acquireChunkCodecScratch()
		}
		w.lz4Comp = &w.codecScratch.comp
		w.compBuf = w.codecScratch.compBuf
		w.blobBuf = w.codecScratch.encBuf
	}
	encoded, _, nextCompBuf, err := encodeChunkBlob(w.blobBuf[:0], raw, chunkHash, w.compressLZ4, w.lz4Comp, w.compBuf)
	if err != nil {
		return err
	}
	w.blobBuf = encoded
	w.compBuf = nextCompBuf

	storedBytes, reusedFromDisk, err := w.repo.writeContentAddressedChunk(chunkHash, encoded, rawLen)
	if err != nil {
		return err
	}
	w.stagedHashes = append(w.stagedHashes, chunkHash)
	if w.createdByOpMu != nil {
		w.createdByOpMu.Lock()
		w.createdByOp[chunkHash] = chunkMeta{storedBytes: storedBytes, rawBytes: rawLen}
		w.createdByOpMu.Unlock()
	}
	w.entries = append(w.entries, ChunkRecipeEntry{
		ChunkHash:   chunkHash,
		RawBytes:    rawLen,
		StoredBytes: uint32(storedBytes),
	})
	if reusedFromDisk {
		w.reusedChunks++
		w.savedBytes += uint64(rawLen)
	} else {
		w.newChunks++
	}
	w.buf = w.buf[:0]
	return nil
}

func (r *BackupRepository) writeContentAddressedChunk(
	chunkHash [sha256.Size]byte,
	encoded []byte,
	rawLen uint32,
) (storedBytes uint64, reused bool, err error) {
	nonce := r.tempNonce.Add(1)
	tmpName := chunkTempName(chunkHash, nonce)
	finalName := chunkName(chunkHash)

	r.mu.RLock()
	if r.closed || r.failed {
		r.mu.RUnlock()
		return 0, false, ErrRepository
	}
	root := r.root
	r.mu.RUnlock()

	file, err := openBackupRegular(root, tmpName, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return 0, false, err
	}
	writeErr := writeBackupFull(file, encoded)
	syncErr := file.Sync()
	closeErr := file.Close()
	if writeErr != nil || syncErr != nil || closeErr != nil {
		_ = root.Remove(tmpName)
		return 0, false, errors.Join(writeErr, syncErr, closeErr)
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.failed {
		_ = root.Remove(tmpName)
		return 0, false, ErrRepository
	}
	if meta, exists := r.chunks[chunkHash]; exists {
		_ = root.Remove(tmpName)
		if meta.rawBytes != rawLen {
			return 0, false, ErrChunkCorrupt
		}
		r.stagingChunks[chunkHash]++
		return meta.storedBytes, true, nil
	}
	if err := replaceBackupEntry(r.root, tmpName, finalName); err != nil {
		// Another concurrent worker or resumable checkpoint may have already
		// placed this immutable content-addressed chunk on disk. Verify it.
		_ = r.root.Remove(tmpName)
		meta, verifyErr := verifyChunkBlobFile(r.root, chunkHash, rawLen, 0)
		if verifyErr != nil {
			return 0, false, errors.Join(err, verifyErr)
		}
		r.stagingChunks[chunkHash]++
		return meta.storedBytes, true, nil
	}
	r.stagingChunks[chunkHash]++
	return uint64(len(encoded)), false, nil
}

func (r *BackupRepository) tryReuseParentGroupLocked(parent parentContext, cut GroupCut) (groupChunkResult, bool) {
	if !parent.hasParent {
		return groupChunkResult{}, false
	}
	ref, ok := parent.byGroup[cut.Group]
	if !ok {
		return groupChunkResult{}, false
	}
	if ref.cut.ArtifactBytes != cut.ArtifactBytes || ref.cut.ArtifactHash != cut.ArtifactHash {
		return groupChunkResult{}, false
	}
	if ref.hasRecipe {
		if ref.recipe.HasParentRef {
			return groupChunkResult{
				cut:          cut,
				recipe:       ref.recipe,
				reusedChunks: 1,
				savedBytes:   cut.ArtifactBytes,
			}, true
		}
		staged := make([][sha256.Size]byte, 0, len(ref.recipe.Chunks))
		for _, entry := range ref.recipe.Chunks {
			r.stagingChunks[entry.ChunkHash]++
			staged = append(staged, entry.ChunkHash)
		}
		return groupChunkResult{
			cut:          cut,
			recipe:       ref.recipe,
			reusedChunks: uint64(len(ref.recipe.Chunks)),
			savedBytes:   cut.ArtifactBytes,
			stagedHashes: staged,
		}, true
	}
	// Parent group was stored as a flat artifact (`a-*`): reuse it by parent ref.
	return groupChunkResult{
		cut: cut,
		recipe: ChunkRecipe{
			ArtifactBytes:       cut.ArtifactBytes,
			ArtifactHash:        cut.ArtifactHash,
			HasParentRef:        true,
			ParentRefDigest:     parent.parentCert.Digest,
			ParentRefGroupIndex: uint32(ref.groupIndex),
		},
		reusedChunks: 1,
		savedBytes:   cut.ArtifactBytes,
	}, true
}

func (r *BackupRepository) writeResumeCheckpointLocked(cp resumableCheckpoint) error {
	raw, err := appendResumableCheckpoint(nil, cp)
	if err != nil {
		return err
	}
	tmp := resumeTempName(cp.Operation)
	final := resumeName(cp.Operation)
	_ = r.root.Remove(tmp)
	f, err := openBackupRegular(r.root, tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	writeErr := writeBackupFull(f, raw)
	syncErr := f.Sync()
	closeErr := f.Close()
	if writeErr != nil || syncErr != nil || closeErr != nil {
		_ = r.root.Remove(tmp)
		return errors.Join(writeErr, syncErr, closeErr)
	}
	if err := r.root.Rename(tmp, final); err != nil {
		_ = r.root.Remove(tmp)
		return err
	}
	if err := syncBackupRoot(r.root); err != nil {
		return err
	}
	r.resumes[cp.Operation] = cp
	return nil
}

// AbortResumableOperation removes any uncompleted resumable checkpoint for
// operation and reclaims chunks that are no longer referenced by any live
// backup or other resumable checkpoint.
func (r *BackupRepository) AbortResumableOperation(operation [sha256.Size]byte) error {
	if r == nil || operation == ([sha256.Size]byte{}) {
		return ErrRepository
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.failed {
		return ErrRepository
	}
	if _, busy := r.inFlightOps[operation]; busy {
		return ErrRepository
	}
	cp, exists := r.resumes[operation]
	if !exists {
		return nil
	}
	delete(r.resumes, operation)
	_ = r.root.Remove(resumeName(operation))
	_ = r.root.Remove(resumeTempName(operation))
	for _, item := range cp.Completed {
		for _, entry := range item.Recipe.Chunks {
			if _, live := r.chunks[entry.ChunkHash]; !live &&
				r.activeChunkPins[entry.ChunkHash] == 0 &&
				r.stagingChunks[entry.ChunkHash] == 0 &&
				!r.isChunkPinnedByResumeLocked(entry.ChunkHash) {
				_ = r.root.Remove(chunkName(entry.ChunkHash))
			}
		}
	}
	return syncBackupRoot(r.root)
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
	for _, rec := range r.records {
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
	if _, busy := r.inFlightOps[operation]; busy {
		r.mu.Unlock()
		return Certificate{}, ErrRepository
	}
	if len(r.records) >= r.limits.MaxBackups || len(sources) > r.limits.MaxArtifacts-r.artifacts {
		r.mu.Unlock()
		return Certificate{}, ErrBound
	}
	parent, err := r.resolveParentLocked(opts.ParentBackupID)
	if err != nil {
		r.mu.Unlock()
		return Certificate{}, err
	}

	// Load compatible resumable checkpoint if Resumable is enabled.
	resumedByIdx := make(map[int]resumableGroupState)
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
		if existingCP, ok := r.resumes[operation]; ok &&
			existingCP.ParentBackupID == opts.ParentBackupID &&
			existingCP.CatalogGeneration == authority.Generation &&
			existingCP.CatalogDigest == authority.Digest &&
			existingCP.PolicyGeneration == authority.PolicyGeneration &&
			existingCP.GroupCount == uint32(len(sources)) &&
			existingCP.ChunkBytes == uint32(chunkBytes) &&
			existingCP.CompressLZ4 == opts.CompressLZ4 {
			resumeCP = existingCP
			for _, item := range existingCP.Completed {
				resumedByIdx[int(item.GroupIndex)] = item
			}
		}
	}

	r.inFlightOps[operation] = struct{}{}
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
		delete(r.inFlightOps, operation)
		stagedMu.Lock()
		hashes := allStagedHashes
		stagedMu.Unlock()
		removedAny := false
		for _, h := range hashes {
			if r.stagingChunks[h] > 1 {
				r.stagingChunks[h]--
			} else {
				delete(r.stagingChunks, h)
			}
			if !committed && !r.closed && !r.failed && r.root != nil {
				if _, live := r.chunks[h]; !live &&
					r.activeChunkPins[h] == 0 &&
					r.stagingChunks[h] == 0 &&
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
	createdByOp := make(map[[sha256.Size]byte]chunkMeta)
	var resumeMu sync.Mutex

	// Pre-populate resumed groups and unchanged known-cut parent-reusable groups.
	pendingIndices := make([]int, 0, len(sources))
	for i := range sources {
		if resumed, ok := resumedByIdx[i]; ok {
			r.mu.Lock()
			staged := make([][sha256.Size]byte, 0, len(resumed.Recipe.Chunks))
			for _, entry := range resumed.Recipe.Chunks {
				r.stagingChunks[entry.ChunkHash]++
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
							createdByOp:   createdByOp,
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
	if _, exists := r.records[certificate.Digest]; exists {
		committed = true
		return certificate, nil
	}
	if opts.ParentBackupID != ([sha256.Size]byte{}) {
		if _, exists := r.records[opts.ParentBackupID]; !exists {
			return Certificate{}, ErrInvalidChain
		}
	}
	if len(r.records) >= r.limits.MaxBackups || len(cuts) > r.limits.MaxArtifacts-r.artifacts {
		return Certificate{}, ErrBound
	}

	// Compute exact net new chunk disk bytes needed for this backup.
	newChunksToAdd := make(map[[sha256.Size]byte]chunkMeta)
	refIncrements := make(map[[sha256.Size]byte]int)
	var addedChunkBytes uint64
	for _, res := range results {
		if res.recipe.HasParentRef {
			continue
		}
		for _, entry := range res.recipe.Chunks {
			if _, exists := r.chunks[entry.ChunkHash]; !exists {
				if _, queued := newChunksToAdd[entry.ChunkHash]; !queued {
					newChunksToAdd[entry.ChunkHash] = chunkMeta{
						storedBytes: uint64(entry.StoredBytes),
						rawBytes:    entry.RawBytes,
					}
					if uint64(entry.StoredBytes) > r.limits.MaxDiskBytes-addedChunkBytes {
						return Certificate{}, ErrBound
					}
					addedChunkBytes += uint64(entry.StoredBytes)
				}
			}
			refIncrements[entry.ChunkHash]++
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
	if _, hadResume := r.resumes[operation]; hadResume {
		delete(r.resumes, operation)
		_ = r.root.Remove(resumeName(operation))
		_ = r.root.Remove(resumeTempName(operation))
		_ = syncBackupRoot(r.root)
	}

	for h, meta := range newChunksToAdd {
		r.chunks[h] = chunkMeta{storedBytes: meta.storedBytes, rawBytes: meta.rawBytes, refs: 0}
	}
	for h, inc := range refIncrements {
		meta := r.chunks[h]
		meta.refs += inc
		r.chunks[h] = meta
	}
	recipesMap := make(map[int]ChunkRecipe, len(results))
	for i, res := range results {
		recipesMap[i] = res.recipe
	}
	r.records[certificate.Digest] = backupRecord{
		certificate: certificate,
		rawBytes:    ownBytes,
		recipes:     recipesMap,
		isChunked:   true,
	}
	r.artifacts += len(cuts)
	r.chunkBytes += addedChunkBytes
	r.diskBytes += ownBytes + addedChunkBytes
	committed = true
	return certificate, nil
}
