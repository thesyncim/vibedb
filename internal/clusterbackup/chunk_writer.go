package clusterbackup

import (
	"context"
	"crypto/sha256"
	"errors"
	"hash"
	"os"
	"sync"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb/internal/bytemap"
)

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
	createdByOp    *bytemap.Table[chunkMeta]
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
	w.artifactHash.Sum(artHash[:0])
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
	if meta, exists := w.repo.chunks.Get(chunkHash[:]); exists {
		if meta.rawBytes != rawLen {
			w.repo.mu.Unlock()
			return ErrChunkCorrupt
		}
		incChunkPin(&w.repo.stagingChunks, chunkHash)
		w.repo.mu.Unlock()
		w.recordReusedChunk(chunkHash, rawLen, uint32(meta.storedBytes))
		return nil
	}
	w.repo.mu.Unlock()

	if w.createdByOpMu != nil {
		w.createdByOpMu.Lock()
		if meta, exists := w.createdByOp.Get(chunkHash[:]); exists {
			w.createdByOpMu.Unlock()
			w.repo.mu.Lock()
			if w.repo.closed || w.repo.failed {
				w.repo.mu.Unlock()
				return ErrRepository
			}
			incChunkPin(&w.repo.stagingChunks, chunkHash)
			w.repo.mu.Unlock()
			w.recordReusedChunk(chunkHash, rawLen, uint32(meta.storedBytes))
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
		w.createdByOp.Put(chunkHash[:], chunkMeta{storedBytes: storedBytes, rawBytes: rawLen})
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

func (w *chunkStreamWriter) recordReusedChunk(chunkHash [sha256.Size]byte, rawLen, storedBytes uint32) {
	w.stagedHashes = append(w.stagedHashes, chunkHash)
	w.entries = append(w.entries, ChunkRecipeEntry{
		ChunkHash:   chunkHash,
		RawBytes:    rawLen,
		StoredBytes: storedBytes,
	})
	w.reusedChunks++
	w.savedBytes += uint64(rawLen)
	w.buf = w.buf[:0]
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
	if meta, exists := r.chunks.Get(chunkHash[:]); exists {
		_ = root.Remove(tmpName)
		if meta.rawBytes != rawLen {
			return 0, false, ErrChunkCorrupt
		}
		incChunkPin(&r.stagingChunks, chunkHash)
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
		incChunkPin(&r.stagingChunks, chunkHash)
		return meta.storedBytes, true, nil
	}
	incChunkPin(&r.stagingChunks, chunkHash)
	return uint64(len(encoded)), false, nil
}
