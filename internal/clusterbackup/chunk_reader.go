package clusterbackup

import (
	"crypto/sha256"
	"errors"
	"hash"
	"io"
	"os"
	"sync"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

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
	var seen bytemap.Set
	seen.Reserve(len(recipe.Chunks))
	defer seen.Close()
	for _, entry := range recipe.Chunks {
		if !seen.Add(entry.ChunkHash[:]) {
			continue
		}
		incChunkPin(&r.activeChunkPins, entry.ChunkHash)
		pinned = append(pinned, entry.ChunkHash)
	}
	var unpinOnce sync.Once
	releasePins := func() {
		unpinOnce.Do(func() {
			r.mu.Lock()
			defer r.mu.Unlock()
			removedAny := false
			for _, hash := range pinned {
				if p, ok := r.activeChunkPins.GetPtr(hash[:]); ok && *p > 1 {
					*p--
					continue
				}
				r.activeChunkPins.Delete(hash[:])
				if !r.closed && !r.failed && r.root != nil {
					if !r.chunks.Has(hash[:]) &&
						chunkPinCount(&r.stagingChunks, hash) == 0 &&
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
	if cr.closed || cr.finished {
		return 0, io.EOF
	}
	for cr.bufOff >= len(cr.buf) {
		if cr.chunkIdx >= len(cr.recipe.Chunks) {
			return 0, cr.finish()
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
		cr.readBuf = chunkReadBuffer(cr.readBuf, int(entry.StoredBytes))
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
		return n, cr.finish()
	}
	return n, nil
}

func chunkReadBuffer(dst []byte, size int) []byte {
	if cap(dst) < size {
		return make([]byte, size)
	}
	return dst[:size]
}

func (cr *chunkedArtifactReader) finish() error {
	var got [sha256.Size]byte
	cr.hasher.Sum(got[:0])
	if cr.totalRead != cr.recipe.ArtifactBytes || got != cr.recipe.ArtifactHash {
		return ErrArtifactEvidence
	}
	cr.finished = true
	return io.EOF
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
