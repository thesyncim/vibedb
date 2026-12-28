package clusterbackup

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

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
	diskChunks *bytemap.Set,
	verifiedChunks *bytemap.Table[chunkMeta],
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
	for i := range r.records {
		if r.records[i].live && r.records[i].certificate.Operation == op {
			return resumableCheckpoint{}, false
		}
	}
	if cp.ParentBackupID != ([sha256.Size]byte{}) {
		if !r.recordIdx.Has(cp.ParentBackupID[:]) {
			return resumableCheckpoint{}, false
		}
	}
	for _, item := range cp.Completed {
		if item.Recipe.HasParentRef {
			parentRec, ok := r.recordGetLocked(item.Recipe.ParentRefDigest)
			if !ok || int(item.Recipe.ParentRefGroupIndex) >= len(parentRec.certificate.Groups) {
				return resumableCheckpoint{}, false
			}
			continue
		}
		for _, entry := range item.Recipe.Chunks {
			if !diskChunks.Has(entry.ChunkHash[:]) {
				return resumableCheckpoint{}, false
			}
			meta, alreadyVerified := verifiedChunks.Get(entry.ChunkHash[:])
			if !alreadyVerified {
				vMeta, vErr := verifyChunkBlobFile(r.root, entry.ChunkHash, entry.RawBytes, entry.StoredBytes)
				if vErr != nil {
					return resumableCheckpoint{}, false
				}
				meta = vMeta
				verifiedChunks.Put(entry.ChunkHash[:], meta)
			}
			if meta.rawBytes != entry.RawBytes || meta.storedBytes != uint64(entry.StoredBytes) {
				return resumableCheckpoint{}, false
			}
		}
	}
	return cp, true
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
	r.resumePutLocked(cp.Operation, cp)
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
	if r.inFlightOps.Has(operation[:]) {
		return ErrRepository
	}
	cp, exists := r.resumeGetLocked(operation)
	if !exists {
		return nil
	}
	r.resumeDeleteLocked(operation)
	_ = r.root.Remove(resumeName(operation))
	_ = r.root.Remove(resumeTempName(operation))
	for _, item := range cp.Completed {
		for _, entry := range item.Recipe.Chunks {
			if !r.chunks.Has(entry.ChunkHash[:]) &&
				chunkPinCount(&r.activeChunkPins, entry.ChunkHash) == 0 &&
				chunkPinCount(&r.stagingChunks, entry.ChunkHash) == 0 &&
				!r.isChunkPinnedByResumeLocked(entry.ChunkHash) {
				_ = r.root.Remove(chunkName(entry.ChunkHash))
			}
		}
	}
	return syncBackupRoot(r.root)
}
