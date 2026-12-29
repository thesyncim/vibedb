package clusterbackup

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

func verifyChunkBlobFile(root *os.Root, chunkHash [sha256.Size]byte, expectedRawBytes, expectedStoredBytes uint32) (chunkMeta, error) {
	minBytes := int64(chunkBlobHeaderBytes + chunkBlobTrailerBytes + 1)
	maxBytes := int64(chunkBlobHeaderBytes) + int64(MaxDedupChunkBytes) + int64(chunkBlobTrailerBytes)
	if expectedStoredBytes != 0 {
		minBytes, maxBytes = int64(expectedStoredBytes), int64(expectedStoredBytes)
	}
	raw, err := readBackupFile(root, chunkName(chunkHash), minBytes, maxBytes, nil)
	if err != nil {
		return chunkMeta{}, fmt.Errorf("%w: chunk %x: %v", ErrChunkCorrupt, chunkHash[:8], err)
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

func (r *BackupRepository) verifyRecipeChunksLocked(
	recipe ChunkRecipe,
	diskChunks *bytemap.Set,
	verifiedChunks *bytemap.Table[chunkMeta],
	onEntry func(ChunkRecipeEntry, chunkMeta),
) error {
	for _, entry := range recipe.Chunks {
		if !diskChunks.Has(entry.ChunkHash[:]) {
			return errors.Join(ErrRepository, ErrChunkCorrupt)
		}
		meta, alreadyVerified := verifiedChunks.Get(entry.ChunkHash[:])
		if !alreadyVerified {
			vMeta, vErr := verifyChunkBlobFile(r.root, entry.ChunkHash, entry.RawBytes, entry.StoredBytes)
			if vErr != nil {
				return errors.Join(ErrRepository, vErr)
			}
			meta = vMeta
			verifiedChunks.Put(entry.ChunkHash[:], meta)
		} else if meta.rawBytes != entry.RawBytes || meta.storedBytes != uint64(entry.StoredBytes) {
			return errors.Join(ErrRepository, ErrChunkCorrupt)
		}
		if onEntry != nil {
			onEntry(entry, meta)
		}
	}
	return nil
}

func (r *BackupRepository) loadAndValidateResumeCheckpointLocked(
	op [sha256.Size]byte,
	diskChunks *bytemap.Set,
	verifiedChunks *bytemap.Table[chunkMeta],
) (resumableCheckpoint, bool) {
	raw, err := readBackupFile(r.root, resumeName(op), 1, AbsoluteMaxResumeCheckpointBytes, nil)
	if err != nil {
		return resumableCheckpoint{}, false
	}
	cp, err := openResumableCheckpoint(raw)
	if err != nil || cp.Operation != op {
		return resumableCheckpoint{}, false
	}
	// If already committed as a live backup, checkpoint is stale.
	if _, matches := r.findRecordByOperationLocked(op); matches > 0 {
		return resumableCheckpoint{}, false
	}
	if cp.ParentBackupID != ([sha256.Size]byte{}) && !r.recordIdx.Has(cp.ParentBackupID[:]) {
		return resumableCheckpoint{}, false
	}
	for _, item := range cp.Completed {
		if item.Recipe.HasParentRef {
			parentRec, ok := r.recordGetLocked(item.Recipe.ParentRefDigest)
			if !ok || int(item.Recipe.ParentRefGroupIndex) >= len(parentRec.certificate.Groups) {
				return resumableCheckpoint{}, false
			}
			continue
		}
		if err := r.verifyRecipeChunksLocked(item.Recipe, diskChunks, verifiedChunks, nil); err != nil {
			return resumableCheckpoint{}, false
		}
	}
	return cp, true
}

func (r *BackupRepository) writeResumeCheckpointLocked(cp resumableCheckpoint) error {
	raw, err := appendResumableCheckpoint(nil, cp)
	if err != nil {
		return err
	}
	if err := publishAtomicFile(r.root, resumeTempName(cp.Operation), resumeName(cp.Operation), raw, true, true); err != nil {
		return errors.Join(err)
	}
	r.resumePutLocked(cp.Operation, cp)
	return nil
}
