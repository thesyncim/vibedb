package snapshottransfer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"

	"github.com/thesyncim/vibedb/internal/migrationbudget"
)

// Offset returns the exact durably acknowledged resume point.
func (r *Repository) Offset(d Descriptor) (uint64, bool, error) {
	return r.OffsetContext(context.Background(), d)
}

// OffsetContext is the cancellation-aware resume lookup used by live
// migration paths. Recovery callers may continue using Offset.
func (r *Repository) OffsetContext(ctx context.Context, d Descriptor) (uint64, bool, error) {
	return r.offsetContext(ctx, nil, d)
}

// OffsetContextWithLease carries an already held local phase lease into a
// staged-artifact final verification. This prevents a pressure pause from
// waiting while the caller still owns its active permit.
func (r *Repository) OffsetContextWithLease(
	ctx context.Context, lease *migrationbudget.Lease, d Descriptor,
) (uint64, bool, error) {
	return r.offsetContext(ctx, lease, d)
}

func (r *Repository) offsetContext(
	ctx context.Context, lease *migrationbudget.Lease, d Descriptor,
) (uint64, bool, error) {
	r.mu.RLock()
	if r.closed || !d.Valid() || d.ArtifactBytes > r.limits.MaxArtifactBytes {
		r.mu.RUnlock()
		return 0, false, ErrDescriptor
	}
	rec := r.recordGetLocked(d.ArtifactHash)
	if rec == nil {
		r.mu.RUnlock()
		return 0, false, nil
	}
	if rec.descriptor != d {
		r.mu.RUnlock()
		return 0, false, ErrStaleFence
	}
	shouldFinish := !rec.complete && rec.offset == d.ArtifactBytes
	if !shouldFinish {
		offset, complete := rec.offset, rec.complete
		r.mu.RUnlock()
		return offset, complete, nil
	}
	r.mu.RUnlock()
	if err := r.finish(ctx, lease, rec); err != nil {
		r.mu.RLock()
		offset := rec.offset
		r.mu.RUnlock()
		return offset, false, err
	}
	r.mu.RLock()
	offset, complete := rec.offset, rec.complete
	r.mu.RUnlock()
	return offset, complete, nil
}

// Append verifies, writes, fsyncs, and advances one exact contiguous chunk.
// An exact retry is idempotent. Reordered or overlapping bytes fail closed.
func (r *Repository) Append(d Descriptor, offset uint64, chunk []byte, digest [sha256.Size]byte) (uint64, bool, error) {
	return r.AppendContext(context.Background(), d, offset, chunk, digest)
}

// AppendContext is the cancellation-aware contiguous append used by live
// receiver/export paths. It preserves Append's durable cursor semantics.
func (r *Repository) AppendContext(ctx context.Context, d Descriptor, offset uint64, chunk []byte, digest [sha256.Size]byte) (uint64, bool, error) {
	return r.appendContext(ctx, nil, d, offset, chunk, digest)
}

func (r *Repository) appendContext(ctx context.Context, lease *migrationbudget.Lease, d Descriptor, offset uint64, chunk []byte, digest [sha256.Size]byte) (uint64, bool, error) {
	if ctx == nil {
		return 0, false, migrationbudget.ErrInvalidConfig
	}
	if r == nil || !d.Valid() || d.ArtifactBytes > r.limits.MaxArtifactBytes ||
		len(chunk) == 0 || len(chunk) > int(d.ChunkBytes) ||
		offset > d.ArtifactBytes || uint64(len(chunk)) > d.ArtifactBytes-offset {
		return 0, false, ErrChunk
	}
	if sha256.Sum256(chunk) != digest {
		return 0, false, ErrChunk
	}
	return r.appendVerifiedContext(ctx, lease, d, offset, chunk)
}

// appendVerifiedContext appends one chunk whose integrity has already been
// authenticated by the caller (public Append* verifies the chunk SHA-256
// outside r.mu before calling here; Receiver verifies the wire digest once
// before appending). Per-artifact stage writes, fsyncs, and cursor persistence
// run under rec.appendMu outside global r.mu so concurrent artifacts and
// readers are never stalled behind another artifact's fsync.
func (r *Repository) appendVerifiedContext(
	ctx context.Context, lease *migrationbudget.Lease, d Descriptor, offset uint64, chunk []byte,
) (uint64, bool, error) {
	if ctx == nil {
		return 0, false, migrationbudget.ErrInvalidConfig
	}
	if r == nil || !d.Valid() || d.ArtifactBytes > r.limits.MaxArtifactBytes ||
		len(chunk) == 0 || len(chunk) > int(d.ChunkBytes) ||
		offset > d.ArtifactBytes || uint64(len(chunk)) > d.ArtifactBytes-offset {
		return 0, false, ErrChunk
	}
	for {
		curOffset, complete, finishRec, dupRec, dupFile, retry, err := r.appendVerifiedOnce(d, offset, chunk)
		if retry {
			continue
		}
		if dupFile != nil {
			equal := fileBytesEqual(dupFile, offset, chunk)
			dupRec.readers.Add(^uint32(0))
			r.inflight.Done()
			if equal {
				return curOffset, complete, nil
			}
			return curOffset, complete, ErrChunk
		}
		if finishRec != nil {
			finishErr := r.finish(ctx, lease, finishRec)
			r.mu.RLock()
			curOffset, complete = finishRec.offset, finishRec.complete
			r.mu.RUnlock()
			if finishErr != nil {
				return curOffset, false, finishErr
			}
		}
		return curOffset, complete, err
	}
}

func (r *Repository) appendVerifiedOnce(
	d Descriptor, offset uint64, chunk []byte,
) (curOffset uint64, complete bool, finishRec, dupRec *record, dupFile *os.File, retry bool, err error) {
	r.mu.RLock()
	if r.closed || r.root == nil {
		r.mu.RUnlock()
		return 0, false, nil, nil, nil, false, ErrChunk
	}
	rec := r.recordGetLocked(d.ArtifactHash)
	r.mu.RUnlock()

	if rec == nil {
		r.mu.Lock()
		if r.closed || r.root == nil {
			r.mu.Unlock()
			return 0, false, nil, nil, nil, false, ErrChunk
		}
		rec, err = r.ensure(d)
		r.mu.Unlock()
		if err != nil {
			return 0, false, nil, nil, nil, false, err
		}
	} else if rec.descriptor != d {
		return 0, false, nil, nil, nil, false, ErrStaleFence
	}

	// Acquire per-record appendMu outside r.mu to avoid lock inversion.
	rec.appendMu.Lock()
	defer rec.appendMu.Unlock()
	inflightHeld := false
	defer func() {
		if inflightHeld {
			r.inflight.Done()
		}
	}()
	var closeOpened *os.File
	defer func() {
		if closeOpened != nil {
			_ = closeOpened.Close()
		}
	}()

	r.mu.Lock()
	muLocked := true
	defer func() {
		if muLocked {
			r.mu.Unlock()
		}
	}()
	unlockMu := func() {
		r.mu.Unlock()
		muLocked = false
	}

	if r.closed || r.root == nil {
		return 0, false, nil, nil, nil, false, ErrChunk
	}
	if r.recordGetLocked(d.ArtifactHash) != rec {
		// Record was retired while waiting on rec.appendMu; re-resolve.
		return 0, false, nil, nil, nil, true, nil
	}
	if rec.descriptor != d {
		return 0, false, nil, nil, nil, false, ErrStaleFence
	}
	if !rec.complete && rec.offset == d.ArtifactBytes {
		return rec.offset, false, rec, nil, nil, false, nil
	}
	if offset < rec.offset || rec.complete {
		curOffset, complete = rec.offset, rec.complete
		if offset > curOffset || uint64(len(chunk)) > curOffset-offset {
			return curOffset, complete, nil, nil, nil, false, ErrChunk
		}
		if complete {
			if rec.file == nil {
				return curOffset, complete, nil, nil, nil, false, ErrChunk
			}
			rec.readers.Add(1)
			r.inflight.Add(1)
			return curOffset, complete, nil, rec, rec.file, false, nil
		}
		rec.appending = true
		r.inflight.Add(1)
		inflightHeld = true
		root, stageFile, stageName := r.root, rec.stageFile, rec.stage
		unlockMu()

		equal, opened := stageBytesEqual(root, stageFile, stageName, offset, chunk)

		r.mu.Lock()
		muLocked = true
		closeOpened = r.adoptStageFileLocked(d, rec, opened)
		rec.appending = false
		if equal {
			return curOffset, complete, nil, nil, nil, false, nil
		}
		return curOffset, complete, nil, nil, nil, false, ErrChunk
	}
	if offset > rec.offset {
		return rec.offset, false, nil, nil, nil, false, ErrChunk
	}
	if rec.finishing {
		return rec.offset, false, nil, nil, nil, false, ErrArtifactBusy
	}
	if rec.tempLive {
		return rec.offset, false, nil, nil, nil, false, ErrOutcomeUnknown
	}
	targetEnd := offset + uint64(len(chunk))
	reservedData := uint64(0)
	if targetEnd > rec.stageBytes {
		reservedData = targetEnd - rec.stageBytes
	}
	if !r.addDisk(reservedData + cursorBytes) {
		return rec.offset, false, nil, nil, nil, false, ErrBound
	}
	rec.appending = true
	r.inflight.Add(1)
	inflightHeld = true
	root, stageFile, stageName := r.root, rec.stageFile, rec.stage
	unlockMu()

	var opened *os.File
	if stageFile == nil {
		var openErr error
		opened, openErr = openRegular(root, stageName, os.O_RDWR, 0)
		if openErr != nil {
			r.mu.Lock()
			muLocked = true
			r.subtractDisk(reservedData + cursorBytes)
			rec.appending = false
			return rec.offset, false, nil, nil, nil, false, openErr
		}
		stageFile = opened
	}

	written, writeErr := stageFile.WriteAt(chunk, int64(DescriptorBytes)+int64(offset))
	if writeErr == nil && written != len(chunk) {
		writeErr = io.ErrShortWrite
	}
	syncErr := error(nil)
	if writeErr == nil {
		syncErr = stageFile.Sync()
	}
	ioErr := errors.Join(writeErr, syncErr)
	physicalEnd := min(targetEnd, offset+uint64(max(written, 0)))

	r.mu.Lock()
	muLocked = true
	closeOpened = r.adoptStageFileLocked(d, rec, opened)
	actualGrowth := uint64(0)
	if physicalEnd > rec.stageBytes {
		actualGrowth = physicalEnd - rec.stageBytes
		rec.stageBytes = physicalEnd
	}
	unusedData := reservedData - actualGrowth
	if ioErr != nil {
		r.subtractDisk(unusedData + cursorBytes)
		rec.appending = false
		return rec.offset, false, nil, nil, nil, false, ioErr
	}
	if r.closed {
		r.subtractDisk(unusedData + cursorBytes)
		rec.appending = false
		return rec.offset, false, nil, nil, nil, false, ErrRepository
	}
	if unusedData != 0 {
		r.subtractDisk(unusedData)
	}
	rec.tempLive = true
	fault := r.fault
	unlockMu()
	if closeOpened != nil {
		_ = closeOpened.Close()
		closeOpened = nil
	}

	persistErr := r.persistCursorOutOfLock(root, rec, targetEnd, fault)

	r.mu.Lock()
	muLocked = true
	if persistErr == nil {
		rec.offset = targetEnd
	}
	curOffset, complete = rec.offset, rec.complete
	rec.appending = false
	if persistErr != nil {
		return curOffset, false, nil, nil, nil, false, persistErr
	}
	if targetEnd == d.ArtifactBytes {
		return curOffset, complete, rec, nil, nil, false, nil
	}
	return curOffset, complete, nil, nil, nil, false, nil
}

func (r *Repository) adoptStageFileLocked(d Descriptor, rec *record, opened *os.File) *os.File {
	if opened == nil {
		return nil
	}
	if rec.stageFile == nil && !r.closed && r.recordGetLocked(d.ArtifactHash) == rec && !rec.complete {
		rec.stageFile = opened
		return nil
	}
	return opened
}

func stageBytesEqual(root *os.Root, stageFile *os.File, stageName string, offset uint64, expected []byte) (bool, *os.File) {
	if stageFile != nil {
		return fileBytesEqual(stageFile, offset, expected), nil
	}
	f, err := openRegular(root, stageName, os.O_RDWR, 0)
	if err != nil {
		return false, nil
	}
	return fileBytesEqual(f, offset, expected), f
}

func fileBytesEqual(f *os.File, offset uint64, expected []byte) bool {
	if f == nil {
		return false
	}
	var scratch [32 << 10]byte
	position := int64(DescriptorBytes) + int64(offset)
	for len(expected) != 0 {
		count := min(len(expected), len(scratch))
		part := scratch[:count]
		if _, err := f.ReadAt(part, position); err != nil {
			return false
		}
		if !bytes.Equal(part, expected[:count]) {
			return false
		}
		expected = expected[count:]
		position += int64(count)
	}
	return true
}

func (r *Repository) ensure(d Descriptor) (*record, error) {
	if rec := r.recordGetLocked(d.ArtifactHash); rec != nil {
		if rec.descriptor != d {
			return nil, ErrStaleFence
		}
		return rec, nil
	}
	if r.recordCountLocked() == r.limits.MaxArtifacts ||
		!r.canAddDisk(DescriptorBytes) {
		return nil, ErrBound
	}
	stage, _, _, published := artifactNames(d.ArtifactHash)
	f, err := r.root.OpenFile(stage, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, err
	}
	var raw [DescriptorBytes]byte
	encoded, _ := AppendDescriptor(raw[:0], d)
	err = writeFull(f, encoded)
	if err == nil {
		err = f.Sync()
	}
	if err != nil {
		_ = f.Close()
		_ = r.root.Remove(stage)
		return nil, err
	}
	rec := &record{descriptor: d, stage: stage, published: published, stageFile: f}
	if !r.addDisk(DescriptorBytes) {
		_ = f.Close()
		_ = r.root.Remove(stage)
		return nil, ErrBound
	}
	r.recordPutLocked(d.ArtifactHash, rec)
	if err = syncRoot(r.root); err != nil {
		return rec, errors.Join(ErrOutcomeUnknown, err)
	}
	return rec, nil
}

func (r *Repository) finish(ctx context.Context, lease *migrationbudget.Lease, rec *record) error {
	if r == nil || ctx == nil || rec == nil {
		return migrationbudget.ErrInvalidConfig
	}
	rec.finishMu.Lock()
	defer rec.finishMu.Unlock()
	// Snapshot immutable names and the verifier under a short lock. The
	// potentially slow hash/manifest pass runs without the repository mutex, so
	// peer chunk reads and foreground repository callers are not serialized
	// behind a paced wait.
	r.mu.Lock()
	if r.closed || r.root == nil || rec.complete {
		r.mu.Unlock()
		return nil
	}
	if r.recordGetLocked(rec.descriptor.ArtifactHash) != rec {
		r.mu.Unlock()
		return ErrStaleFence
	}
	if rec.finishing || rec.appending {
		r.mu.Unlock()
		return ErrArtifactBusy
	}
	rec.finishing = true
	r.inflight.Add(1)
	root := r.root
	stage, published := rec.stage, rec.published
	stageFile := rec.stageFile
	rec.stageFile = nil
	descriptor := rec.descriptor
	budget, budgeted, verify := r.budget, r.budgeted, r.verify
	r.mu.Unlock()
	defer r.inflight.Done()
	defer func() {
		r.mu.Lock()
		rec.finishing = false
		r.mu.Unlock()
	}()

	var f *os.File
	var err error
	fromStage := false
	if stageFile != nil {
		f = stageFile
		fromStage = true
	} else {
		f, err = openRegular(root, stage, os.O_RDONLY, 0)
		fromStage = err == nil
		if errors.Is(err, os.ErrNotExist) {
			f, err = openRegular(root, published, os.O_RDONLY, 0)
		}
		if err != nil {
			return err
		}
	}
	err = verifyArtifactFile(ctx, budget, lease, budgeted, verify, f, descriptor)
	err = errors.Join(err, f.Close())
	if err != nil {
		return err
	}

	// Reacquire the repository lock only for the durable publication transition.
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.root == nil {
		return ErrRepository
	}
	if r.recordGetLocked(descriptor.ArtifactHash) != rec {
		return ErrStaleFence
	}
	if rec.complete {
		return nil
	}
	if rec.offset != descriptor.ArtifactBytes {
		return ErrChunk
	}
	_, cursor, _, _ := artifactNames(descriptor.ArtifactHash)
	if fromStage {
		if err = r.root.Rename(stage, published); err != nil {
			return err
		}
		if err = r.inject(faultAfterPublishRename); err != nil {
			return errors.Join(ErrOutcomeUnknown, err)
		}
	}
	removeErr := r.root.Remove(cursor)
	if removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
		return removeErr
	}
	if rec.cursorLive {
		rec.cursorLive = false
		r.subtractDisk(cursorBytes)
	}
	if err = r.inject(faultAfterCursorRemove); err != nil {
		return errors.Join(ErrOutcomeUnknown, err)
	}
	if err = syncRoot(r.root); err != nil {
		return errors.Join(ErrOutcomeUnknown, err)
	}
	if err = r.inject(faultAfterPublishSync); err != nil {
		return errors.Join(ErrOutcomeUnknown, err)
	}
	publishedFile, err := openRegular(r.root, published, os.O_RDONLY, 0)
	if err != nil {
		return err
	}
	rec.file = publishedFile
	rec.complete = true
	return nil
}
