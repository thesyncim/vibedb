package clusterbackup

import (
	"context"
	"crypto/sha256"
	"errors"
	"hash"
	"io"
	"os"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/raftmember"
)

// PublishedArtifact is an independently opened exact artifact view. Closing
// the repository does not invalidate an already opened view. Bytes are
// streamed directly from the file descriptor and authenticated with SHA-256
// and exact length/EOF verification; any corruption, truncation, or trailing
// bytes fail closed before EOF is reported.
type PublishedArtifact struct {
	file          *os.File
	hash          *backupSHA256State
	expectedHash  [sha256.Size]byte
	expectedBytes uint64
	readBytes     uint64
	remaining     uint64
	digest        [sha256.Size]byte
	verified      bool
	verifyErr     error
	chunked       *chunkedArtifactReader
}

type backupSHA256State struct {
	h hash.Hash
}

type backupHasher struct {
	h   hash.Hash
	buf [512]byte
	sum [sha256.Size]byte
}

var (
	backupSHA256Pool = memlife.NewPool(
		func() *backupSHA256State { return &backupSHA256State{h: sha256.New()} },
		func(s *backupSHA256State) bool { s.h.Reset(); return true },
	)
	backupHasherPool = memlife.NewPool(
		func() *backupHasher { return &backupHasher{h: sha256.New()} },
		func(bh *backupHasher) bool { bh.h.Reset(); return true },
	)
	backupCopyBufPool = memlife.NewPool(
		func() *[32 * 1024]byte { return new([32 * 1024]byte) },
		nil,
	)
)

func acquireBackupSHA256() *backupSHA256State {
	s := backupSHA256Pool.Get()
	s.h.Reset()
	return s
}

func releaseBackupSHA256(s *backupSHA256State) {
	backupSHA256Pool.Put(s)
}

func acquireBackupSHA256Hasher() *backupHasher {
	bh := backupHasherPool.Get()
	bh.h.Reset()
	return bh
}

func releaseBackupSHA256Hasher(bh *backupHasher) {
	backupHasherPool.Put(bh)
}

func newPublishedArtifact(file *os.File, cut GroupCut) *PublishedArtifact {
	return &PublishedArtifact{
		file:          file,
		hash:          acquireBackupSHA256(),
		expectedHash:  cut.ArtifactHash,
		expectedBytes: cut.ArtifactBytes,
		remaining:     cut.ArtifactBytes,
	}
}

func (a *PublishedArtifact) verifiedDigest() ([sha256.Size]byte, uint64, bool) {
	if a == nil {
		return [sha256.Size]byte{}, 0, false
	}
	if a.chunked != nil {
		return a.chunked.verifiedDigest()
	}
	if !a.verified || a.verifyErr != nil {
		return [sha256.Size]byte{}, 0, false
	}
	return a.digest, a.readBytes, true
}

func (a *PublishedArtifact) Read(dst []byte) (int, error) {
	if a == nil {
		return 0, io.EOF
	}
	if a.chunked != nil {
		return a.chunked.Read(dst)
	}
	if a.verifyErr != nil {
		return 0, a.verifyErr
	}
	if a.file == nil {
		return 0, io.EOF
	}
	if a.remaining == 0 {
		if a.verified {
			return 0, io.EOF
		}
		if err := a.finalizeVerification(false); err != nil {
			return 0, err
		}
		return 0, io.EOF
	}
	if len(dst) == 0 {
		return 0, nil
	}
	if uint64(len(dst)) > a.remaining {
		dst = dst[:a.remaining]
	}
	n, err := a.file.Read(dst)
	if n > 0 {
		a.remaining -= uint64(n)
		a.readBytes += uint64(n)
		if a.hash != nil {
			_, _ = a.hash.h.Write(dst[:n])
		}
	}
	if err != nil && !errors.Is(err, io.EOF) {
		a.verifyErr = errors.Join(ErrRepository, ErrArtifactEvidence, err)
		return 0, a.verifyErr
	}
	if a.remaining > 0 {
		if errors.Is(err, io.EOF) {
			a.verifyErr = errors.Join(ErrRepository, ErrArtifactEvidence, io.ErrUnexpectedEOF)
			return 0, a.verifyErr
		}
		return n, nil
	}
	if verifyErr := a.finalizeVerification(errors.Is(err, io.EOF)); verifyErr != nil {
		return 0, verifyErr
	}
	return n, io.EOF
}

func (a *PublishedArtifact) finalizeVerification(sawEOF bool) error {
	if a.verifyErr != nil {
		return a.verifyErr
	}
	if a.verified {
		return nil
	}
	if a.hash == nil || a.readBytes != a.expectedBytes {
		a.verifyErr = errors.Join(ErrRepository, ErrArtifactEvidence)
		return a.verifyErr
	}
	if !sawEOF {
		var probe [1]byte
		extraN, extraErr := a.file.Read(probe[:])
		if extraN != 0 || !errors.Is(extraErr, io.EOF) {
			a.verifyErr = errors.Join(ErrRepository, ErrArtifactEvidence, extraErr)
			return a.verifyErr
		}
	}
	a.hash.h.Sum(a.digest[:0])
	if a.digest != a.expectedHash {
		a.verifyErr = errors.Join(ErrRepository, ErrArtifactEvidence)
		return a.verifyErr
	}
	a.verified = true
	return nil
}

func (a *PublishedArtifact) Close() error {
	if a == nil {
		return nil
	}
	if a.chunked != nil {
		if digest, n, ok := a.chunked.verifiedDigest(); ok {
			a.digest = digest
			a.readBytes = n
			a.verified = true
		}
		err := a.chunked.Close()
		a.chunked = nil
		return err
	}
	if a.file == nil {
		releaseBackupSHA256(a.hash)
		a.hash = nil
		return a.verifyErr
	}
	err := a.file.Close()
	a.file = nil
	releaseBackupSHA256(a.hash)
	a.hash = nil
	a.remaining = 0
	return errors.Join(err, a.verifyErr)
}

func verifyArtifact(file *os.File, cut GroupCut) (uint64, error) {
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() < 0 || uint64(info.Size()) != cut.ArtifactBytes {
		return 0, errors.Join(ErrArtifactEvidence, err)
	}
	hash := acquireBackupSHA256()
	defer releaseBackupSHA256(hash)
	buf := backupCopyBufPool.Get()
	defer backupCopyBufPool.Put(buf)
	n, err := io.CopyBuffer(hash.h, file, buf[:])
	if err != nil || uint64(n) != cut.ArtifactBytes {
		return uint64(n), errors.Join(ErrArtifactEvidence, err)
	}
	var digest [sha256.Size]byte
	hash.h.Sum(digest[:0])
	if digest != cut.ArtifactHash {
		return uint64(n), ErrArtifactEvidence
	}
	return uint64(n), nil
}

func (r *BackupRepository) OpenArtifact(digest [sha256.Size]byte, index int) (*PublishedArtifact, error) {
	if r == nil {
		return nil, ErrRepository
	}
	r.mu.RLock()
	record, ok := r.recordGetLocked(digest)
	if r.closed || r.failed || !ok || index < 0 || index >= len(record.certificate.Groups) {
		r.mu.RUnlock()
		return nil, ErrNotFound
	}
	if _, hasRecipe := record.hasRecipe(index); hasRecipe {
		r.mu.RUnlock()
		r.mu.Lock()
		defer r.mu.Unlock()
		record, ok = r.recordGetLocked(digest)
		if r.closed || r.failed || !ok || index < 0 || index >= len(record.certificate.Groups) {
			return nil, ErrNotFound
		}
		return r.openArtifactLocked(digest, record, index)
	}
	cut := record.certificate.Groups[index]
	file, err := openBackupRegular(r.root, artifactName(digest, index), os.O_RDONLY, 0)
	r.mu.RUnlock()
	if err != nil {
		return nil, errors.Join(ErrRepository, err)
	}
	return openVerifiedFlatArtifact(file, cut)
}

func (r *BackupRepository) openArtifactLocked(digest [sha256.Size]byte, record backupRecord, index int) (*PublishedArtifact, error) {
	if recipe, ok := record.hasRecipe(index); ok {
		if recipe.HasParentRef {
			parentRec, exists := r.recordGetLocked(recipe.ParentRefDigest)
			if !exists || int(recipe.ParentRefGroupIndex) >= len(parentRec.certificate.Groups) {
				return nil, ErrRepository
			}
			return r.openArtifactLocked(recipe.ParentRefDigest, parentRec, int(recipe.ParentRefGroupIndex))
		}
		return r.openChunkedArtifactLocked(recipe)
	}
	cut := record.certificate.Groups[index]
	file, err := openBackupRegular(r.root, artifactName(digest, index), os.O_RDONLY, 0)
	if err != nil {
		return nil, errors.Join(ErrRepository, err)
	}
	return openVerifiedFlatArtifact(file, cut)
}

func openVerifiedFlatArtifact(file *os.File, cut GroupCut) (*PublishedArtifact, error) {
	info, statErr := file.Stat()
	if statErr != nil || !info.Mode().IsRegular() || info.Size() < 0 || uint64(info.Size()) != cut.ArtifactBytes {
		_ = file.Close()
		return nil, errors.Join(ErrRepository, ErrArtifactEvidence, statErr)
	}
	return newPublishedArtifact(file, cut), nil
}

// OpenBackupArtifact implements ArtifactSource without allowing a restore
// caller to select a path or a "latest" file. Operation and complete portable
// group identity must resolve to exactly one published certificate entry;
// ambiguity fails closed.
func (r *BackupRepository) OpenBackupArtifact(ctx context.Context, operation [sha256.Size]byte,
	group raftmember.GroupKey,
) (io.ReadCloser, error) {
	if r == nil || ctx == nil || operation == ([sha256.Size]byte{}) || !validGroup(group) {
		return nil, ErrRepository
	}
	if cause := context.Cause(ctx); cause != nil {
		return nil, cause
	}
	r.mu.RLock()
	if r.closed || r.failed {
		r.mu.RUnlock()
		return nil, ErrRepository
	}
	var digest [sha256.Size]byte
	var record backupRecord
	index, matches := 0, 0
	for i := range r.records {
		rec := &r.records[i]
		if !rec.live || rec.certificate.Operation != operation {
			continue
		}
		for ordinal, cut := range rec.certificate.Groups {
			if cut.Group == group {
				digest, record, index = rec.certificate.Digest, *rec, ordinal
				matches++
			}
		}
	}
	if matches != 1 {
		r.mu.RUnlock()
		return nil, ErrNotFound
	}
	cut := record.certificate.Groups[index]
	_, hasRecipe := record.hasRecipe(index)
	sidecarFile, sidecarMissing, sidecarOpenErr := openBackupSidecarOptional(r.root, consistentSidecarName(digest))
	var file *os.File
	var openErr error
	if !hasRecipe && sidecarOpenErr == nil {
		file, openErr = openBackupRegular(r.root, artifactName(digest, index), os.O_RDONLY, 0)
	}
	r.mu.RUnlock()
	if sidecarOpenErr != nil {
		return nil, errors.Join(ErrRepository, sidecarOpenErr)
	}
	if _, _, sidecarErr := verifyOpenedConsistentSidecar(sidecarFile, sidecarMissing, record); sidecarErr != nil {
		if file != nil {
			_ = file.Close()
		}
		return nil, errors.Join(ErrRepository, sidecarErr)
	}
	if hasRecipe {
		r.mu.Lock()
		defer r.mu.Unlock()
		rec, ok := r.recordGetLocked(digest)
		if r.closed || r.failed || !ok || index < 0 || index >= len(rec.certificate.Groups) {
			return nil, ErrNotFound
		}
		return r.openArtifactLocked(digest, rec, index)
	}
	if openErr != nil {
		return nil, errors.Join(ErrRepository, openErr)
	}
	return openVerifiedFlatArtifact(file, cut)
}
