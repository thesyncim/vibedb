package snapshottransfer

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"os"

	"github.com/thesyncim/vibedb/internal/migrationbudget"
)

type exportStage struct {
	repo     *Repository
	tempName string
	file     *os.File
	written  uint64
	aborted  bool
}

func (r *Repository) openExportStage() (*exportStage, error) {
	if r == nil {
		return nil, ErrRepository
	}
	r.mu.RLock()
	if r.closed || r.root == nil {
		r.mu.RUnlock()
		return nil, ErrRepository
	}
	root := r.root
	r.mu.RUnlock()

	var seed [16]byte
	copy(seed[:8], "expstage")
	binary.BigEndian.PutUint64(seed[8:16], r.exportSeq.Add(1))
	_, _, tempName, _ := artifactNames(sha256.Sum256(seed[:]))

	f, err := root.OpenFile(tempName, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, err
	}
	if _, err := f.Seek(DescriptorBytes, io.SeekStart); err != nil {
		_ = f.Close()
		_ = root.Remove(tempName)
		return nil, err
	}
	return &exportStage{repo: r, tempName: tempName, file: f}, nil
}

func (s *exportStage) writeChunk(chunk []byte) error {
	if len(chunk) == 0 {
		return nil
	}
	if s.written > s.repo.limits.MaxArtifactBytes ||
		uint64(len(chunk)) > s.repo.limits.MaxArtifactBytes-s.written {
		return ErrDescriptor
	}
	if err := writeFull(s.file, chunk); err != nil {
		return err
	}
	s.written += uint64(len(chunk))
	return nil
}

func (s *exportStage) abort() {
	if s == nil || s.aborted {
		return
	}
	s.aborted = true
	if s.file != nil {
		_ = s.file.Close()
		s.file = nil
	}
	if s.tempName != "" && s.repo != nil {
		s.repo.mu.RLock()
		if !s.repo.closed && s.repo.root != nil {
			_ = s.repo.root.Remove(s.tempName)
		}
		s.repo.mu.RUnlock()
	}
}

func (s *exportStage) commit(
	ctx context.Context,
	lease *migrationbudget.Lease,
	d Descriptor,
) error {
	if ctx == nil {
		return migrationbudget.ErrInvalidConfig
	}
	r := s.repo
	if !d.Valid() || d.ArtifactBytes != s.written || d.ArtifactBytes > r.limits.MaxArtifactBytes {
		return ErrDescriptor
	}
	var raw [DescriptorBytes]byte
	encoded, _ := AppendDescriptor(raw[:0], d)
	if _, err := s.file.WriteAt(encoded, 0); err != nil {
		return err
	}
	if err := s.file.Sync(); err != nil {
		return err
	}
	if err := s.file.Close(); err != nil {
		s.file = nil
		return err
	}
	s.file = nil

	r.mu.Lock()
	if r.closed || r.root == nil {
		r.mu.Unlock()
		return ErrRepository
	}
	var rec *record
	if existing := r.recordGetLocked(d.ArtifactHash); existing != nil {
		if existing.descriptor != d {
			r.mu.Unlock()
			return ErrStaleFence
		}
		if existing.complete {
			r.mu.Unlock()
			s.abort()
			return nil
		}
		if existing.finishing || existing.appending {
			r.mu.Unlock()
			return ErrArtifactBusy
		}
		growth := uint64(0)
		if d.ArtifactBytes > existing.stageBytes {
			growth = d.ArtifactBytes - existing.stageBytes
		}
		if !r.canAddDisk(growth) {
			r.mu.Unlock()
			return ErrBound
		}
		if existing.stageFile != nil {
			if err := existing.stageFile.Close(); err != nil {
				r.mu.Unlock()
				return err
			}
			existing.stageFile = nil
		}
		if err := replaceRepositoryEntry(r.root, s.tempName, existing.stage); err != nil {
			r.mu.Unlock()
			return err
		}
		s.aborted = true
		if growth != 0 {
			r.addDisk(growth)
		}
		existing.stageBytes = d.ArtifactBytes
		existing.offset = d.ArtifactBytes
		if err := syncRoot(r.root); err != nil {
			r.mu.Unlock()
			return errors.Join(ErrOutcomeUnknown, err)
		}
		rec = existing
	} else {
		if r.recordCountLocked() == r.limits.MaxArtifacts {
			r.mu.Unlock()
			return ErrBound
		}
		needed := uint64(DescriptorBytes) + d.ArtifactBytes
		if !r.canAddDisk(needed) {
			r.mu.Unlock()
			return ErrBound
		}
		stageName, _, _, publishedName := artifactNames(d.ArtifactHash)
		if err := r.root.Rename(s.tempName, stageName); err != nil {
			r.mu.Unlock()
			return err
		}
		s.aborted = true
		rec = &record{
			descriptor: d, stage: stageName, published: publishedName,
			offset: d.ArtifactBytes, stageBytes: d.ArtifactBytes,
		}
		r.addDisk(needed)
		r.recordPutLocked(d.ArtifactHash, rec)
		if err := syncRoot(r.root); err != nil {
			r.mu.Unlock()
			return errors.Join(ErrOutcomeUnknown, err)
		}
	}
	r.mu.Unlock()

	if finishErr := r.finish(ctx, lease, rec); finishErr != nil {
		offset, complete, settleErr := r.OffsetContextWithLease(ctx, lease, d)
		if settleErr == nil && complete && offset == d.ArtifactBytes {
			return nil
		}
		return errors.Join(finishErr, settleErr)
	}
	return nil
}
