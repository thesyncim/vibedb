package snapshottransfer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"io/fs"
	"os"
)

const cursorBytes = 48

var cursorMagic = [8]byte{'V', 'B', 'S', 'C', 'U', 'R', 0, 0}

func (r *Repository) recover() error {
	entries, err := fs.ReadDir(r.root.FS(), ".")
	if err != nil {
		return err
	}
	// Cursor temporaries are never authoritative. A synced cursor or published
	// artifact is the only recovery boundary.
	for _, entry := range entries {
		kind, _, ok := parseArtifactName(entry.Name())
		if ok && kind == 't' {
			if err := r.root.Remove(entry.Name()); err != nil {
				return err
			}
		}
	}
	// The abandoning namespace is the commit point for a replicated
	// abandonment witness. Unlike release, it may contain a partial stage, so
	// recovery validates only its exact descriptor and hard size bound before
	// completing deletion. It can never become visible again.
	for _, entry := range entries {
		kind, hash, ok := parseArtifactName(entry.Name())
		if ok && kind == 'a' {
			if entry.Type()&fs.ModeType != 0 {
				return ErrRepository
			}
			file, openErr := openRegular(r.root, entry.Name(), os.O_RDONLY, 0)
			if openErr != nil {
				return openErr
			}
			var raw [DescriptorBytes]byte
			_, readErr := io.ReadFull(file, raw[:])
			d, descriptorErr := OpenDescriptor(raw[:])
			info, statErr := file.Stat()
			closeErr := file.Close()
			if readErr != nil || descriptorErr != nil || statErr != nil || closeErr != nil ||
				d.ArtifactHash != hash || d.ArtifactBytes > r.limits.MaxArtifactBytes ||
				info.Size() < DescriptorBytes || uint64(info.Size()-DescriptorBytes) > d.ArtifactBytes {
				return errors.Join(ErrRepository, readErr, descriptorErr, statErr, closeErr)
			}
			_, cursor, _, _ := artifactNames(hash)
			if removeErr := r.root.Remove(cursor); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
				return removeErr
			}
			if removeErr := r.root.Remove(entry.Name()); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
				return removeErr
			}
		}
	}
	// The deleting namespace is a durable release commit point. Once a
	// publication has been renamed here, recovery must finish reclamation and
	// must never make it visible again.
	for _, entry := range entries {
		kind, hash, ok := parseArtifactName(entry.Name())
		if ok && kind == 'd' {
			if entry.Type()&fs.ModeType != 0 {
				return ErrRepository
			}
			file, err := openRegular(r.root, entry.Name(), os.O_RDONLY, 0)
			if err != nil {
				return err
			}
			var raw [DescriptorBytes]byte
			_, readErr := io.ReadFull(file, raw[:])
			d, descriptorErr := OpenDescriptor(raw[:])
			info, statErr := file.Stat()
			verifyErr := error(nil)
			if readErr == nil && descriptorErr == nil && statErr == nil && d.ArtifactBytes <= r.limits.MaxArtifactBytes &&
				d.ArtifactHash == hash && info.Size() == int64(DescriptorBytes)+int64(d.ArtifactBytes) {
				verifyErr = verifyArtifactFile(context.Background(), r.budget, nil, r.budgeted, r.verify, file, d)
			} else {
				verifyErr = ErrRepository
			}
			if closeErr := file.Close(); readErr != nil || descriptorErr != nil || statErr != nil || verifyErr != nil || closeErr != nil {
				return errors.Join(ErrRepository, readErr, descriptorErr, statErr, verifyErr, closeErr)
			}
			if err := r.root.Remove(entry.Name()); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
	}
	if err := syncRoot(r.root); err != nil {
		return err
	}
	entries, err = fs.ReadDir(r.root.FS(), ".")
	if err != nil {
		return err
	}
	for _, entry := range entries {
		kind, hash, ok := parseArtifactName(entry.Name())
		if !ok || (kind != 's' && kind != 'p') {
			continue
		}
		if entry.Type()&fs.ModeType != 0 {
			return ErrRepository
		}
		if existing := r.recordGetLocked(hash); existing != nil {
			if existing.complete && kind == 's' {
				if err := r.root.Remove(entry.Name()); err != nil {
					return err
				}
				_, cursor, _, _ := artifactNames(hash)
				_ = r.root.Remove(cursor)
				continue
			}
			return ErrRepository
		}
		if r.recordCountLocked() == r.limits.MaxArtifacts {
			return ErrBound
		}
		file, err := openRegular(r.root, entry.Name(), os.O_RDONLY, 0)
		if err != nil {
			return err
		}
		var raw [DescriptorBytes]byte
		_, readErr := io.ReadFull(file, raw[:])
		info, statErr := file.Stat()
		if readErr != nil || statErr != nil {
			_ = file.Close()
			return errors.Join(ErrRepository, readErr, statErr)
		}
		d, err := OpenDescriptor(raw[:])
		if err != nil || d.ArtifactHash != hash || d.ArtifactBytes > r.limits.MaxArtifactBytes ||
			info.Size() < DescriptorBytes || uint64(info.Size()-DescriptorBytes) > d.ArtifactBytes {
			_ = file.Close()
			return errors.Join(ErrRepository, err)
		}
		stage, cursor, _, published := artifactNames(hash)
		rec := &record{descriptor: d, stage: stage, published: published,
			complete: kind == 'p'}
		if rec.complete {
			rec.offset = d.ArtifactBytes
			if verifyErr := verifyArtifactFile(context.Background(), r.budget, nil, r.budgeted, r.verify, file, d); verifyErr != nil {
				_ = file.Close()
				return verifyErr
			}
			rec.file = file
			_ = r.root.Remove(cursor)
		} else {
			_ = file.Close()
			rec.offset, err = r.readCursor(cursor, hash)
			if errors.Is(err, os.ErrNotExist) {
				rec.offset, err = 0, nil
			} else if err == nil {
				rec.cursorLive = true
			}
			if err != nil || rec.offset > uint64(info.Size()-DescriptorBytes) {
				return errors.Join(ErrRepository, err)
			}
			if err := r.truncateStage(stage, rec.offset); err != nil {
				return err
			}
			rec.stageBytes = rec.offset
		}
		r.recordPutLocked(hash, rec)
		owned := uint64(DescriptorBytes) + rec.stageBytes
		if rec.complete {
			owned = uint64(DescriptorBytes) + d.ArtifactBytes
		}
		if rec.cursorLive {
			owned += cursorBytes
		}
		if !r.addDisk(owned) {
			return ErrBound
		}
	}
	entries, err = fs.ReadDir(r.root.FS(), ".")
	if err != nil {
		return err
	}
	for _, entry := range entries {
		kind, hash, ok := parseArtifactName(entry.Name())
		if ok && kind == 'c' {
			rec := r.recordGetLocked(hash)
			if rec == nil || rec.complete {
				if err := r.root.Remove(entry.Name()); err != nil {
					return err
				}
			}
		}
	}
	for _, rec := range r.records {
		if rec != nil && !rec.complete && rec.offset == rec.descriptor.ArtifactBytes {
			if err := r.finish(context.Background(), nil, rec); err != nil {
				return err
			}
		}
	}
	return syncRoot(r.root)
}

func (r *Repository) readCursor(name string, hash [sha256.Size]byte) (uint64, error) {
	f, err := openRegular(r.root, name, os.O_RDONLY, 0)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	var raw [cursorBytes]byte
	if _, err = io.ReadFull(f, raw[:]); err != nil {
		return 0, err
	}
	var extra [1]byte
	if n, readErr := f.Read(extra[:]); n != 0 || !errors.Is(readErr, io.EOF) {
		return 0, ErrRepository
	}
	if !bytes.Equal(raw[:8], cursorMagic[:]) || !bytes.Equal(raw[8:40], hash[:]) {
		return 0, ErrRepository
	}
	return binary.BigEndian.Uint64(raw[40:48]), nil
}

// persistCursorOutOfLock atomically persists the durable resume cursor without
// holding r.mu across disk or directory fsyncs. Callers must hold rec.appendMu,
// have rec.appending and rec.tempLive set, hold r.inflight, and have already
// reserved cursorBytes in r.diskBytes.
func (r *Repository) persistCursorOutOfLock(
	root *os.Root, rec *record, offset uint64, fault func(repositoryFault) error,
) error {
	_, cursor, temporary, _ := artifactNames(rec.descriptor.ArtifactHash)
	f, err := root.OpenFile(temporary, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		r.mu.Lock()
		if rec.tempLive {
			rec.tempLive = false
			r.subtractDisk(cursorBytes)
		}
		r.mu.Unlock()
		return err
	}
	renamed := false
	defer func() {
		if !renamed {
			if removeErr := root.Remove(temporary); removeErr == nil || errors.Is(removeErr, os.ErrNotExist) {
				r.mu.Lock()
				if rec.tempLive {
					rec.tempLive = false
					r.subtractDisk(cursorBytes)
				}
				r.mu.Unlock()
			}
		}
	}()
	var raw [cursorBytes]byte
	copy(raw[:8], cursorMagic[:])
	copy(raw[8:40], rec.descriptor.ArtifactHash[:])
	binary.BigEndian.PutUint64(raw[40:48], offset)
	if err = writeFull(f, raw[:]); err == nil {
		err = f.Sync()
	}
	err = errors.Join(err, f.Close())
	if err != nil {
		return err
	}
	if fault != nil {
		if err = fault(faultAfterCursorTempSync); err != nil {
			return errors.Join(ErrOutcomeUnknown, err)
		}
	}
	if err = replaceRepositoryEntry(root, temporary, cursor); err != nil {
		return err
	}
	renamed = true
	r.mu.Lock()
	rec.tempLive = false
	if rec.cursorLive {
		r.subtractDisk(cursorBytes)
	}
	rec.cursorLive = true
	r.mu.Unlock()
	if err = syncRoot(root); err != nil {
		return errors.Join(ErrOutcomeUnknown, err)
	}
	return nil
}

func (r *Repository) truncateStage(name string, offset uint64) error {
	f, err := openRegular(r.root, name, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	err = errors.Join(f.Truncate(int64(DescriptorBytes)+int64(offset)), f.Sync(), f.Close())
	return err
}
