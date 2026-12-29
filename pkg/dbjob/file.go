package dbjob

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/thesyncim/vibekit/pageio"
)

// The catalog writer lease protects the file. Alternate page-aligned slots
// so a torn write cannot destroy the previous synced revision. Only the
// encoded prefix of each slot is written. The gap stays sparse.
const header = sha256.Size + 4
const slotSize = MaxBytes + 4096

type FileStore struct {
	Path                    string
	mu                      sync.Mutex
	file                    *os.File
	slot                    int
	current, scratch, image []byte
	rows                    []Record
	dir                     directory
	closed                  bool
	fault                   error
}

func (f *FileStore) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	if f.file == nil {
		return nil
	}
	err := f.file.Close()
	f.file = nil
	return err
}
func (f *FileStore) LoadJobs(ctx context.Context) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.open(ctx, false); err != nil {
		return nil, err
	}
	// Inspectors can retain strings beyond the next two commits.
	return bytes.Clone(f.current), nil
}

// fileDataSync honors pageio.EffectiveWALSyncMethod (fsync on Darwin by
// default instead of os.File.Sync's unconditional F_FULLFSYNC) and matches
// catalog_persist.go, catalog_fs_unix.go, and internal/storeio.
var fileDataSync = pageio.DataSync

func (f *FileStore) open(ctx context.Context, create bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if f.closed {
		return os.ErrClosed
	}
	if f.fault != nil {
		return f.fault
	}
	if f.file != nil || (!create && len(f.current) > 0) {
		return nil
	}
	file, err := os.OpenFile(f.Path, os.O_RDWR, 0)
	if errors.Is(err, os.ErrNotExist) {
		if !create {
			return nil
		}
		file, err = os.OpenFile(f.Path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		if err != nil {
			return err
		}
		f.file = file
		// Persist the directory entry once, before acknowledging any commits.
		parent, err := os.Open(filepath.Dir(f.Path))
		if err == nil {
			err = errors.Join(fileDataSync(parent), parent.Close())
		}
		f.fault = err
		return err
	}
	if err != nil {
		return err
	}
	f.file = file
	f.fault = f.restore()
	return f.fault
}
func (f *FileStore) restore() error {
	st, err := f.file.Stat()
	if err != nil {
		return err
	}
	if st.Size() == 0 {
		return nil
	}
	if st.Size() > slotSize+header+MaxBytes {
		return ErrJobDirectory
	}
	var best uint64
	for i := range 2 {
		off := int64(i * slotSize)
		if st.Size() <= off {
			break
		}
		var h [header]byte
		if _, err := f.file.ReadAt(h[:], off); err != nil {
			if err == io.EOF {
				continue
			}
			return err
		}
		size := int64(binary.LittleEndian.Uint32(h[32:]))
		if size < 13 || size > MaxBytes || off+header+size > st.Size() {
			continue
		}
		raw := make([]byte, size)
		if _, err := f.file.ReadAt(raw, off+header); err != nil {
			return err
		}
		sum := sha256.Sum256(raw)
		if !bytes.Equal(h[:32], sum[:]) {
			continue
		}
		var d directory
		if decode(raw, &d) != nil {
			return ErrJobDirectory
		}
		if d.Revision > best {
			best = d.Revision
			f.slot = i
			f.current = raw
		}
	}
	if best > 0 {
		return nil
	}
	// Pre-slot files consist of one checksum followed by the directory.
	// Write the first upgrade into slot one, preserving that image.
	legacy := make([]byte, min(st.Size(), slotSize))
	if _, err := f.file.ReadAt(legacy, 0); err != nil {
		return err
	}
	if len(legacy) <= 32 {
		return ErrJobDirectory
	}
	raw := legacy[32:]
	if st.Size() > slotSize {
		// A torn first upgrade may have extended the old image with a sparse gap.
		raw = raw[:min(len(raw), MaxBytes)]
		var trailing int
		if err := parseImage(raw, &directory{}, nil, &trailing); err != nil {
			return err
		}
		raw = raw[:len(raw)-trailing]
	}
	sum := sha256.Sum256(raw)
	if !bytes.Equal(legacy[:32], sum[:]) || decode(raw, &directory{}) != nil {
		return ErrJobDirectory
	}
	f.current = raw
	return nil
}
func (f *FileStore) SwapJobs(ctx context.Context, old, next []byte) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.open(ctx, true); err != nil {
		return false, err
	}
	if !bytes.Equal(old, f.current) {
		return false, nil
	}
	if len(next) > MaxBytes || len(next) == 0 {
		return false, ErrJobDirectory
	}
	total := header + len(next)
	if cap(f.scratch) < total {
		f.scratch = make([]byte, total, min(header+MaxBytes, max(4096, total*2)))
	}
	buf := f.scratch[:total]
	copy(buf[header:], next)
	return true, f.write(buf)
}

func (f *FileStore) apply(ctx context.Context, stage bool, change func(*directory) (bool, error)) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.open(ctx, false); err != nil {
		return err
	}
	buf, err := f.prepare(change)
	if err != nil || buf == nil {
		return err
	}
	if stage {
		f.install(buf)
		return nil
	}
	if err = f.open(ctx, true); err != nil {
		return err
	}
	return f.write(buf)
}

func (f *FileStore) prepare(change func(*directory) (bool, error)) ([]byte, error) {
	d := &f.dir
	*d = directory{}
	cleared := 0
	if len(f.current) > 0 {
		if len(f.current) < 13 {
			return nil, ErrJobDirectory
		}
		n := int(binary.LittleEndian.Uint16(f.current[9:])) + int(binary.LittleEndian.Uint16(f.current[11:])) + 2
		if n > maxActive+historyLimit+2 {
			return nil, ErrJobDirectory
		}
		if cap(f.rows) < n {
			f.rows = make([]Record, max(n, historyLimit+4))
		}
		cleared = n
		if err := decodeInto(f.current, d, f.rows[:n]); err != nil {
			clear(f.rows[:n])
			*d = directory{}
			return nil, err
		}
	}
	defer func() {
		if cleared > 0 {
			clear(f.rows[:cleared])
		}
		*d = directory{}
	}()
	changed, err := change(d)
	if !changed || err != nil {
		return nil, err
	}
	d.Revision++
	size, err := encodeSize(d)
	if err != nil {
		return nil, err
	}
	total := header + size
	if cap(f.scratch) < total {
		f.scratch = make([]byte, total, min(header+MaxBytes, max(4096, total*2)))
	}
	raw, err := encodeInto(f.scratch[header:header], d)
	if err != nil {
		return nil, err
	}
	return f.scratch[:header+len(raw)], nil
}
func (f *FileStore) write(buf []byte) error {
	raw := buf[header:]
	sum := sha256.Sum256(raw)
	copy(buf, sum[:])
	binary.LittleEndian.PutUint32(buf[32:], uint32(len(raw)))
	target := 1 - f.slot
	if f.current == nil {
		target = 0
	}
	_, err := f.file.WriteAt(buf, int64(target*slotSize))
	if err == nil {
		err = fileDataSync(f.file)
	}
	if err != nil {
		f.fault = err
		return err
	}
	f.slot = target
	f.install(buf)
	return nil
}

func (f *FileStore) install(buf []byte) {
	f.scratch = f.image
	f.current = buf[header:]
	f.image = buf
}

// RestoreCatalog selects the most recent durable revision across the
// catalog commit and the standalone journal. Called under the writer lease.
func (f *FileStore) RestoreCatalog(raw []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.open(context.Background(), false); err != nil {
		return err
	}
	if len(raw) == 0 {
		return nil
	}
	var d directory
	if decode(raw, &d) != nil {
		return ErrJobDirectory
	}
	if len(f.current) == 0 || binary.LittleEndian.Uint64(f.current[1:]) < d.Revision {
		f.current = bytes.Clone(raw)
	}
	return nil
}

// PrepareCatalog holds the directory revision stable through the catalog
// rename. FinishCatalog must follow every successful call, including aborts.
func (f *FileStore) PrepareCatalog(id uint64) ([]byte, error) {
	f.mu.Lock()
	if f.closed || f.fault != nil {
		f.mu.Unlock()
		return nil, ErrJobDirectory
	}
	if id == 0 {
		return f.current, nil
	}
	buf, err := f.prepare(func(d *directory) (bool, error) {
		i := d.index(id)
		if i < 0 || d.Active[i].State != "committing" {
			return false, ErrJobLost
		}
		d.finish(i, "succeeded")
		return true, nil
	})
	if err != nil {
		f.mu.Unlock()
		return nil, err
	}
	f.scratch = buf
	return buf[header:], nil
}
func (f *FileStore) FinishCatalog(id uint64, published bool) {
	if published && id != 0 {
		f.install(f.scratch)
	}
	f.mu.Unlock()
}

// Flush persists admission before an index can publish a physical root
// independently of the SQL catalog.
func (f *FileStore) Flush(ctx context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.open(ctx, true); err != nil {
		return err
	}
	if len(f.image) < header {
		return ErrJobLost
	}
	saved := f.scratch
	err := f.write(f.image)
	f.scratch = saved
	return err
}

// CheckImageIdle checks every owner, including authenticated COPY jobs.
// The file store validates the directory on restore and on each write.
func (f *FileStore) CheckImageIdle(ctx context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.open(ctx, false); err != nil {
		return err
	}
	return f.checkImageIdleLocked()
}

func (f *FileStore) checkImageIdleLocked() error {
	if len(f.current) == 0 {
		return nil
	}
	if len(f.current) < 13 {
		return ErrJobDirectory
	}
	if binary.LittleEndian.Uint16(f.current[9:]) != 0 {
		return errors.New("unfinished local jobs")
	}
	return nil
}

// StageImage excludes job slot updates while copying the ledger of an
// already locked catalog. The caller must not re-enter the registry.
func (f *FileStore) StageImage(stage func(string) error) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return os.ErrClosed
	}
	if f.fault != nil {
		return f.fault
	}
	if err := f.checkImageIdleLocked(); err != nil {
		return err
	}
	return stage(f.Path)
}

// ImageRevision returns the current durable directory revision without
// copying the job history. Called only by the live snapshot reader.
func (f *FileStore) ImageRevision() (uint64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.imageRevisionLocked()
}

// RetireImage atomically checks the last staged revision and stops job
// admission and updates. Close still owns descriptor cleanup. Only call
// at the irreversible handoff boundary, after staging succeeds.
func (f *FileStore) RetireImage(expected uint64) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rev, err := f.imageRevisionLocked()
	if err != nil || rev != expected {
		return false, err
	}
	f.closed = true
	return true, nil
}

func (f *FileStore) imageRevisionLocked() (uint64, error) {
	if f.closed {
		return 0, os.ErrClosed
	}
	if f.fault != nil {
		return 0, f.fault
	}
	if len(f.current) == 0 {
		return 0, nil
	}
	if len(f.current) < 9 {
		return 0, ErrJobDirectory
	}
	return binary.LittleEndian.Uint64(f.current[1:]), nil
}
