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
	if f.file != nil {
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
			err = errors.Join(parent.Sync(), parent.Close())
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
	buf := make([]byte, header+len(next))
	copy(buf[header:], next)
	return true, f.write(buf)
}

func (f *FileStore) update(ctx context.Context, change func(*directory) (bool, error)) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.open(ctx, true); err != nil {
		return err
	}
	d := &f.dir
	*d = directory{}
	if len(f.current) > 0 {
		if len(f.current) < 13 {
			return ErrJobDirectory
		}
		n := int(binary.LittleEndian.Uint16(f.current[9:])) + int(binary.LittleEndian.Uint16(f.current[11:])) + 2
		if n > maxActive+historyLimit+2 {
			return ErrJobDirectory
		}
		if cap(f.rows) < n {
			f.rows = make([]Record, max(n, historyLimit+4))
		}
		if err := decodeInto(f.current, d, f.rows); err != nil {
			return err
		}
	}
	defer func() { clear(f.rows); *d = directory{} }()
	changed, err := change(d)
	if !changed || err != nil {
		return err
	}
	d.Revision++
	if cap(f.scratch) < header {
		f.scratch = make([]byte, header, 4096)
	}
	raw, err := encodeInto(f.scratch[header:header], d)
	if err != nil {
		return err
	}
	if cap(f.scratch) < header+len(raw) {
		f.scratch = make([]byte, header+len(raw), min(header+MaxBytes, header+len(raw)*2))
		copy(f.scratch[header:], raw)
	}
	return f.write(f.scratch[:header+len(raw)])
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
		err = f.file.Sync()
	}
	if err != nil {
		f.fault = err
		return err
	}
	f.slot = target
	f.scratch = f.image
	f.current = raw
	f.image = buf
	return nil
}
