package recfile

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"os"
	"path/filepath"
	"runtime"

	"github.com/cespare/xxhash/v2"
)

const writerIOBufSize = 256 << 10

// Writer streams fixed-width records into a temporary file, validates record
// widths and monotonic key order on every Append, computes a streaming XXH64
// body checksum, and atomically publishes the finalized VREC0001 file on
// Finalize.
//
// Call Finalize to write the finalized 64-byte header, fsync the file,
// atomically rename it into place, and fsync the parent directory. Call Abort
// or Close (for example via defer w.Close()) on error paths to remove any
// uncommitted temporary file without publishing partial output.
type Writer struct {
	path      string
	cfg       Config
	keyOrder  uint32
	allowDup  bool
	tmp       *os.File
	tmpPath   string
	bw        *bufio.Writer
	hasher    xxhash.Digest
	count     uint64
	hasPrev   bool
	prevU32   uint32
	prevU64   uint64
	prevKey   []byte
	stickyErr error
	closed    bool
}

type hashWriter struct {
	w *os.File
	h *xxhash.Digest
}

func (hw hashWriter) Write(p []byte) (int, error) {
	n, err := hw.w.Write(p)
	if n > 0 {
		_, _ = hw.h.Write(p[:n])
	}
	return n, err
}

// NewWriter creates a streaming VREC0001 Writer targeting path. A zero-record
// file is valid: calling Finalize immediately after NewWriter publishes a
// valid 64-byte empty VREC0001 file.
func NewWriter(path string, cfg Config) (*Writer, error) {
	if path == "" {
		return nil, fmt.Errorf("%w: empty path", ErrInvalidConfig)
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".vrec-*.tmp")
	if err != nil {
		return nil, fmt.Errorf("recfile: create temp file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	if err := tmp.Chmod(0o600); err != nil {
		return nil, fmt.Errorf("recfile: chmod temp file: %w", err)
	}

	var placeholder [HeaderSize]byte
	if _, err := tmp.Write(placeholder[:]); err != nil {
		return nil, fmt.Errorf("recfile: write header placeholder: %w", err)
	}

	order := cfg.Flags & keyOrderMask
	var prevKey []byte
	if cfg.KeyLen > 0 && order == KeyOrderBytes {
		prevKey = make([]byte, cfg.KeyLen)
	}

	w := &Writer{
		path:     path,
		cfg:      cfg,
		keyOrder: order,
		allowDup: (cfg.Flags & FlagAllowDuplicateKeys) != 0,
		tmp:      tmp,
		tmpPath:  tmpPath,
		prevKey:  prevKey,
	}
	w.hasher.Reset()
	w.bw = bufio.NewWriterSize(hashWriter{w: tmp, h: &w.hasher}, writerIOBufSize)
	cleanup = false
	return w, nil
}

// WriteFile is a convenience helper that opens a Writer, invokes fn to stream
// records (if fn != nil), and atomically finalizes path. Any error before
// os.Rename aborts and removes the temporary file; if the subsequent parent
// directory fsync fails after os.Rename succeeds, the published file may
// already exist at path.
func WriteFile(path string, cfg Config, fn func(w *Writer) error) error {
	w, err := NewWriter(path, cfg)
	if err != nil {
		return err
	}
	defer func() { _ = w.Abort() }()
	if fn != nil {
		if err := fn(w); err != nil {
			return err
		}
	}
	return w.Finalize()
}

// Count returns the number of records successfully appended so far.
func (w *Writer) Count() uint64 {
	if w == nil {
		return 0
	}
	return w.count
}

// Append validates rec's width and monotonic sort-key order, streams rec to
// the underlying temporary file, and updates the streaming XXH64 checksum.
//
// Validation failures (ErrInvalidRecordSize, ErrUnsortedKey, ErrTooLarge) are
// rejected before mutating the output stream or checksum state.
func (w *Writer) Append(rec []byte) error {
	if w == nil || w.closed {
		return ErrWriterClosed
	}
	if w.stickyErr != nil {
		return w.stickyErr
	}
	if len(rec) != int(w.cfg.RecordSize) {
		return fmt.Errorf("%w: got %d, want %d", ErrInvalidRecordSize, len(rec), w.cfg.RecordSize)
	}

	nextCount := w.count + 1
	if nextCount == 0 {
		return fmt.Errorf("%w: record count overflow", ErrTooLarge)
	}
	hi, bodyBytes := bits.Mul64(nextCount, uint64(w.cfg.RecordSize))
	if hi != 0 {
		return fmt.Errorf("%w: body byte size overflow", ErrTooLarge)
	}
	if _, carry := bits.Add64(HeaderSize, bodyBytes, 0); carry != 0 {
		return fmt.Errorf("%w: file byte size overflow", ErrTooLarge)
	}

	var (
		curU32 uint32
		curU64 uint64
		curKey []byte
	)
	if w.cfg.KeyLen > 0 {
		off := int(w.cfg.KeyOffset)
		switch w.keyOrder {
		case KeyOrderUint32LE:
			curU32 = binary.LittleEndian.Uint32(rec[off : off+4])
			if w.hasPrev {
				if w.allowDup {
					if curU32 < w.prevU32 {
						return fmt.Errorf("%w: uint32 key %d precedes %d", ErrUnsortedKey, curU32, w.prevU32)
					}
				} else if curU32 <= w.prevU32 {
					return fmt.Errorf("%w: uint32 key %d not strictly greater than %d", ErrUnsortedKey, curU32, w.prevU32)
				}
			}
		case KeyOrderUint64LE:
			curU64 = binary.LittleEndian.Uint64(rec[off : off+8])
			if w.hasPrev {
				if w.allowDup {
					if curU64 < w.prevU64 {
						return fmt.Errorf("%w: uint64 key %d precedes %d", ErrUnsortedKey, curU64, w.prevU64)
					}
				} else if curU64 <= w.prevU64 {
					return fmt.Errorf("%w: uint64 key %d not strictly greater than %d", ErrUnsortedKey, curU64, w.prevU64)
				}
			}
		case KeyOrderBytes:
			curKey = rec[off : off+int(w.cfg.KeyLen)]
			if w.hasPrev {
				cmp := bytes.Compare(curKey, w.prevKey)
				if w.allowDup {
					if cmp < 0 {
						return fmt.Errorf("%w: byte key precedes previous key", ErrUnsortedKey)
					}
				} else if cmp <= 0 {
					return fmt.Errorf("%w: byte key not strictly greater than previous key", ErrUnsortedKey)
				}
			}
		}
	}

	if _, err := w.bw.Write(rec); err != nil {
		w.stickyErr = fmt.Errorf("recfile: write record %d: %w", w.count, err)
		return w.stickyErr
	}

	if w.cfg.KeyLen > 0 {
		switch w.keyOrder {
		case KeyOrderUint32LE:
			w.prevU32 = curU32
		case KeyOrderUint64LE:
			w.prevU64 = curU64
		case KeyOrderBytes:
			copy(w.prevKey, curKey)
		}
		w.hasPrev = true
	}
	w.count = nextCount
	return nil
}

// Finalize flushes buffered records, folds the canonical header into the
// streaming XXH64 digest, writes the finalized 64-byte header at offset 0,
// fsyncs the temporary file, atomically renames it to the target path, and
// fsyncs the parent directory.
//
// Any error prior to os.Rename removes the temporary file without modifying
// the target path. If the trailing parent-directory fsync fails after
// os.Rename completes, the file is already published at the target path and
// is not removed.
func (w *Writer) Finalize() error {
	if w == nil || w.closed {
		return ErrWriterClosed
	}
	w.closed = true

	cleanupTmp := func() {
		if w.tmp != nil {
			_ = w.tmp.Close()
			w.tmp = nil
		}
		if w.tmpPath != "" {
			_ = os.Remove(w.tmpPath)
			w.tmpPath = ""
		}
	}

	if w.stickyErr != nil {
		cleanupTmp()
		return w.stickyErr
	}
	if err := w.bw.Flush(); err != nil {
		cleanupTmp()
		return fmt.Errorf("recfile: flush records: %w", err)
	}

	hdr := Header{
		Magic:      magicBytes,
		RecordSize: w.cfg.RecordSize,
		KeyOffset:  w.cfg.KeyOffset,
		KeyLen:     w.cfg.KeyLen,
		Count:      w.count,
		SchemaTag:  w.cfg.SchemaTag,
		Flags:      w.cfg.Flags,
	}
	var hdrBuf [HeaderSize]byte
	// Encode with bytes [32..40) zeroed, fold canonical header into the
	// streaming digest, then populate the finalized checksum slot.
	encodeHeaderUnchecked(hdrBuf[:], hdr)
	_, _ = w.hasher.Write(hdrBuf[:])
	hdr.BodyChecksum = w.hasher.Sum64()
	binary.LittleEndian.PutUint64(hdrBuf[headerChecksumOff:headerChecksumEnd], hdr.BodyChecksum)

	n, err := w.tmp.WriteAt(hdrBuf[:], 0)
	if err != nil || n != HeaderSize {
		cleanupTmp()
		if err == nil {
			err = fmt.Errorf("short header write: %d of %d bytes", n, HeaderSize)
		}
		return fmt.Errorf("recfile: write finalized header: %w", err)
	}
	if err := w.tmp.Sync(); err != nil {
		cleanupTmp()
		return fmt.Errorf("recfile: fsync temp file: %w", err)
	}
	if err := w.tmp.Close(); err != nil {
		w.tmp = nil
		cleanupTmp()
		return fmt.Errorf("recfile: close temp file: %w", err)
	}
	w.tmp = nil

	if err := os.Rename(w.tmpPath, w.path); err != nil {
		cleanupTmp()
		return fmt.Errorf("recfile: atomic rename: %w", err)
	}
	w.tmpPath = ""

	if err := syncDir(filepath.Dir(w.path)); err != nil {
		return fmt.Errorf("recfile: renamed to %q, but fsync parent directory failed: %w", w.path, err)
	}
	return nil
}

// Abort closes and removes any unfinalized temporary file. Abort is idempotent
// and is a safe no-op after Finalize succeeds.
func (w *Writer) Abort() error {
	if w == nil || w.closed {
		return nil
	}
	w.closed = true
	var closeErr, removeErr error
	if w.tmp != nil {
		closeErr = w.tmp.Close()
		w.tmp = nil
	}
	if w.tmpPath != "" {
		if err := os.Remove(w.tmpPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			removeErr = err
		}
		w.tmpPath = ""
	}
	return errors.Join(closeErr, removeErr)
}

// Close aborts and removes any unfinalized temporary file. It never publishes
// partial output; call Finalize explicitly to commit the file.
func (w *Writer) Close() error {
	return w.Abort()
}

func syncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}
