package pageio

import (
	"io"
	"math"
	"os"
)

const defaultWriteBufferAlign = 512

// WriteBuffer is a reusable, sector-sized caller write buffer for
// zero-allocation sequential WAL and page writes. It uses only safe Go slices
// (no unsafe) and retains its backing array across Reset calls.
type WriteBuffer struct {
	buf   []byte
	align int
}

// NewWriteBuffer allocates a WriteBuffer with capacity rounded up to align.
// If align <= 0, 512 bytes is used.
func NewWriteBuffer(initialCap, align int) *WriteBuffer {
	if align <= 0 {
		align = defaultWriteBufferAlign
	}
	capBytes := alignUp(initialCap, align)
	var buf []byte
	if capBytes > 0 {
		buf = make([]byte, 0, capBytes)
	}
	return &WriteBuffer{buf: buf, align: align}
}

func alignUp(n, align int) int {
	if n <= 0 || align <= 1 {
		return n
	}
	if rem := n % align; rem != 0 {
		add := align - rem
		if n > math.MaxInt-add {
			return n
		}
		return n + add
	}
	return n
}

// Reset clears the logical length while retaining backing capacity.
func (w *WriteBuffer) Reset() {
	if w != nil {
		w.buf = w.buf[:0]
	}
}

// Len returns the number of buffered bytes.
func (w *WriteBuffer) Len() int {
	if w == nil {
		return 0
	}
	return len(w.buf)
}

// Cap returns the retained backing capacity in bytes.
func (w *WriteBuffer) Cap() int {
	if w == nil {
		return 0
	}
	return cap(w.buf)
}

// Bytes returns the currently buffered slice without copying.
func (w *WriteBuffer) Bytes() []byte {
	if w == nil {
		return nil
	}
	return w.buf
}

// Reserve ensures at least n bytes of trailing capacity and returns a slice of
// length n starting at the current logical end for direct in-place encoding.
// Call Advance(written) after encoding to commit the bytes.
func (w *WriteBuffer) Reserve(n int) []byte {
	if n <= 0 {
		return nil
	}
	cur := len(w.buf)
	if n > math.MaxInt-cur {
		panic("pageio: WriteBuffer.Reserve size overflow")
	}
	need := cur + n
	if cap(w.buf) < need {
		align := w.align
		if align <= 0 {
			align = defaultWriteBufferAlign
		}
		grow := alignUp(max(need, cap(w.buf)*2), align)
		next := make([]byte, cur, grow)
		copy(next, w.buf)
		w.buf = next
	}
	return w.buf[cur : cur+n]
}

// Advance extends the buffer length by n bytes previously written via Reserve.
func (w *WriteBuffer) Advance(n int) {
	if n <= 0 {
		return
	}
	next := len(w.buf) + n
	if next > cap(w.buf) {
		panic("pageio: WriteBuffer.Advance exceeds capacity")
	}
	w.buf = w.buf[:next]
}

// Append copies p into the buffer, growing capacity in aligned increments if needed.
func (w *WriteBuffer) Append(p []byte) {
	if len(p) == 0 {
		return
	}
	dst := w.Reserve(len(p))
	copy(dst, p)
	w.Advance(len(p))
}

// FlushAt writes the buffered bytes at off on f without extra copies and
// verifies the entire slice was accepted. It does not reset the buffer so
// callers can inspect or handle errors before clearing.
func (w *WriteBuffer) FlushAt(f *os.File, off int64) error {
	return WriteFullAt(f, w.buf, off)
}

// FlushAtAndDataSync writes the buffered bytes at off on f, verifies a full
// write, and flushes with DataSync (respecting EffectiveWALSyncMethod).
func (w *WriteBuffer) FlushAtAndDataSync(f *os.File, off int64) error {
	if err := WriteFullAt(f, w.buf, off); err != nil {
		return err
	}
	return DataSync(f)
}

// FlushAtAndFullSync writes the buffered bytes at off on f, verifies a full
// write, and flushes with FullSync (unconditional F_FULLFSYNC on Darwin,
// fsync on Linux).
func (w *WriteBuffer) FlushAtAndFullSync(f *os.File, off int64) error {
	if err := WriteFullAt(f, w.buf, off); err != nil {
		return err
	}
	return FullSync(f)
}

// WriteFullAt writes all of p to f at off with zero allocations, returning
// io.ErrShortWrite if fewer than len(p) bytes are accepted.
func WriteFullAt(f *os.File, p []byte, off int64) error {
	if len(p) == 0 {
		return nil
	}
	n, err := f.WriteAt(p, off)
	if err != nil {
		return err
	}
	if n != len(p) {
		return io.ErrShortWrite
	}
	return nil
}
