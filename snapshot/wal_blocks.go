package snapshot

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash"
	"io"
	"os"
	"slices"

	"github.com/thesyncim/vibedb/pkg/imageblock"
	"github.com/thesyncim/vibedb/pkg/storeio"
)

const walBlockSize = 64 << 10

// walBlocks binds second-pass reads to the exact bytes that passed the
// frame digest. The file may grow during replay. Never map a live tail.
type walBlocks struct {
	digest                hash.Hash // set only during one-pass private restore
	sums                  [][sha256.Size]byte
	buf                   []byte
	start                 int64
	offset, limit, loaded int
	header                [21 + 255]byte
	entry, marker         storeio.ImageDelta
}

func (b *walBlocks) reset(start int64, size int) {
	b.start = start
	b.limit = size - sha256.Size
	b.offset = walHeader
	b.loaded = -1
	n := 1 + (b.limit-1)/walBlockSize
	if cap(b.sums) < n {
		b.sums = make([][sha256.Size]byte, 0, n)
	}
	b.sums = b.sums[:0]
}

// read hashes private restore input or checks each block before change delivery.
func (b *walBlocks) read(f *os.File, dst []byte) error {
	if len(dst) > b.limit-b.offset {
		return errWAL
	}
	if b.digest != nil {
		if _, err := io.ReadFull(f, dst); err != nil {
			return err
		}
		b.digest.Write(dst)
		b.offset += len(dst)
		return nil
	}
	for len(dst) > 0 {
		i := b.offset / walBlockSize
		if i != b.loaded {
			if i >= len(b.sums) {
				return errWAL
			}
			at := i * walBlockSize
			b.buf = b.buf[:min(walBlockSize, b.limit-at)]
			b.loaded = -1
			if _, err := f.ReadAt(b.buf, b.start+int64(at)); err != nil {
				return err
			}
			if sha256.Sum256(b.buf) != b.sums[i] {
				return errWAL
			}
			b.loaded = i
		}
		n := copy(dst, b.buf[b.offset%walBlockSize:])
		dst = dst[n:]
		b.offset += n
	}
	return nil
}

func (b *walBlocks) entryHeader(f *os.File, markerFirst bool) ([]byte, int, error) {
	const fixed = 21
	if err := b.read(f, b.header[:fixed]); err != nil {
		return nil, 0, err
	}
	h := b.header[:fixed+int(b.header[0])]
	if err := b.read(f, h[fixed:]); err != nil {
		return nil, 0, err
	}
	n := int(binary.LittleEndian.Uint32(h[17:]))
	if n <= 0 || n > storeio.MaxImageDelta || n > b.limit-b.offset {
		return nil, 0, errWAL
	}
	if markerFirst && string(h[fixed:]) == "txn.vtm" && b.offset != walHeader+len(h) {
		return nil, 0, errWAL
	}
	return h, n, nil
}

// next returns one borrowed entry. The decision prefix stays live while
// later journals reuse the entry buffer. Raw restore appends can go
// straight to the private copy in bounded chunks.
func (b *walBlocks) next(f *os.File, patch func(string, int64, uint64, []byte) error) (storeio.ImageDelta, error) {
	const fixed = 21
	h, n, err := b.entryHeader(f, true)
	if err != nil {
		return nil, err
	}
	dst := &b.entry
	if string(h[fixed:]) == "txn.vtm" {
		dst = &b.marker
	}
	off := int64(binary.LittleEndian.Uint64(h[1:]))
	if patch != nil && off > 0 && binary.LittleEndian.Uint64(h[9:]) == 0 {
		name := string(h[fixed:])
		if cap(b.entry) < walBlockSize {
			b.entry = make(storeio.ImageDelta, walBlockSize)
		}
		for n > 0 {
			block := b.entry[:min(n, walBlockSize)]
			if err := b.read(f, block); err != nil {
				return nil, err
			}
			if err := patch(name, off, 0, block); err != nil {
				return nil, err
			}
			off += int64(len(block))
			n -= len(block)
		}
		return nil, nil
	}
	size := len(h) + n
	if cap(*dst) < size {
		*dst = make(storeio.ImageDelta, size)
	}
	v := (*dst)[:size]
	copy(v, h)
	if err := b.read(f, v[len(h):]); err != nil {
		return nil, err
	}
	return v, nil
}

func (l *walLog) finishDigest(f *os.File, b *walBlocks, size int) error {
	l.buf = l.buf[:sha256.Size]
	if _, err := io.ReadFull(f, l.buf); err != nil {
		return err
	}
	var sum [sha256.Size]byte
	if !bytes.Equal(b.digest.Sum(sum[:0]), l.buf) {
		return errWAL
	}
	l.streamed = size
	return nil
}

// restoreGroup writes only to the unpublished restore directory. Any
// error discards that directory. The cursor advances only after the
// trailer authenticates every byte consumed by the private copy.
func (l *walLog) restoreGroup(f *os.File, size int, inflater *storeio.ImageInflater, patch func(string, int64, uint64, []byte) error) error {
	l.buf = slices.Grow(l.buf, walHeader-8)[:walHeader]
	if _, err := io.ReadFull(f, l.buf[8:]); err != nil {
		return err
	}
	if n, ok := l.decodeTarget(l.buf, size); !ok || n != 0 {
		return errWAL
	}
	if l.blocks == nil {
		l.blocks = new(walBlocks)
	}
	if l.blocks.digest == nil {
		l.blocks.digest = sha256.New()
	}
	b := l.blocks
	b.offset, b.limit = walHeader, size-sha256.Size
	b.digest.Reset()
	b.digest.Write(l.buf)
	scratch := imageblock.Borrow()
	defer scratch.Release()
	b.entry = scratch[:]
	defer func() { b.entry = nil }()
	for b.offset < b.limit {
		d, err := b.next(f, patch)
		if err != nil {
			return err
		}
		if d != nil {
			if err = inflater.Apply(&d, patch); err != nil {
				if errors.Is(err, storeio.ErrJournalGap) {
					return errWAL
				}
				return err
			}
		}
	}
	if err := l.finishDigest(f, b, size); err != nil {
		return err
	}
	l.advance()
	return nil
}
