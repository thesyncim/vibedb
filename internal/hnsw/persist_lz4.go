package hnsw

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/pierrec/lz4/v4"
)

type lz4ChunkWriter struct {
	w    io.Writer
	comp lz4.Compressor
	raw  []byte
	dst  []byte
}

func newLZ4ChunkWriter(w io.Writer) *lz4ChunkWriter {
	return &lz4ChunkWriter{
		w:   w,
		raw: make([]byte, 0, lz4ChunkSize),
		dst: make([]byte, lz4.CompressBlockBound(lz4ChunkSize)),
	}
}

func (l *lz4ChunkWriter) Write(p []byte) (int, error) {
	total := len(p)
	for len(p) > 0 {
		avail := cap(l.raw) - len(l.raw)
		if avail == 0 {
			if err := l.flushChunk(); err != nil {
				return total - len(p), err
			}
			avail = cap(l.raw)
		}
		take := len(p)
		if take > avail {
			take = avail
		}
		l.raw = append(l.raw, p[:take]...)
		p = p[take:]
	}
	return total, nil
}

func (l *lz4ChunkWriter) flushChunk() error {
	if len(l.raw) == 0 {
		return nil
	}
	var hdr [8]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(l.raw)))

	n, err := l.comp.CompressBlock(l.raw, l.dst)
	if err != nil || n == 0 || n >= len(l.raw) {
		// Incompressible chunk: store raw with compLen == 0.
		binary.LittleEndian.PutUint32(hdr[4:8], 0)
		if _, err := l.w.Write(hdr[:]); err != nil {
			return err
		}
		if _, err := l.w.Write(l.raw); err != nil {
			return err
		}
	} else {
		binary.LittleEndian.PutUint32(hdr[4:8], uint32(n))
		if _, err := l.w.Write(hdr[:]); err != nil {
			return err
		}
		if _, err := l.w.Write(l.dst[:n]); err != nil {
			return err
		}
	}
	l.raw = l.raw[:0]
	return nil
}

func (l *lz4ChunkWriter) Close() error {
	if err := l.flushChunk(); err != nil {
		return err
	}
	// Explicit 8-byte end-of-stream terminator (rawLen=0, compLen=0).
	var term [8]byte
	_, err := l.w.Write(term[:])
	return err
}

type lz4ChunkReader struct {
	r    io.Reader
	raw  []byte
	pos  int
	comp []byte
	eof  bool
}

func newLZ4ChunkReader(r io.Reader) *lz4ChunkReader {
	return &lz4ChunkReader{r: r}
}

func (l *lz4ChunkReader) fill() error {
	if l.eof {
		return io.EOF
	}
	var hdr [8]byte
	if _, err := io.ReadFull(l.r, hdr[:]); err != nil {
		return fmt.Errorf("%w: truncated LZ4 chunk header: %v", ErrCorruptFile, err)
	}
	rawLen := binary.LittleEndian.Uint32(hdr[0:4])
	compLen := binary.LittleEndian.Uint32(hdr[4:8])
	if rawLen == 0 {
		if compLen != 0 {
			return fmt.Errorf("%w: invalid LZ4 terminator compLen=%d", ErrCorruptFile, compLen)
		}
		l.eof = true
		l.raw = l.raw[:0]
		l.pos = 0
		return io.EOF
	}
	if rawLen > maxLZ4ChunkSize {
		return fmt.Errorf("%w: LZ4 chunk rawLen %d exceeds limit %d", ErrCorruptFile, rawLen, maxLZ4ChunkSize)
	}
	if cap(l.raw) < int(rawLen) {
		l.raw = make([]byte, int(rawLen))
	} else {
		l.raw = l.raw[:int(rawLen)]
	}
	if compLen == 0 {
		if _, err := io.ReadFull(l.r, l.raw); err != nil {
			return fmt.Errorf("%w: truncated raw LZ4 chunk: %v", ErrCorruptFile, err)
		}
		l.pos = 0
		return nil
	}
	maxComp := lz4.CompressBlockBound(int(rawLen))
	if uint64(compLen) > uint64(maxComp) {
		return fmt.Errorf("%w: LZ4 chunk compLen %d exceeds bound %d", ErrCorruptFile, compLen, maxComp)
	}
	if cap(l.comp) < int(compLen) {
		l.comp = make([]byte, int(compLen))
	} else {
		l.comp = l.comp[:int(compLen)]
	}
	if _, err := io.ReadFull(l.r, l.comp); err != nil {
		return fmt.Errorf("%w: truncated compressed LZ4 chunk: %v", ErrCorruptFile, err)
	}
	n, err := lz4.UncompressBlock(l.comp, l.raw)
	if err != nil || n != int(rawLen) {
		return fmt.Errorf("%w: LZ4 decompress failed (n=%d want=%d err=%v)", ErrCorruptFile, n, rawLen, err)
	}
	l.pos = 0
	return nil
}

func (l *lz4ChunkReader) Read(p []byte) (int, error) {
	if l.pos >= len(l.raw) {
		if err := l.fill(); err != nil {
			return 0, err
		}
	}
	n := copy(p, l.raw[l.pos:])
	l.pos += n
	return n, nil
}

func (l *lz4ChunkReader) ReadByte() (byte, error) {
	if l.pos >= len(l.raw) {
		if err := l.fill(); err != nil {
			return 0, err
		}
	}
	b := l.raw[l.pos]
	l.pos++
	return b, nil
}

func (l *lz4ChunkReader) expectEOF() error {
	if l.pos < len(l.raw) {
		return fmt.Errorf("%w: unread bytes remaining in LZ4 stream", ErrCorruptFile)
	}
	if l.eof {
		return nil
	}
	err := l.fill()
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err != nil {
		return err
	}
	return fmt.Errorf("%w: unexpected extra LZ4 chunk after body", ErrCorruptFile)
}
