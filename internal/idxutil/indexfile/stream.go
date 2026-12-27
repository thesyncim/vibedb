package indexfile

import (
	"bufio"
	"hash"
	"io"
)

// CountingWriter includes the unhashed footer in the reported byte count.
type CountingWriter struct {
	W io.Writer
	N int64
}

func (c *CountingWriter) Write(p []byte) (int, error) {
	n, err := c.W.Write(p)
	c.N += int64(n)
	return n, err
}

// HashedWriter hashes only the bytes written, including on short writes.
// Write the footer directly to its CountingWriter.
type HashedWriter struct {
	CountingWriter
	CRC hash.Hash32
	SHA hash.Hash
}

func (h *HashedWriter) Write(p []byte) (int, error) {
	n, err := h.CountingWriter.Write(p)
	if n > 0 {
		_, _ = h.CRC.Write(p[:n])
		_, _ = h.SHA.Write(p[:n])
	}
	return n, err
}

// HashedReader hashes the bytes consumed by the decoder, excluding buffered
// lookahead such as the checksums in the footer.
type HashedReader struct {
	R   *bufio.Reader
	CRC hash.Hash32
	SHA hash.Hash
	b1  [1]byte
}

func (h *HashedReader) Read(p []byte) (int, error) {
	n, err := h.R.Read(p)
	if n > 0 {
		_, _ = h.CRC.Write(p[:n])
		_, _ = h.SHA.Write(p[:n])
	}
	return n, err
}

func (h *HashedReader) ReadByte() (byte, error) {
	b, err := h.R.ReadByte()
	if err != nil {
		return 0, err
	}
	h.b1[0] = b
	_, _ = h.CRC.Write(h.b1[:])
	_, _ = h.SHA.Write(h.b1[:])
	return b, nil
}
