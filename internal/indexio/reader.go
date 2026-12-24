// Package indexio provides framing primitives for persistent index files.
package indexio

import (
	"bufio"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
)

var castagnoli = crc32c.Table

// Reader checksums only consumed bytes. The caller reads the footer from
// the underlying buffered stream after Sum32. Batch byte-at-a-time varint
// reads and flush before hashing any following block.
type Reader struct {
	r      *bufio.Reader
	crc    uint32
	n      int64
	crcBuf [256]byte
	crcLen int
}

func (c *Reader) flushCRC() {
	if c.crcLen > 0 {
		c.crc = crc32.Update(c.crc, castagnoli, c.crcBuf[:c.crcLen])
		c.crcLen = 0
	}
}

func (c *Reader) Sum32() uint32 {
	c.flushCRC()
	return c.crc
}

func (c *Reader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if n > 0 {
		c.flushCRC()
		c.crc = crc32.Update(c.crc, castagnoli, p[:n])
		c.n += int64(n)
	}
	return n, err
}

func (c *Reader) ReadByte() (byte, error) {
	b, err := c.r.ReadByte()
	if err != nil {
		return 0, err
	}
	c.crcBuf[c.crcLen] = b
	c.crcLen++
	if c.crcLen == len(c.crcBuf) {
		c.flushCRC()
	}
	c.n++
	return b, nil
}

func NewReader(r *bufio.Reader) Reader { return Reader{r: r} }
func (c *Reader) Count() int64         { return c.n }
