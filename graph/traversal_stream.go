package graph

import (
	"encoding/binary"
	"io"
	"slices"
	"sync"
	"unsafe"

	"github.com/pierrec/lz4/v4"
)

// TraversalClient serializes page requests on a dedicated, authenticated
// stream supplied by the caller. The caller owns deadlines and Close.
// Replace the client and connection after any protocol or I/O error.
type TraversalClient struct {
	mu     sync.Mutex
	reader io.Reader
	writer io.Writer
	buf    [responseHeader + 4*(expansionPage+expansionBatch)]byte
	bulk   []byte
	failed error
}

// NewTraversalClient binds one connection to one remote shard.
func NewTraversalClient(stream io.ReadWriter) *TraversalClient {
	// Convert interfaces once. Repeating io.ReadWriter to io.Reader and
	// io.Writer assertions on each frame can allocate runtime cache entries.
	return &TraversalClient{reader: stream, writer: stream}
}

// All integers are little endian. Requests carry magic/version, source count,
// generation, range, skip, day, direction, flags, type and confidence.
// Responses carry magic/version, ID count and continuation. A range mismatch
// uses the reserved count 0xffffffff and carries no IDs.
const (
	traversalMagic = 0x31534642 // BFS1
	requestHeader  = 40
	responseHeader = 16
	staleRange     = 0xffffffff
	missingView    = 0xfffffffe
)

// nodeBytes aliases pointer-free uint32 IDs for the duration of a copy
// or block codec call. The wire order is always little endian.
func nodeBytes(ids []NodeID) []byte {
	return unsafe.Slice((*byte)(unsafe.Pointer(unsafe.SliceData(ids))), len(ids)*4)
}

const compressedIDs uint32 = 1 << 31

// Scan responses may set the high bit of the count and prefix the block
// with its encoded byte length. Never transmit a larger frame than raw.
func writeScan(w io.Writer, b []byte, ids []NodeID, c *lz4.Compressor) error {
	if len(ids) >= 256 && binary.NativeEndian.Uint16([]byte{1, 0}) == 1 {
		src := nodeBytes(ids)
		n, err := c.CompressBlock(src, b[responseHeader+4:])
		if err == nil && n > 0 && n+4 < len(src) {
			binary.LittleEndian.PutUint32(b, traversalMagic)
			binary.LittleEndian.PutUint32(b[4:], compressedIDs|uint32(len(ids)))
			binary.LittleEndian.PutUint32(b[responseHeader:], uint32(n))
			return writeFrame(w, b[:responseHeader+4+n])
		}
	}
	return writeIDs(w, b, responseHeader, ids)
}

func writeIDs(w io.Writer, buf []byte, header int, ids []NodeID) error {
	binary.LittleEndian.PutUint32(buf, traversalMagic)
	binary.LittleEndian.PutUint32(buf[4:], uint32(len(ids)))
	if binary.NativeEndian.Uint16([]byte{1, 0}) == 1 {
		copy(buf[header:], nodeBytes(ids))
	} else {
		for i, id := range ids {
			binary.LittleEndian.PutUint32(buf[header+i*4:], uint32(id))
		}
	}
	return writeFrame(w, buf[:header+len(ids)*4])
}

func writeFrame(w io.Writer, buf []byte) error {
	n := len(buf)
	count, err := w.Write(buf)
	if err == nil && count != n {
		return io.ErrShortWrite
	}
	return err
}

func readIDs(r io.Reader, buf []byte, header int, dst []NodeID, maxIDs int) ([]NodeID, error) {
	// The stream is lockstep: neither peer can send another frame before
	// this one is answered. Read the common single-write frame in one call.
	got, err := io.ReadAtLeast(r, buf, header)
	if err != nil {
		return dst, err
	}
	if binary.LittleEndian.Uint32(buf) != traversalMagic {
		return dst, ErrExpansion
	}
	n := binary.LittleEndian.Uint32(buf[4:])
	if n == missingView && header == responseHeader {
		return dst, ErrMissingView
	}
	if n == staleRange && header == responseHeader {
		return dst, ErrTraversalRange
	}
	if n&compressedIDs != 0 && header == responseHeader && maxIDs > bulkPage+expansionBatch {
		n &^= compressedIDs
		if n < 2 || n > uint32(maxIDs) {
			return dst, ErrExpansion
		}
		if got < header+4 {
			if _, err := io.ReadFull(r, buf[got:header+4]); err != nil {
				return dst, err
			}
			got = header + 4
		}
		size := binary.LittleEndian.Uint32(buf[header:])
		if size == 0 || size >= n*4-4 {
			return dst, ErrExpansion
		}
		end := header + 4 + int(size)
		if got > end {
			return dst, ErrExpansion
		}
		if _, err := io.ReadFull(r, buf[got:end]); err != nil {
			return dst, err
		}
		dst = slices.Grow(dst[:0], int(n))[:n]
		body := nodeBytes(dst)
		if decoded, err := lz4.UncompressBlock(buf[header+4:end], body); err != nil || decoded != len(body) {
			return dst, ErrExpansion
		}
		if binary.NativeEndian.Uint16([]byte{1, 0}) != 1 {
			decodeIDs(dst, body)
		}
		return dst, nil
	}
	if n > uint32(maxIDs) {
		return dst, ErrExpansion
	}
	body := buf[header : header+int(n)*4]
	if got > header+len(body) {
		return dst, ErrExpansion
	}
	if _, err := io.ReadFull(r, body[got-header:]); err != nil {
		return dst, err
	}
	dst = slices.Grow(dst[:0], int(n))[:n]
	if binary.NativeEndian.Uint16([]byte{1, 0}) == 1 {
		copy(nodeBytes(dst), body)
	} else {
		decodeIDs(dst, body)
	}
	return dst, nil
}

func decodeIDs(dst []NodeID, body []byte) {
	for i := range dst {
		dst[i] = NodeID(binary.LittleEndian.Uint32(body[i*4:]))
	}
}

// Expand implements Expander. No buffer is shared with the caller after return.
func (c *TraversalClient) Expand(q *Expansion, p *ExpansionPage) error {
	if q.Operation > ReadScanEdges || len(q.Sources) == 0 || len(q.Sources) > expansionBatch {
		return ErrExpansion
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failed != nil {
		return c.failed
	}
	b := c.buf[:]
	if q.pageWords() > expansionPage {
		size := responseHeader + 4*(q.pageWords()+expansionBatch)
		if len(c.bulk) < size {
			c.bulk = make([]byte, size)
		}
		b = c.bulk
	}
	le := binary.LittleEndian
	le.PutUint64(b[8:], q.Range.Generation)
	le.PutUint32(b[16:], uint32(q.Range.Start))
	le.PutUint32(b[20:], uint32(q.Range.End))
	le.PutUint64(b[24:], q.Skip)
	le.PutUint32(b[32:], uint32(q.Filter.MaxFromDay))
	b[36], b[37], b[38], b[39] = byte(q.Direction), byte(q.Operation)<<3, byte(q.Filter.Type), q.Filter.MinConfidence
	if q.Details {
		b[37] |= 4
	}
	if q.Filter.HasType {
		b[37] |= 1
	}
	if q.Filter.HasMaxFromDay {
		b[37] |= 2
	}
	if err := writeIDs(c.writer, b, requestHeader, q.Sources); err != nil {
		return c.fail(err)
	}
	var err error
	p.IDs, err = readIDs(c.reader, b, responseHeader, p.IDs, q.pageWords()+len(q.Sources))
	if err == ErrMissingView {
		return ErrMissingView
	}
	if err != nil {
		return c.fail(err)
	}
	p.Next = le.Uint64(b[8:])
	return nil
}

// A terminal error poisons this route. Drop borrowed references without
// closing the caller's stream. Missing views are retryable on the same stream.
func (c *TraversalClient) fail(err error) error {
	c.failed = err
	c.reader, c.writer, c.bulk = nil, nil, nil
	return err
}

// ServeTraversal serves one trusted stream until EOF or the first error.
// The caller must authenticate the peer, enforce deadlines and close the
// connection when this returns. Each connection owns its buffers.
func (s *TraversalShard) ServeTraversal(stream io.ReadWriter) error {
	return serveTraversal(s, stream)
}

func serveTraversal(s Expander, stream io.ReadWriter) error {
	b := make([]byte, responseHeader+4*(expansionPage+expansionBatch))
	var compressor *lz4.Compressor
	var reader io.Reader = stream
	var writer io.Writer = stream
	q := Expansion{Sources: make([]NodeID, 0, expansionBatch)}
	p := ExpansionPage{IDs: make([]NodeID, 0, expansionPage+expansionBatch)}
	le := binary.LittleEndian
	for {
		var err error
		q.Sources, err = readIDs(reader, b, requestHeader, q.Sources, expansionBatch)
		if err != nil {
			return err
		}
		q.Details = b[37]&4 != 0
		q.Operation = ReadOperation(b[37] >> 3)
		if q.Operation > ReadScanEdges {
			return ErrExpansion
		}
		if size := responseHeader + 4*(q.pageWords()+expansionBatch); len(b) < size {
			large := make([]byte, size)
			copy(large, b[:requestHeader])
			b = large
			p.IDs = make([]NodeID, 0, q.pageWords()+expansionBatch)
		}
		q.Range = TraversalRange{le.Uint64(b[8:]), NodeID(le.Uint32(b[16:])), NodeID(le.Uint32(b[20:]))}
		q.Skip = le.Uint64(b[24:])
		q.Direction = Direction(b[36])
		q.Filter = EdgeFilter{HasType: b[37]&1 != 0, HasMaxFromDay: b[37]&2 != 0, MaxFromDay: Day(le.Uint32(b[32:])), Type: EdgeType(b[38]), MinConfidence: b[39]}
		if err := s.Expand(&q, &p); err != nil {
			if err == ErrMissingView {
				le.PutUint32(b[4:], missingView)
				clear(b[8:responseHeader])
				if _, err := writer.Write(b[:responseHeader]); err != nil {
					return err
				}
				continue
			}
			if err == ErrTraversalRange {
				le.PutUint32(b[4:], staleRange)
				clear(b[8:responseHeader])
				if _, e := stream.Write(b[:responseHeader]); e != nil {
					return e
				}
			}
			return err
		}
		le.PutUint64(b[8:], p.Next)
		if q.Operation == ReadScanEdges {
			if compressor == nil {
				compressor = new(lz4.Compressor)
			}
			err = writeScan(writer, b, p.IDs, compressor)
		} else {
			err = writeIDs(writer, b, responseHeader, p.IDs)
		}
		if err != nil {
			return err
		}
	}
}
