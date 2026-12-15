package graph

import (
	"encoding/binary"
	"io"
	"slices"
	"sync"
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

func writeIDs(w io.Writer, buf []byte, header int, ids []NodeID) error {
	binary.LittleEndian.PutUint32(buf, traversalMagic)
	binary.LittleEndian.PutUint32(buf[4:], uint32(len(ids)))
	for i, id := range ids {
		binary.LittleEndian.PutUint32(buf[header+i*4:], uint32(id))
	}
	n := header + len(ids)*4
	count, err := w.Write(buf[:n])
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
	for i := range dst {
		dst[i] = NodeID(binary.LittleEndian.Uint32(body[i*4:]))
	}
	return dst, nil
}

// Expand implements Expander. No buffer is shared with the caller after return.
func (c *TraversalClient) Expand(q *Expansion, p *ExpansionPage) error {
	if q.Operation > ReadBulkEdges || len(q.Sources) == 0 || len(q.Sources) > expansionBatch {
		return ErrExpansion
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failed != nil {
		return c.failed
	}
	b := c.buf[:]
	if q.Operation == ReadBulkEdges {
		if c.bulk == nil {
			c.bulk = make([]byte, responseHeader+4*(bulkPage+expansionBatch))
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
		c.failed = err
		return err
	}
	p.IDs, c.failed = readIDs(c.reader, b, responseHeader, p.IDs, q.pageWords()+len(q.Sources))
	if c.failed == ErrMissingView {
		c.failed = nil
		return ErrMissingView
	}
	if c.failed != nil {
		return c.failed
	}
	p.Next = le.Uint64(b[8:])
	return nil
}

// ServeTraversal serves one trusted stream until EOF or the first error.
// The caller must authenticate the peer, enforce deadlines and close the
// connection when this returns. Each connection owns its buffers.
func (s *TraversalShard) ServeTraversal(stream io.ReadWriter) error {
	return serveTraversal(s, stream)
}

func serveTraversal(s Expander, stream io.ReadWriter) error {
	b := make([]byte, responseHeader+4*(expansionPage+expansionBatch))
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
		if q.Operation > ReadBulkEdges {
			return ErrExpansion
		}
		if q.Operation == ReadBulkEdges && len(b) < responseHeader+4*(bulkPage+expansionBatch) {
			large := make([]byte, responseHeader+4*(bulkPage+expansionBatch))
			copy(large, b[:requestHeader])
			b = large
			p.IDs = make([]NodeID, 0, bulkPage+expansionBatch)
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
		if err := writeIDs(writer, b, responseHeader, p.IDs); err != nil {
			return err
		}
	}
}
