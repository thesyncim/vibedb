package graph

import (
	"context"
	"encoding/binary"
	"io"
	"os"
	"sync"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/vgraph"
)

const shardBlockCap = 4096

type shardWriteBuf struct {
	index    [64 << 10]byte
	data     [512 << 10]byte
	ids      [shardBlockCap]uint32
	row      []Edge
	f        *os.File
	ctx      context.Context
	nodes    uint32
	maxEdges uint64
	count    uint64
	dPos     int
	dataOff  int64
	emit     func([]uint32) error
}

func (wb *shardWriteBuf) flushData() error {
	if wb.dPos == 0 {
		return nil
	}
	if err := flushShardAt(wb.f, wb.data[:wb.dPos], wb.dataOff); err != nil {
		return err
	}
	wb.dataOff += int64(wb.dPos)
	wb.dPos = 0
	return nil
}

func (wb *shardWriteBuf) emitBatch(batch []uint32) error {
	if err := wb.ctx.Err(); err != nil {
		return err
	}
	if len(batch) > shardBlockCap || uint64(len(batch)) > wb.maxEdges-wb.count {
		return ErrAnalysisCapacity
	}
	if wb.dPos+len(batch)*16 > len(wb.data) {
		if err := wb.flushData(); err != nil {
			return err
		}
	}
	data := wb.data[wb.dPos:]
	nodes := wb.nodes
	off := 0
	for _, v := range batch {
		if v >= nodes {
			return ErrInvalidNodeID
		}
		d := data[off : off+16 : off+16]
		binary.NativeEndian.PutUint32(d[0:4], v)
		binary.NativeEndian.PutUint32(d[4:8], uint32(InvalidSpanID))
		binary.NativeEndian.PutUint64(d[8:16], 0)
		off += 16
	}
	wb.dPos += off
	wb.count += uint64(len(batch))
	return nil
}

func flushShardAt(f *os.File, buf []byte, off int64) error {
	n, err := f.WriteAt(buf, off)
	if err != nil {
		return err
	}
	if n != len(buf) {
		return io.ErrShortWrite
	}
	return nil
}

var shardWriteBufPool = sync.Pool{
	New: func() any {
		wb := new(shardWriteBuf)
		wb.emit = wb.emitBatch
		return wb
	},
}

// FileTraversalShard owns a temporary, immutable adjacency mapping. It
// supports the same operations as NewTraversalShard. Close releases disk
// space and waits for active expansions, not idle network connections.
type FileTraversalShard struct {
	state *fileShardState
}

type fileShardState struct {
	mu      sync.RWMutex
	shard   TraversalShard
	release func() error
}

// NewFileTraversalShard streams the owned rows into an unlinked file in dir.
// Source rows must be immutable during construction and support reuse of dst.
// Builder memory is proportional to the largest row, not the whole range.
// The source can be closed on return. Use disk-backed storage, not tmpfs.
func NewFileTraversalShard(ctx context.Context, dir string, src TraversalSource, start, end NodeID) (*FileTraversalShard, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if src == nil {
		return nil, ErrTraversalRange
	}
	return buildFileShard(ctx, dir, src, nil, TraversalRange{src.Generation(), start, end})
}

// NeighborSource streams directed, unweighted adjacency for a pinned
// generation. VisitNeighborBatches must not retain the buffer or visitor.
// Invoke the visitor synchronously in row order, including repeated edges.
type NeighborSource interface {
	NodeCount() uint32
	VisitNeighborBatches(id uint32, incoming bool, buf []uint32, visit func([]uint32) error) error
}

// NewFileShardFromNeighbors writes unweighted adjacency with fixed output
// buffers even when a single vertex has more edges than fit in memory.
func NewFileShardFromNeighbors(ctx context.Context, dir string, src NeighborSource, owned TraversalRange) (*FileTraversalShard, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if src == nil {
		return nil, ErrTraversalRange
	}
	return buildFileShard(ctx, dir, nil, src, owned)
}

func buildFileShard(ctx context.Context, dir string, src TraversalSource, ids NeighborSource, owned TraversalRange) (*FileTraversalShard, error) {
	start, end := owned.Start, owned.End
	var source interface{ NodeCount() uint32 } = src
	if ids != nil {
		source = ids
	}
	nodes := source.NodeCount()
	if start >= end || uint32(end) > nodes {
		return nil, ErrTraversalRange
	}
	closed, _ := source.(interface{ Closed() bool })
	if closed != nil && closed.Closed() {
		return nil, ErrTraversalRange
	}
	indexBytes := (2*uint64(end-start) + 1) * 8
	const maxBytes = uint64(^uint(0) >> 1)
	if indexBytes > maxBytes {
		return nil, ErrAnalysisCapacity
	}
	f, err := newShardFile(dir)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	total, err := writeShardRows(ctx, f, src, ids, owned, nodes, indexBytes)
	if err != nil {
		return nil, err
	}
	if closed != nil && closed.Closed() || src != nil && src.Generation() != owned.Generation || source.NodeCount() != nodes {
		return nil, ErrTraversalRange
	}
	if err := f.Sync(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b, release, err := mapShardFile(f, int(total))
	if err != nil {
		return nil, err
	}
	// The file is private to this process. Its native uint64 index begins
	// at a page boundary and its pointer-free CSR array is 8-byte aligned.
	s := TraversalShard{owned: owned, offsets: unsafe.Slice((*uint64)(unsafe.Pointer(&b[0])), int(indexBytes/8))}
	if total > indexBytes {
		s.edges = unsafe.Slice((*vgraph.CSREdge)(unsafe.Pointer(&b[indexBytes])), int((total-indexBytes)/uint64(unsafe.Sizeof(vgraph.CSREdge{}))))
	}
	return &FileTraversalShard{&fileShardState{shard: s, release: release}}, nil
}

func writeShardRows(ctx context.Context, f *os.File, src TraversalSource, ids NeighborSource, owned TraversalRange, nodes uint32, indexBytes uint64) (uint64, error) {
	const stride = uint64(unsafe.Sizeof(vgraph.CSREdge{}))
	wb := shardWriteBufPool.Get().(*shardWriteBuf)
	wb.f = f
	wb.ctx = ctx
	wb.nodes = nodes
	wb.maxEdges = (uint64(^uint(0)>>1) - indexBytes) / stride
	wb.count = 0
	wb.dPos = 0
	wb.dataOff = int64(indexBytes)
	defer func() {
		wb.f = nil
		wb.ctx = nil
		shardWriteBufPool.Put(wb)
	}()
	clear(wb.index[:8])
	iPos := 8
	var indexOff int64
	// An indexed source can encounter I/O or budget errors partway
	// through a row. Never publish a truncated adjacency list.
	fallible, _ := src.(interface{ Err() error })
	row := wb.row[:0]
	for u := owned.Start; u < owned.End; u++ {
		for side := range 2 {
			if err := ctx.Err(); err != nil {
				wb.row = row[:0]
				return 0, err
			}
			if ids != nil {
				if err := ids.VisitNeighborBatches(uint32(u), side != 0, wb.ids[:], wb.emit); err != nil {
					wb.row = row[:0]
					return 0, err
				}
			} else {
				if side == 0 {
					row = src.OutEdgesInto(u, EdgeFilter{}, row[:0])
				} else {
					row = src.InEdgesInto(u, EdgeFilter{}, row[:0])
				}
				if fallible != nil {
					if err := fallible.Err(); err != nil {
						wb.row = row[:0]
						return 0, err
					}
				}
				if uint64(len(row)) > wb.maxEdges-wb.count {
					wb.row = row[:0]
					return 0, ErrAnalysisCapacity
				}
				wb.count += uint64(len(row))
				for pos := 0; pos < len(row); pos += shardBlockCap {
					if err := ctx.Err(); err != nil {
						wb.row = row[:0]
						return 0, err
					}
					chunk := row[pos:][:min(shardBlockCap, len(row)-pos)]
					if wb.dPos+len(chunk)*16 > len(wb.data) {
						if err := wb.flushData(); err != nil {
							wb.row = row[:0]
							return 0, err
						}
					}
					data := wb.data[wb.dPos:]
					off := 0
					for _, e := range chunk {
						if uint32(e.Target) >= nodes {
							wb.row = row[:0]
							return 0, ErrInvalidNodeID
						}
						d := data[off : off+16 : off+16]
						binary.NativeEndian.PutUint32(d[0:4], uint32(e.Target))
						binary.NativeEndian.PutUint32(d[4:8], uint32(e.Span))
						binary.NativeEndian.PutUint32(d[8:12], uint32(e.FromDay))
						d[12] = uint8(e.Type)
						d[13] = e.Confidence
						binary.NativeEndian.PutUint16(d[14:16], e.Condition)
						off += 16
					}
					wb.dPos += off
				}
			}
			if iPos+8 > len(wb.index) {
				if err := flushShardAt(f, wb.index[:iPos], indexOff); err != nil {
					wb.row = row[:0]
					return 0, err
				}
				indexOff += int64(iPos)
				iPos = 0
			}
			binary.NativeEndian.PutUint64(wb.index[iPos:iPos+8], wb.count)
			iPos += 8
		}
	}
	wb.row = row[:0]
	if iPos > 0 {
		if err := flushShardAt(f, wb.index[:iPos], indexOff); err != nil {
			return 0, err
		}
	}
	if err := wb.flushData(); err != nil {
		return 0, err
	}
	return indexBytes + wb.count*stride, nil
}

// Range reports the generation and ordinal interval, even after Close.
func (s *FileTraversalShard) Range() TraversalRange { return s.state.shard.owned }

// Expand serves one page while holding a read lock on the mapping.
func (s *FileTraversalShard) Expand(q *Expansion, p *ExpansionPage) error {
	state := s.state
	state.mu.RLock()
	defer state.mu.RUnlock()
	if state.release == nil {
		return ErrTraversalRange
	}
	return state.shard.Expand(q, p)
}

// ServeTraversal serves one trusted stream with the same ownership and
// authentication requirements as TraversalShard.ServeTraversal.
func (s *FileTraversalShard) ServeTraversal(stream io.ReadWriter) error {
	return serveTraversal(s, stream)
}

// Close releases the mapping. Calls after the first are harmless.
func (s *FileTraversalShard) Close() error {
	if s == nil || s.state == nil {
		return nil
	}
	state := s.state
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.release == nil {
		return nil
	}
	err := state.release()
	if err == nil {
		state.shard.offsets, state.shard.edges, state.release = nil, nil, nil
	}
	return err
}
