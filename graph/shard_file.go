package graph

import (
	"bufio"
	"context"
	"encoding/binary"
	"io"
	"os"
	"sync"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/vgraph"
)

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
	index := bufio.NewWriterSize(io.NewOffsetWriter(f, 0), 64<<10)
	data := bufio.NewWriterSize(io.NewOffsetWriter(f, int64(indexBytes)), 512<<10)
	var word [8]byte
	if _, err := index.Write(word[:]); err != nil {
		return 0, err
	}
	var count uint64
	const stride = uint64(unsafe.Sizeof(vgraph.CSREdge{}))
	maxEdges := (uint64(^uint(0)>>1) - indexBytes) / stride
	// An indexed source can encounter I/O or budget errors partway
	// through a row. Never publish a truncated adjacency list.
	fallible, _ := src.(interface{ Err() error })
	var row []Edge
	const blockCap = 4096
	var enc [blockCap * int(stride)]byte
	var buf []uint32
	var emit func([]uint32) error
	if ids != nil {
		buf = make([]uint32, blockCap)
		emit = func(batch []uint32) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if len(batch) > blockCap || uint64(len(batch)) > maxEdges-count {
				return ErrAnalysisCapacity
			}
			off := 0
			for _, v := range batch {
				if v >= nodes {
					return ErrInvalidNodeID
				}
				d := enc[off : off+16 : off+16]
				binary.NativeEndian.PutUint32(d[0:4], v)
				binary.NativeEndian.PutUint32(d[4:8], uint32(InvalidSpanID))
				clear(d[8:16])
				off += 16
			}
			count += uint64(len(batch))
			_, err := data.Write(enc[:off])
			return err
		}
	}
	for u := owned.Start; u < owned.End; u++ {
		for side := range 2 {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
			if ids != nil {
				if err := ids.VisitNeighborBatches(uint32(u), side != 0, buf, emit); err != nil {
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
						return 0, err
					}
				}
				if uint64(len(row)) > maxEdges-count {
					return 0, ErrAnalysisCapacity
				}
				count += uint64(len(row))
				for pos := 0; pos < len(row); pos += blockCap {
					if err := ctx.Err(); err != nil {
						return 0, err
					}
					chunk := row[pos:][:min(blockCap, len(row)-pos)]
					off := 0
					for _, e := range chunk {
						if uint32(e.Target) >= nodes {
							return 0, ErrInvalidNodeID
						}
						d := enc[off : off+16 : off+16]
						binary.NativeEndian.PutUint32(d[0:4], uint32(e.Target))
						binary.NativeEndian.PutUint32(d[4:8], uint32(e.Span))
						binary.NativeEndian.PutUint32(d[8:12], uint32(e.FromDay))
						d[12] = uint8(e.Type)
						d[13] = e.Confidence
						binary.NativeEndian.PutUint16(d[14:16], e.Condition)
						off += 16
					}
					if _, err := data.Write(enc[:off]); err != nil {
						return 0, err
					}
				}
			}
			binary.NativeEndian.PutUint64(word[:], count)
			if _, err := index.Write(word[:]); err != nil {
				return 0, err
			}
		}
	}
	if err := index.Flush(); err != nil {
		return 0, err
	}
	if err := data.Flush(); err != nil {
		return 0, err
	}
	return indexBytes + count*stride, nil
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
