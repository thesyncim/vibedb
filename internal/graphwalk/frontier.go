// Package graphwalk shares the bounded sparse BFS queue between table graphs
// in the local SQL driver and the replicated gateway.
package graphwalk

import "errors"

const (
	MaxVertices = 1 << 16
	MaxProbes   = 1 << 20
	Batch       = 64
)

var ErrLimit = errors.New("vibedb: session graph traversal limit exceeded")

type Frontier struct {
	Queue []uint32
	seen  []uint32
}

func (w *Frontier) Reset() {
	w.Queue = w.Queue[:0]
	clear(w.seen)
}

// The open-addressed table holds one-based offsets into the queue. Space
// depends on the number of reached vertices, even for sparse application IDs.
func (w *Frontier) bucket(id uint32) uint32 {
	mask := uint32(len(w.seen) - 1)
	h := id
	h ^= h >> 16
	h *= 0x7feb352d
	h ^= h >> 15
	h *= 0x846ca68b
	h ^= h >> 16
	for i := h & mask; ; i = (i + 1) & mask {
		pos := w.seen[i]
		if pos == 0 || w.Queue[pos-1] == id {
			return i
		}
	}
}

func (w *Frontier) Enqueue(id uint32) error {
	if len(w.seen) == 0 {
		w.seen = make([]uint32, 16)
	}
	i := w.bucket(id)
	if w.seen[i] != 0 {
		return nil
	}
	if len(w.Queue) >= MaxVertices {
		return ErrLimit
	}
	if len(w.Queue)*2 >= len(w.seen) {
		w.seen = make([]uint32, len(w.seen)*2)
		for j, node := range w.Queue {
			w.seen[w.bucket(node)] = uint32(j + 1)
		}
		i = w.bucket(id)
	}
	w.Queue = append(w.Queue, id)
	w.seen[i] = uint32(len(w.Queue))
	return nil
}
