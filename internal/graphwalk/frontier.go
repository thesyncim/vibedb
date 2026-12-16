// Package graphwalk shares the bounded sparse BFS queue between table graphs
// in the local SQL driver and the replicated gateway.
package graphwalk

import "errors"

const Batch = 64

var ErrLimit = errors.New("vibedb: graph workspace exceeds the statement memory budget")

type Frontier struct {
	Queue []uint32
	seen  []uint32
	// Limit covers the queue and offset table including growth. A negative
	// value opts out. Charge is optional admission by the owning session.
	Limit  int64
	Charge func(int64) error
}

func (w *Frontier) Bytes() int64 { return 4 * (int64(cap(w.Queue)) + int64(len(w.seen))) }

func (w *Frontier) Reset() {
	if w.Limit >= 0 && w.Bytes() > w.Limit {
		w.Queue, w.seen = nil, nil
	}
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

// Grow both arrays at once. The queue stays at half the hash capacity.
// This makes peak memory predictable and keeps duplicate visits free even
// at the budget boundary.
func (w *Frontier) grow() error {
	old := len(w.Queue)
	if uint64(old) >= 1<<31 || old > int(^uint(0)>>1)/6 {
		return ErrLimit
	}
	n := max(8, old*2)
	peak := w.Bytes() + 12*int64(n)
	if w.Limit >= 0 && peak > w.Limit {
		return ErrLimit
	}
	if w.Charge != nil {
		if err := w.Charge(peak); err != nil {
			return err
		}
	}
	block := make([]uint32, 3*n)
	copy(block, w.Queue)
	w.Queue = block[:old:n]
	w.seen = block[n:]
	for i, id := range w.Queue {
		w.seen[w.bucket(id)] = uint32(i + 1)
	}
	return nil
}

func (w *Frontier) Enqueue(id uint32) error {
	var i uint32
	if len(w.seen) > 0 {
		i = w.bucket(id)
		if w.seen[i] != 0 {
			return nil
		}
	}
	if len(w.Queue) == cap(w.Queue) {
		if err := w.grow(); err != nil {
			return err
		}
		i = w.bucket(id)
	}
	w.Queue = append(w.Queue, id)
	w.seen[i] = uint32(len(w.Queue))
	return nil
}
