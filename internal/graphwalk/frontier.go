// Package graphwalk shares bounded sparse graph searches between the local
// SQL driver and the replicated gateway.
package graphwalk

import "errors"

const (
	Batch         = 64
	dirtyCap      = 64
	dirtyOverflow = 0xff
)

var ErrLimit = errors.New("vibedb: graph workspace exceeds the statement memory budget")

type dirtyList struct {
	idx [dirtyCap]uint32
	n   uint8
}

func (d *dirtyList) record(i uint32) {
	if d.n < dirtyCap {
		d.idx[d.n] = i
		d.n++
		return
	}
	d.n = dirtyOverflow
}

func (d *dirtyList) reset(s []uint32) {
	n := d.n
	if n == 0 {
		return
	}
	if n <= dirtyCap {
		for _, idx := range d.idx[:n] {
			s[idx] = 0
		}
	} else {
		clear(s)
	}
	d.n = 0
}

type Frontier struct {
	routes routeState
	Queue  []uint32
	seen   []uint32
	// Limit covers the queue and offset table including growth. A negative
	// value opts out. Charge is optional admission by the owning session.
	Limit     int64
	Charge    func(int64) error
	seenDirty dirtyList
}

func (w *Frontier) Bytes() int64    { return w.bfsBytes() + w.routes.bytes() }
func (w *Frontier) bfsBytes() int64 { return 4 * (int64(cap(w.Queue)) + int64(len(w.seen))) }

// Trim releases an inactive search if the combined workspace no longer
// fits. The two algorithms never expand vertices concurrently.
func (w *Frontier) Trim() {
	if w.Limit < 0 {
		return
	}
	if w.Bytes() > w.Limit {
		w.routes = routeState{}
	}
	if w.Bytes() > w.Limit {
		w.Queue, w.seen = nil, nil
		w.seenDirty.n = 0
	}
}

func (w *Frontier) Reset() {
	w.Trim()
	w.Queue = w.Queue[:0]
	w.seenDirty.reset(w.seen)
}

// The open-addressed table holds one-based offsets into the queue. Space
// depends on the number of reached vertices, even for sparse application IDs.
func hashID(id uint32) uint32 {
	h := id
	h ^= h >> 16
	h *= 0x7feb352d
	h ^= h >> 15
	h *= 0x846ca68b
	h ^= h >> 16
	return h
}

func (w *Frontier) bucket(id uint32) uint32 {
	mask := uint32(len(w.seen) - 1)
	for i := hashID(id) & mask; ; i = (i + 1) & mask {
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
	peak := w.bfsBytes() + 12*int64(n)
	if w.Limit >= 0 && peak > w.Limit {
		return ErrLimit
	}
	if w.Limit >= 0 && peak+w.routes.bytes() > w.Limit {
		w.routes = routeState{}
	}
	peak += w.routes.bytes()
	if w.Charge != nil {
		if err := w.Charge(peak); err != nil {
			return err
		}
	}
	block := make([]uint32, 3*n)
	copy(block, w.Queue)
	w.Queue = block[:old:n]
	w.seen = block[n:]
	w.seenDirty.n = 0
	for i, id := range w.Queue {
		b := w.bucket(id)
		w.seen[b] = uint32(i + 1)
		w.seenDirty.record(b)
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
	w.seenDirty.record(i)
	return nil
}
