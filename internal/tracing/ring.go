package tracing

import "sync/atomic"

// DefaultQueueCapacity is the default bounded ring capacity for finished spans.
const DefaultQueueCapacity = 4096

type ringSlot struct {
	seq  atomic.Uint64
	data SpanData
}

// spanRing is a bounded, lock-free multi-producer/multi-consumer ring buffer
// (Vyukov algorithm). Producers never block: when the ring is full, TryEnqueue
// immediately drops the span and increments the atomic dropped counter.
type spanRing struct {
	_       [56]byte
	head    atomic.Uint64
	_       [56]byte
	tail    atomic.Uint64
	_       [56]byte
	dropped atomic.Uint64
	_       [56]byte

	mask  uint64
	slots []ringSlot
}

func newSpanRing(capacity int) *spanRing {
	if capacity <= 0 {
		capacity = DefaultQueueCapacity
	}
	pow2 := nextPowerOfTwo(capacity)
	if pow2 < 2 {
		pow2 = 2
	}
	slots := make([]ringSlot, pow2)
	for i := range slots {
		slots[i].seq.Store(uint64(i))
	}
	return &spanRing{
		mask:  uint64(pow2 - 1),
		slots: slots,
	}
}

func nextPowerOfTwo(n int) int {
	if n <= 2 {
		return 2
	}
	n--
	n |= n >> 1
	n |= n >> 2
	n |= n >> 4
	n |= n >> 8
	n |= n >> 16
	// Portable across 32-bit and 64-bit platforms.
	if ^uint(0)>>63 != 0 {
		n |= n >> 32
	}
	n++
	if n <= 0 {
		return DefaultQueueCapacity
	}
	return n
}

// Cap returns the fixed capacity of the ring buffer.
func (r *spanRing) Cap() int {
	return len(r.slots)
}

// Dropped returns the total number of spans dropped due to a full ring.
func (r *spanRing) Dropped() uint64 {
	return r.dropped.Load()
}

// Len returns an approximate count of queued spans.
func (r *spanRing) Len() int {
	h := r.head.Load()
	t := r.tail.Load()
	if h <= t {
		return 0
	}
	diff := h - t
	if diff > uint64(len(r.slots)) {
		return len(r.slots)
	}
	return int(diff)
}

// TryEnqueue inserts span into the ring without blocking.
// If the ring is full, span is dropped, Dropped() is incremented, and false is returned.
func (r *spanRing) TryEnqueue(span SpanData) bool {
	for {
		pos := r.head.Load()
		slot := &r.slots[pos&r.mask]
		seq := slot.seq.Load()
		diff := int64(seq) - int64(pos)
		if diff == 0 {
			if r.head.CompareAndSwap(pos, pos+1) {
				slot.data = span
				slot.seq.Store(pos + 1)
				return true
			}
		} else if diff < 0 {
			r.dropped.Add(1)
			return false
		}
	}
}

// TryDequeue removes and returns the oldest span in the ring, or false if empty.
func (r *spanRing) TryDequeue() (SpanData, bool) {
	for {
		pos := r.tail.Load()
		slot := &r.slots[pos&r.mask]
		seq := slot.seq.Load()
		diff := int64(seq) - int64(pos+1)
		if diff == 0 {
			if r.tail.CompareAndSwap(pos, pos+1) {
				data := slot.data
				slot.data = SpanData{}
				slot.seq.Store(pos + r.mask + 1)
				return data, true
			}
		} else if diff < 0 {
			return SpanData{}, false
		}
	}
}

// DrainInto dequeues up to max spans into dst and returns the extended slice.
func (r *spanRing) DrainInto(dst []SpanData, max int) []SpanData {
	for i := 0; i < max; i++ {
		span, ok := r.TryDequeue()
		if !ok {
			break
		}
		dst = append(dst, span)
	}
	return dst
}
