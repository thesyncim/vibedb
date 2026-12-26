package pgwire

// reactorRing is a power-of-2 circular byte buffer for partial reads, short
// writes, and pipelined multi-message batching on reactor connections. It is
// allocated lazily per connection only when an inline read or write cannot
// finish in one pass.
//
// Not safe for concurrent use.
type reactorRing struct {
	buf  []byte
	head int
	tail int
	mask int
}

const (
	defaultReactorRingCap     = 4 << 10
	maxRetainedReactorRingCap = 8 << 10
)

func nextPow2(n int) int {
	if n <= 1 {
		return 1
	}
	p := 1
	for p < n {
		p <<= 1
	}
	return p
}

func (r *reactorRing) ensureCap(need int) {
	curLen := r.Len()
	if len(r.buf) >= curLen+need && len(r.buf) > 0 {
		return
	}
	newCap := len(r.buf)
	if newCap == 0 {
		newCap = defaultReactorRingCap
	}
	for newCap < curLen+need {
		newCap <<= 1
	}
	nb := make([]byte, newCap)
	if curLen > 0 {
		r.copyTo(nb[:curLen])
	}
	r.buf = nb
	r.head = 0
	r.tail = curLen
	r.mask = newCap - 1
}

func (r *reactorRing) Len() int {
	return r.tail - r.head
}

func (r *reactorRing) Cap() int {
	return len(r.buf)
}

func (r *reactorRing) IsEmpty() bool {
	return r.head == r.tail
}

func (r *reactorRing) resetEmpty() {
	r.head = 0
	r.tail = 0
	if len(r.buf) > maxRetainedReactorRingCap {
		r.buf = nil
		r.mask = 0
	}
}

func (r *reactorRing) Reset() {
	r.resetEmpty()
}

func (r *reactorRing) copyTo(dst []byte) int {
	n := min(len(dst), r.Len())
	if n == 0 {
		return 0
	}
	first := r.head & r.mask
	contig := len(r.buf) - first
	if contig >= n {
		copy(dst[:n], r.buf[first:first+n])
		return n
	}
	copy(dst[:contig], r.buf[first:])
	copy(dst[contig:n], r.buf[:n-contig])
	return n
}

// Write appends all of p into the ring, growing to the next power of 2 when
// necessary.
func (r *reactorRing) Write(p []byte) {
	if len(p) == 0 {
		return
	}
	r.ensureCap(len(p))
	pos := r.tail & r.mask
	contig := len(r.buf) - pos
	if contig >= len(p) {
		copy(r.buf[pos:], p)
	} else {
		copy(r.buf[pos:], p[:contig])
		copy(r.buf, p[contig:])
	}
	r.tail += len(p)
}

// Read copies up to len(dst) bytes out of the ring and advances head.
func (r *reactorRing) Read(dst []byte) int {
	n := r.copyTo(dst)
	if n == 0 {
		return 0
	}
	r.head += n
	if r.head == r.tail {
		r.resetEmpty()
	}
	return n
}

// PeekContiguous returns the longest contiguous unread slice starting at head
// without copying. Useful for single-syscall unix.Write drains.
func (r *reactorRing) PeekContiguous() []byte {
	n := r.Len()
	if n == 0 {
		return nil
	}
	first := r.head & r.mask
	contig := len(r.buf) - first
	if contig > n {
		contig = n
	}
	return r.buf[first : first+contig]
}

// PeekPair returns one or two contiguous unread slices covering all buffered
// bytes without copying. When the ring wraps across the end of buf, second is
// non-empty so callers can flush both segments in a single unix.Writev syscall.
func (r *reactorRing) PeekPair() (first, second []byte) {
	n := r.Len()
	if n == 0 {
		return nil, nil
	}
	start := r.head & r.mask
	contig := len(r.buf) - start
	if contig >= n {
		return r.buf[start : start+n], nil
	}
	return r.buf[start:], r.buf[:n-contig]
}

// Discard advances head by n bytes (clamped to Len()).
func (r *reactorRing) Discard(n int) {
	if n <= 0 {
		return
	}
	avail := r.Len()
	if n >= avail {
		r.resetEmpty()
		return
	}
	r.head += n
}

// DrainInto appends all unread bytes into dst and resets the ring.
func (r *reactorRing) DrainInto(dst []byte) []byte {
	n := r.Len()
	if n == 0 {
		return dst
	}
	start := len(dst)
	if cap(dst)-start < n {
		grown := make([]byte, start, start+nextPow2(n))
		copy(grown, dst)
		dst = grown
	}
	dst = dst[:start+n]
	r.copyTo(dst[start:])
	r.resetEmpty()
	return dst
}
