package splitcontroller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibejson"
)

func boundedDeadline(ctx context.Context, configured time.Time) time.Time {
	if ctx == nil || configured.IsZero() {
		return time.Time{}
	}
	if deadline, ok := ctx.Deadline(); ok && deadline.Before(configured) {
		return deadline
	}
	return configured
}

func setConnReadDeadline(ctx context.Context, conn rafttransport.PeerConnection, deadline time.Time, errSentinel error) error {
	value := boundedDeadline(ctx, deadline)
	if value.IsZero() {
		return errSentinel
	}
	return conn.SetReadDeadline(value)
}

func setConnWriteDeadline(ctx context.Context, conn rafttransport.PeerConnection, deadline time.Time, errSentinel error) error {
	value := boundedDeadline(ctx, deadline)
	if value.IsZero() {
		return errSentinel
	}
	return conn.SetWriteDeadline(value)
}

func writeAll(writer io.Writer, raw []byte) error {
	for len(raw) != 0 {
		written, err := writer.Write(raw)
		if err != nil {
			return err
		}
		if written <= 0 || written > len(raw) {
			return io.ErrShortWrite
		}
		raw = raw[written:]
	}
	return nil
}

type byteBudget struct {
	mu    sync.Mutex
	limit uint64
	used  uint64
}

func (b *byteBudget) acquire(size uint64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if size == 0 || size > b.limit-b.used {
		return false
	}
	b.used += size
	return true
}

func (b *byteBudget) release(size uint64) {
	b.mu.Lock()
	if size > b.used {
		panic("splitcontroller: transport byte budget underflow")
	}
	b.used -= size
	b.mu.Unlock()
}

// runBounded executes fn(0..n-1) in parallel with at most concurrency workers.
// When concurrency <= 0 or concurrency >= n, no semaphore is used.
func runBounded(n, concurrency int, fn func(index int)) {
	if n <= 0 {
		return
	}
	if n == 1 {
		fn(0)
		return
	}
	var sem chan struct{}
	if concurrency > 0 && concurrency < n {
		sem = make(chan struct{}, concurrency)
	}
	var wg sync.WaitGroup
	wg.Add(n)
	for i := range n {
		go func(index int) {
			defer wg.Done()
			if sem != nil {
				sem <- struct{}{}
				defer func() { <-sem }()
			}
			fn(index)
		}(i)
	}
	wg.Wait()
}

func openCanonicalVibeJSON[T any](raw []byte, maxBytes int, errSentinel error) (T, error) {
	var value T
	if len(raw) == 0 || len(raw) > maxBytes {
		return value, errSentinel
	}
	if err := vibejson.Unmarshal(raw, &value); err != nil {
		return value, errors.Join(errSentinel, err)
	}
	canonical, err := appendCanonicalVibeJSON(nil, &value)
	if err != nil || !bytes.Equal(canonical, raw) {
		return value, errors.Join(errSentinel, err)
	}
	return value, nil
}

func appendCanonicalVibeJSONMax[T any](dst []byte, value *T, maxBytes int, errSentinel error) ([]byte, error) {
	canonical, err := appendCanonicalVibeJSON(dst, value)
	if err != nil || len(canonical)-len(dst) > maxBytes {
		return dst, errors.Join(errSentinel, err)
	}
	return canonical, nil
}

func derivedClientID(domain []byte, op OperationID) replication.ID128 {
	hash := sha256.New()
	_, _ = hash.Write(domain)
	_, _ = hash.Write(op[:])
	var sum [sha256.Size]byte
	_ = hash.Sum(sum[:0])
	var id replication.ID128
	copy(id[:], sum[:len(id)])
	return id
}

func derivedTenant(prefix string, op OperationID) []byte {
	const hexDigits = "0123456789abcdef"
	buf := make([]byte, len(prefix)+2*sha256.Size)
	n := copy(buf, prefix)
	for _, b := range op {
		buf[n] = hexDigits[b>>4]
		buf[n+1] = hexDigits[b&0x0f]
		n += 2
	}
	return buf
}

func nextExpBackoff(base, ceiling time.Duration, failures uint64) time.Duration {
	delay := base
	for i := uint64(1); i < failures && delay < ceiling; i++ {
		if delay > ceiling/2 {
			return ceiling
		}
		delay *= 2
	}
	if delay > ceiling {
		return ceiling
	}
	return delay
}

func nextExpBackoffU64(base, ceiling uint64, failures uint8) uint64 {
	delay := base
	for step := uint8(1); step < failures && delay < ceiling; step++ {
		if delay > ceiling-delay {
			return ceiling
		}
		delay <<= 1
	}
	if delay > ceiling {
		return ceiling
	}
	return delay
}

func findByKey[E any, K comparable](entries []E, key K, keyOf func(*E) K) int {
	for i := range entries {
		if keyOf(&entries[i]) == key {
			return i
		}
	}
	return -1
}

func controlResponseDigest(step [sha256.Size]byte, payload []byte) [sha256.Size]byte {
	h := sha256.New()
	_, _ = h.Write(step[:])
	_, _ = h.Write(payload)
	var sum [sha256.Size]byte
	_ = h.Sum(sum[:0])
	return sum
}

func putU32BE(dst []byte, v uint32) { binary.BigEndian.PutUint32(dst, v) }
