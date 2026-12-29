package storeio

import "sync/atomic"

const (
	// swizzledFrameBits reserves the low 24 bits for a one-based frame index.
	// Value 0 denotes an empty slot, so valid frame indices are [0, swizzledMaxFrame].
	swizzledFrameBits = 24
	swizzledFrameMask = (uint64(1) << swizzledFrameBits) - 1
	swizzledMaxFrame  = int(swizzledFrameMask - 1) // 16_777_214
	swizzledEpochBits = 64 - swizzledFrameBits     // 40
	swizzledEpochMask = (uint64(1) << swizzledEpochBits) - 1
)

// SwizzledPageSlot is a pointer-free, pure-Go direct frame reference packed
// into a single atomic uint64 (8 bytes, strictly inside one cache line).
//
// Layout:
//   - low 24 bits: frameIdx + 1 (0 denotes an empty slot)
//   - high 40 bits: frame epoch (masked modulo 2^40)
//
// It holds zero Go pointers and uses zero unsafe code. Callers must always
// validate the loaded frame index and epoch through PageCache.PinSwizzled
// because frame eviction and epoch wrap are handled fail-closed there.
type SwizzledPageSlot struct {
	packed atomic.Uint64
}

func packSwizzledSlot(frameIdx int, epoch uint64) (uint64, bool) {
	if frameIdx < 0 || frameIdx > swizzledMaxFrame {
		return 0, false
	}
	return ((epoch & swizzledEpochMask) << swizzledFrameBits) | uint64(frameIdx+1), true
}

func unpackSwizzledSlot(v uint64) (frameIdx int, epoch uint64, ok bool) {
	low := v & swizzledFrameMask
	if low == 0 {
		return 0, 0, false
	}
	return int(low - 1), v >> swizzledFrameBits, true
}

// Load returns the packed (frameIdx, epoch) if the slot is non-empty.
// The returned epoch is truncated to the low 40 bits.
func (s *SwizzledPageSlot) Load() (frameIdx int, epoch uint64, ok bool) {
	if s == nil {
		return 0, 0, false
	}
	return unpackSwizzledSlot(s.packed.Load())
}

// Store atomically records (frameIdx, epoch) in the slot. If frameIdx is out
// of the representable [0, swizzledMaxFrame] range, the slot is cleared.
func (s *SwizzledPageSlot) Store(frameIdx int, epoch uint64) {
	if s == nil {
		return
	}
	packed, ok := packSwizzledSlot(frameIdx, epoch)
	if !ok {
		s.packed.Store(0)
		return
	}
	s.packed.Store(packed)
}

// Clear resets the slot to empty.
func (s *SwizzledPageSlot) Clear() {
	if s == nil {
		return
	}
	s.packed.Store(0)
}

// CompareAndClear clears the slot only if it still holds (frameIdx, epoch),
// preventing a slow reader from clobbering a concurrent slot refresh.
func (s *SwizzledPageSlot) CompareAndClear(frameIdx int, epoch uint64) bool {
	if s == nil {
		return false
	}
	want, ok := packSwizzledSlot(frameIdx, epoch)
	if !ok {
		return false
	}
	return s.packed.CompareAndSwap(want, 0)
}

// PinSwizzled acquires a lease for ref, taking the lock-free direct frame
// index fast path when slot points at a resident frame matching ref and its
// packed epoch. Hash directory lookup is completely bypassed on hit.
//
// On stale epoch, eviction, key mismatch, or non-ready frame state, slot is
// cleared via CompareAndClear before falling back to Acquire, which refreshes
// slot on success. Full 64-bit epoch and immutable key validation inside
// tryPinFrameReadyActive keep even 40-bit epoch wrap fail-closed.
func (c *PageCache) PinSwizzled(slot *SwizzledPageSlot, ref PageRef) (PageLease, error) {
	if c == nil {
		return PageLease{}, ErrPageCacheClosed
	}
	if slot == nil {
		return c.Acquire(ref)
	}
	key, err := c.validateRef(ref)
	if err != nil {
		return PageLease{}, err
	}
	if frameIdx, slotEpoch, ok := slot.Load(); ok {
		if frameIdx < c.frameCount && !c.closing.Load() {
			frame := c.residentFrame(frameIdx)
			if frame != nil &&
				(frame.epoch.Load()&swizzledEpochMask) == slotEpoch &&
				frame.state.Load() == uint32(pageCacheReady) {
				var lease PageLease
				if c.tryPinFrameReadyActive(frameIdx, frame, key, &lease) {
					if (lease.epoch & swizzledEpochMask) != slotEpoch {
						slot.Store(lease.frame, lease.epoch)
					}
					return lease, nil
				}
			}
		}
		slot.CompareAndClear(frameIdx, slotEpoch)
	}
	lease, err := c.Acquire(ref)
	if err != nil {
		return PageLease{}, err
	}
	if lease.frame <= swizzledMaxFrame {
		slot.Store(lease.frame, lease.epoch)
	} else {
		slot.Clear()
	}
	return lease, nil
}
