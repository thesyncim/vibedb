package storeio

import (
	"bytes"
	"errors"
	"fmt"
)

var (
	// ErrCanonicalPageBusy reports that a stable-reference materialization
	// target is absent, loading, dirty, or pinned. The caller must use its
	// ordinary copy-on-write path; it must never wait while holding the
	// publication gate.
	ErrCanonicalPageBusy = errors.New("vibedb: canonical Store page is not exclusively writable")
	// ErrCanonicalPageChanged reports that the resident page no longer equals
	// the before-image used to construct a materialization transaction.
	ErrCanonicalPageChanged = errors.New("vibedb: canonical Store page changed during materialization")
)

func (c *PageCache) validateCanonicalSwap(
	ref PageRef, expected, target []byte, dirtyGeneration uint64,
) (pageCacheKey, PageHeader, []byte, error) {
	if c == nil {
		return pageCacheKey{}, PageHeader{}, nil, ErrPageCacheClosed
	}
	key, err := c.validateRef(ref)
	if err != nil || dirtyGeneration <= ref.Generation ||
		len(expected) < int(ref.Length) || len(target) < int(ref.Length) {
		return pageCacheKey{}, PageHeader{}, nil, fmt.Errorf("%w: canonical reference, generation, or bytes", ErrPageCacheReference)
	}
	expected = expected[:int(ref.Length)]
	target = target[:int(ref.Length)]
	expectedHeader, _, err := OpenPage(expected)
	if err != nil {
		return pageCacheKey{}, PageHeader{}, nil, err
	}
	targetHeader, targetPayload, err := OpenPage(target)
	if err != nil {
		return pageCacheKey{}, PageHeader{}, nil, err
	}
	if !expectedHeader.matches(c.options.StoreID, ref) ||
		!targetHeader.matches(c.options.StoreID, ref) {
		return pageCacheKey{}, PageHeader{}, nil, fmt.Errorf("%w: canonical image identity does not match reference", ErrPageCacheReference)
	}
	if c.options.ValidateLoaded != nil {
		err = c.options.ValidateLoaded(targetHeader, targetPayload, ref)
	} else if c.options.Validate != nil {
		err = c.options.Validate(target, ref)
	}
	if err != nil {
		return pageCacheKey{}, PageHeader{}, nil, err
	}
	return key, targetHeader, target, nil
}

func (c *PageCache) swapCanonicalDirty(
	ref PageRef, before, after []byte, dirtyGeneration uint64, restore bool,
) error {
	expected, target := before, after
	busyErr := ErrCanonicalPageBusy
	if restore {
		expected, target = after, before
		busyErr = ErrCanonicalPageChanged
	}
	key, targetHeader, targetImg, err := c.validateCanonicalSwap(ref, expected, target, dirtyGeneration)
	if err != nil {
		return err
	}
	expectedImg := expected[:int(ref.Length)]

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing.Load() || c.closed {
		return ErrPageCacheClosed
	}
	index, ok := c.lookupLocked(cacheKeyHash(key), key)
	if !ok {
		return busyErr
	}
	frame := c.frameAt(index)
	frame.lock.Lock()
	defer frame.lock.Unlock()
	eligible := frame.state.Load() == uint32(pageCacheReady) && !c.framePinned(index, frame)
	if restore {
		eligible = eligible && frame.dirty == dirtyGeneration
	} else {
		eligible = eligible && frame.dirty == 0 && frame.flags.Load()&(pageCacheFrameWritePinned|pageCacheFrameDoomed) == 0
	}
	if !eligible {
		return busyErr
	}
	frame.state.Store(pageCacheExclusive)
	if !c.drainFramePins(index, frame) || c.framePinned(index, frame) {
		frame.state.Store(pageCacheReady)
		return busyErr
	}
	page := c.extentBytes(index, ref.Length)
	if !bytes.Equal(page, expectedImg) {
		frame.state.Store(pageCacheReady)
		return ErrCanonicalPageChanged
	}
	copy(page, targetImg)
	frame.payloadLength = targetHeader.PayloadLength
	frame.referenced.Store(true)
	if restore {
		frame.dirty = 0
		c.dirtyBytes -= uint64(frame.length())
		c.dischargeDirtyLocked(index, frame.reservationSpan, dirtyGeneration)
		c.removeDirtyFrameLocked(index)
	} else {
		frame.dirty = dirtyGeneration
		c.dirtyBytes += uint64(frame.length())
		c.chargeDirtyLocked(index, frame.reservationSpan, dirtyGeneration)
		c.recordDirtyFrameLocked(index)
	}
	frame.state.Store(pageCacheReady)
	return nil
}

// ReplaceCanonicalDirty atomically swaps one clean, unpinned resident page to
// an encoded after-image without changing its PageRef. It is a writer-only
// operation for recovery-journaled canonical materialization. Ordinary reads
// never call or branch on it.
//
// before and after must be complete, independently owned page images. The
// caller must already have blocked snapshot acquisition and proved that no
// active snapshot or recovery root requires the before-image. On success the
// frame remains non-evictable until dirtyGeneration becomes durable.
func (c *PageCache) ReplaceCanonicalDirty(
	ref PageRef, before, after []byte, dirtyGeneration uint64,
) error {
	return c.swapCanonicalDirty(ref, before, after, dirtyGeneration, false)
}

// RestoreCanonicalDirty reverses the exact successful replacement identified
// by after before its publication has been accepted. Callers roll back a
// multi-page transaction in reverse replacement order. Once the batch is
// queued, recovery and the durability fence—not this method—own failures.
func (c *PageCache) RestoreCanonicalDirty(
	ref PageRef, before, after []byte, dirtyGeneration uint64,
) error {
	return c.swapCanonicalDirty(ref, before, after, dirtyGeneration, true)
}
