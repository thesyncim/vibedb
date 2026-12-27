package rafttransport

import (
	"math/bits"
	"sync"
	"sync/atomic"
)

const frameCacheShards = 16

type frameBufferShard struct {
	mu         sync.Mutex
	free       [bits.UintSize]*pooledFrameBuffer
	freeFramed [bits.UintSize]*pooledFrameBuffer
	freeCount  atomic.Int32
	_          [64]byte
}

type boundedFrameBufferCache struct {
	maxFrames int
	maxBytes  int64
	retain    int

	closed    atomic.Bool
	owned     frameBudget
	nextShard atomic.Uint64

	shards [frameCacheShards]frameBufferShard
}

func newBoundedFrameBufferCache(maxFrames int, maxBytes int64, retain int) boundedFrameBufferCache {
	return boundedFrameBufferCache{
		maxFrames: maxFrames,
		maxBytes:  maxBytes,
		retain:    retain,
	}
}

// frameBufferCapacity rounds retained buffers into a fixed power-of-two class.
// The final class is capped at retain when retain is not a power of two.
func frameBufferCapacity(size, retain int) (capacity int, class int, cacheable bool) {
	if size <= 0 || retain <= 0 {
		return 0, 0, false
	}
	if size > retain {
		return size, 0, false
	}
	class = bits.Len(uint(size - 1))
	capacity = 1 << class
	if capacity > retain {
		capacity = retain
	}
	return capacity, class, true
}

// framedFrameCapacity reserves the stream record header in the owned buffer.
// The prefix is charged to the same bounded cache as the frame body. A frame
// whose prefix would exceed the retained size is still valid, but is released
// after use instead of being warmed in the cache.
func framedFrameCapacity(frameSize, retain int) (capacity, class int, cacheable bool) {
	if frameSize <= 0 || retain <= 0 ||
		frameSize > int(^uint(0)>>1)-StreamRecordHeaderBytes {
		return 0, 0, false
	}
	storageSize := frameSize + StreamRecordHeaderBytes
	if storageSize > retain {
		return storageSize, 0, false
	}
	return frameBufferCapacity(storageSize, retain)
}

func (cache *boundedFrameBufferCache) get(size int) (*pooledFrameBuffer, error) {
	if cache == nil || size <= 0 || int64(size) > cache.maxBytes {
		return nil, ErrInvalidTransport
	}
	capacity, class, cacheable := frameBufferCapacity(size, cache.retain)
	return cache.getStorage(size, capacity, class, cacheable, false, -1)
}

func (cache *boundedFrameBufferCache) getFramed(frameSize int) (*pooledFrameBuffer, error) {
	return cache.getFramedShard(frameSize, -1)
}

func (cache *boundedFrameBufferCache) getFramedShard(frameSize int, shard int) (*pooledFrameBuffer, error) {
	if cache == nil || frameSize <= 0 ||
		frameSize > int(^uint(0)>>1)-StreamRecordHeaderBytes {
		return nil, ErrInvalidTransport
	}
	storageSize := frameSize + StreamRecordHeaderBytes
	if int64(storageSize) > cache.maxBytes {
		return nil, ErrInvalidTransport
	}
	capacity, class, cacheable := framedFrameCapacity(frameSize, cache.retain)
	return cache.getStorage(storageSize, capacity, class, cacheable, true, shard)
}

func (cache *boundedFrameBufferCache) popFromShard(
	shard *frameBufferShard,
	class int,
	framed bool,
) *pooledFrameBuffer {
	var buffer *pooledFrameBuffer
	if framed {
		buffer = shard.freeFramed[class]
		if buffer != nil {
			shard.freeFramed[class] = buffer.next
		}
	} else {
		buffer = shard.free[class]
		if buffer != nil {
			shard.free[class] = buffer.next
		}
	}
	if buffer != nil {
		buffer.next = nil
		shard.freeCount.Add(-1)
	}
	return buffer
}

func (cache *boundedFrameBufferCache) tryPopCached(
	class int,
	framed bool,
	hint int,
) *pooledFrameBuffer {
	if hint >= 0 {
		start := hint & (frameCacheShards - 1)
		shard := &cache.shards[start]
		if shard.freeCount.Load() > 0 {
			if shard.mu.TryLock() {
				buffer := cache.popFromShard(shard, class, framed)
				shard.mu.Unlock()
				if buffer != nil {
					return buffer
				}
			}
		}
		for offset := 1; offset < frameCacheShards; offset++ {
			s := &cache.shards[(start+offset)&(frameCacheShards-1)]
			if s.freeCount.Load() <= 0 {
				continue
			}
			if s.mu.TryLock() {
				buffer := cache.popFromShard(s, class, framed)
				s.mu.Unlock()
				if buffer != nil {
					return buffer
				}
			}
		}
		for offset := 0; offset < frameCacheShards; offset++ {
			s := &cache.shards[(start+offset)&(frameCacheShards-1)]
			if s.freeCount.Load() <= 0 {
				continue
			}
			s.mu.Lock()
			buffer := cache.popFromShard(s, class, framed)
			s.mu.Unlock()
			if buffer != nil {
				return buffer
			}
		}
		return nil
	}
	// Unhinted lookup: try uncontended shards first, then blocking scan.
	for i := range cache.shards {
		s := &cache.shards[i]
		if s.freeCount.Load() <= 0 {
			continue
		}
		if s.mu.TryLock() {
			buffer := cache.popFromShard(s, class, framed)
			s.mu.Unlock()
			if buffer != nil {
				return buffer
			}
		}
	}
	for i := range cache.shards {
		s := &cache.shards[i]
		if s.freeCount.Load() <= 0 {
			continue
		}
		s.mu.Lock()
		buffer := cache.popFromShard(s, class, framed)
		s.mu.Unlock()
		if buffer != nil {
			return buffer
		}
	}
	return nil
}

func (cache *boundedFrameBufferCache) evictOneFree() bool {
	for class := bits.UintSize - 1; class >= 0; class-- {
		for i := range cache.shards {
			s := &cache.shards[i]
			if s.freeCount.Load() <= 0 {
				continue
			}
			s.mu.Lock()
			var buffer *pooledFrameBuffer
			if b := s.free[class]; b != nil {
				s.free[class] = b.next
				buffer = b
			} else if b := s.freeFramed[class]; b != nil {
				s.freeFramed[class] = b.next
				buffer = b
			}
			if buffer != nil {
				buffer.next = nil
				capBytes := int64(buffer.ownedCapacity())
				s.freeCount.Add(-1)
				cache.owned.release(1, capBytes)
				buffer.bytes = nil
				buffer.record = nil
				s.mu.Unlock()
				return true
			}
			s.mu.Unlock()
		}
	}
	return false
}

func (cache *boundedFrameBufferCache) getStorage(
	size, capacity, class int,
	cacheable, framed bool,
	hint int,
) (*pooledFrameBuffer, error) {
	if cache == nil || size <= 0 || capacity < size {
		return nil, ErrInvalidTransport
	}
	if int64(capacity) > cache.maxBytes {
		return nil, ErrBackpressure
	}
	if cache.closed.Load() {
		return nil, ErrTransportClosed
	}
	if cacheable {
		if buffer := cache.tryPopCached(class, framed, hint); buffer != nil {
			if cache.closed.Load() {
				cache.put(buffer)
				return nil, ErrTransportClosed
			}
			if framed {
				buffer.record = buffer.record[:size]
				buffer.bytes = buffer.record[StreamRecordHeaderBytes:size]
			} else {
				buffer.bytes = buffer.bytes[:size]
			}
			return buffer, nil
		}
	}
	for {
		if cache.closed.Load() {
			return nil, ErrTransportClosed
		}
		if cache.owned.reserve(int64(capacity), cache.maxFrames, cache.maxBytes) {
			if cache.closed.Load() {
				cache.owned.release(1, int64(capacity))
				return nil, ErrTransportClosed
			}
			var shardIdx uint8
			if hint >= 0 {
				shardIdx = uint8(hint & (frameCacheShards - 1))
			} else {
				shardIdx = uint8(cache.nextShard.Add(1) & (frameCacheShards - 1))
			}
			buffer := &pooledFrameBuffer{framed: framed, shard: shardIdx}
			if framed {
				buffer.record = make([]byte, size, capacity)
				buffer.bytes = buffer.record[StreamRecordHeaderBytes:size]
			} else {
				buffer.bytes = make([]byte, size, capacity)
			}
			return buffer, nil
		}
		if !cache.evictOneFree() {
			return nil, ErrBackpressure
		}
	}
}

func (cache *boundedFrameBufferCache) put(buffer *pooledFrameBuffer) {
	if cache == nil || buffer == nil {
		return
	}
	capacity := buffer.ownedCapacity()
	cacheable := capacity <= cache.retain
	if cacheable {
		// Frame payloads are pure non-pointer []byte buffers overwritten in
		// full on reuse (appendOutbound + record length header / AppendPing),
		// so reslicing to [:0] avoids redundant full-payload memsets.
		if buffer.framed {
			buffer.record = buffer.record[:0]
			buffer.bytes = nil
		} else {
			buffer.bytes = buffer.bytes[:0]
		}
	}
	if !cacheable || cache.closed.Load() {
		cache.owned.release(1, int64(capacity))
		buffer.bytes = nil
		buffer.record = nil
		return
	}
	_, class, validClass := frameBufferCapacity(capacity, cache.retain)
	if !validClass {
		cache.owned.release(1, int64(capacity))
		buffer.bytes = nil
		buffer.record = nil
		return
	}
	shard := &cache.shards[buffer.shard&(frameCacheShards-1)]
	shard.mu.Lock()
	if cache.closed.Load() {
		shard.mu.Unlock()
		cache.owned.release(1, int64(capacity))
		buffer.bytes = nil
		buffer.record = nil
		return
	}
	if buffer.framed {
		buffer.next = shard.freeFramed[class]
		shard.freeFramed[class] = buffer
	} else {
		buffer.next = shard.free[class]
		shard.free[class] = buffer
	}
	shard.freeCount.Add(1)
	shard.mu.Unlock()
}

func (cache *boundedFrameBufferCache) close() {
	if cache == nil {
		return
	}
	cache.closed.Store(true)
	for i := range cache.shards {
		s := &cache.shards[i]
		s.mu.Lock()
		var freedFrames, freedBytes int64
		for class := range s.free {
			for _, head := range [2]*pooledFrameBuffer{s.free[class], s.freeFramed[class]} {
				for head != nil {
					next := head.next
					head.next = nil
					freedFrames++
					freedBytes += int64(head.ownedCapacity())
					head.bytes = nil
					head.record = nil
					head = next
				}
			}
			s.free[class] = nil
			s.freeFramed[class] = nil
		}
		if freedFrames != 0 {
			s.freeCount.Add(-int32(freedFrames))
			cache.owned.release(freedFrames, freedBytes)
		}
		s.mu.Unlock()
	}
}

func (cache *boundedFrameBufferCache) stats() (
	ownedFrames int,
	ownedBytes int64,
	freeFrames int,
	closed bool,
) {
	if cache == nil {
		return 0, 0, 0, true
	}
	for i := range cache.shards {
		freeFrames += int(cache.shards[i].freeCount.Load())
	}
	ownedFrames, ownedBytes = cache.owned.totals()
	if freeFrames > ownedFrames {
		freeFrames = ownedFrames
	}
	return ownedFrames, ownedBytes, freeFrames, cache.closed.Load()
}
