package storeio

import (
	"errors"
	"os"
	"sync"
	"testing"
	"time"
)

// A waiter that observes a persistence failure must not hold waitMu while it
// waits for the failing worker to drain: the worker broadcasts under waitMu
// before it signals the drain, so holding the lock deadlocked both forever.
func TestCommitterWaitDoesNotHoldLockWhileFailureDrains(t *testing.T) {
	c := &Committer{done: make(chan struct{}), failureNotified: make(chan struct{})}
	c.wait = sync.NewCond(&c.waitMu)
	c.published.Store(1)

	waited := make(chan error, 1)
	go func() { waited <- c.Wait(1) }()
	for c.waiters.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(10 * time.Millisecond) // let the waiter park in the condition

	// The worker records the failure; an unrelated progress broadcast wakes the
	// waiter first, so it observes the failure before the worker's own
	// broadcast and drain signal.
	injected := errors.New("injected device failure")
	c.failure.Store(&commitFailure{err: injected})
	c.broadcast()
	time.Sleep(10 * time.Millisecond)

	worker := make(chan struct{})
	go func() {
		defer close(worker)
		c.broadcast()
		c.notifyFailureDrained()
	}()
	select {
	case <-worker:
	case <-time.After(5 * time.Second):
		t.Fatal("failing worker deadlocked broadcasting to a waiter that holds waitMu")
	}
	select {
	case err := <-waited:
		if !errors.Is(err, injected) {
			t.Fatalf("Wait err=%v, want injected failure", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("waiter never observed the drained failure")
	}
}

type failingBufferDevice struct {
	err    error
	closed bool
}

func (*failingBufferDevice) Backend() Backend             { return BackendPortable }
func (d *failingBufferDevice) Buffer(int) ([]byte, error) { return nil, d.err }
func (*failingBufferDevice) Commit([]Write, Write) error  { return nil }
func (d *failingBufferDevice) Close() error               { d.closed = true; return nil }

func TestCommitterBufferInitFailureClosesDeviceAndNotifiesDrained(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "committer-buf-fail")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	want := errors.New("buffer map failed")
	dev := &failingBufferDevice{err: want}
	c := &Committer{
		deviceOptions:   DeviceOptions{Backend: BackendPortable},
		bufferCount:     2,
		done:            make(chan struct{}),
		failed:          make(chan struct{}),
		failureNotified: make(chan struct{}),
	}
	c.wait = sync.NewCond(&c.waitMu)
	c.initDone.Add(1)
	c.run(file, func(*os.File, DeviceOptions) (Device, error) {
		return dev, nil
	})
	c.initDone.Wait()
	res := c.initResult
	if !errors.Is(res.err, want) {
		t.Fatalf("init err = %v, want %v", res.err, want)
	}
	if !dev.closed {
		t.Fatal("expected device to be closed on Buffer init failure")
	}
	select {
	case <-c.failureNotified:
	default:
		t.Fatal("expected failureNotified to be closed on Buffer init failure")
	}
}

func TestCommitterLockFrameWritesOrdersAndRejectsDuplicates(t *testing.T) {
	file, storeID, refs := newPageCacheFixture(t, 2)
	cache, err := NewPageCache(file, PageCacheOptions{
		PageSize: pageCacheTestPageSize, ResidentBytes: 2 * pageCacheTestPageSize,
		StoreID: storeID,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()

	var writes [2]Write
	for i, ref := range refs {
		lease, acqErr := cache.Acquire(ref)
		if acqErr != nil {
			t.Fatal(acqErr)
		}
		pageCopy := append([]byte(nil), lease.Page()...)
		lease.Release()
		if !cache.Invalidate(ref) {
			t.Fatalf("Invalidate[%d] failed", i)
		}
		idx, buf, rErr := cache.reserveDirtyFrame(ref, ref.Generation)
		if rErr != nil {
			t.Fatalf("reserveDirtyFrame[%d]: %v", i, rErr)
		}
		copy(buf, pageCopy)
		hdr, _, oErr := OpenPage(buf)
		if oErr != nil {
			t.Fatalf("OpenPage[%d]: %v", i, oErr)
		}
		if err := cache.sealDirtyFrame(idx, ref, ref.Generation, hdr, buf); err != nil {
			t.Fatalf("sealDirtyFrame[%d]: %v", i, err)
		}
		writes[i] = Write{
			Offset:       int64(ref.Offset),
			Length:       ref.Length,
			frameIndex:   uint32(idx),
			kind:         ref.Kind,
			pendingFlags: pendingWriteFrameNative,
		}
	}

	c := &Committer{}
	c.frameCache.Store(cache)

	// Reverse order must succeed without lock-order inversion.
	reversed := []Write{writes[1], writes[0]}
	locked, err := c.lockFrameWrites(reversed)
	if err != nil || locked != 2 {
		t.Fatalf("lockFrameWrites(reversed) = (%d, %v), want (2, nil)", locked, err)
	}
	c.unlockFrameWrites(reversed, locked)

	// Duplicate frameIndex must fail closed instead of self-deadlocking.
	dup := []Write{writes[0], writes[0]}
	if locked, err := c.lockFrameWrites(dup); !errors.Is(err, ErrInvalidWrite) || locked != 0 {
		t.Fatalf("lockFrameWrites(dup) = (%d, %v), want (0, ErrInvalidWrite)", locked, err)
	}
}
