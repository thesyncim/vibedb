package storeio

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"
)

func TestCommitterCoremeshOptionsAndRingFD(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "committer.db")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	pinCore := 0
	var wakeCalls atomic.Int64
	c, err := NewCommitter(file, DeviceOptions{
		Backend:     BackendPortable,
		BufferCount: 8,
		BufferSize:  os.Getpagesize(),
	}, CommitterOptions{
		QueueSlots: 4,
		PinCore:    &pinCore,
		WakeByRingFD: func(int) error {
			wakeCalls.Add(1)
			return ErrUnavailable
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := c.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	if fd := c.RingFD(); fd != -1 {
		t.Fatalf("portable Committer RingFD() = %d, want -1", fd)
	}
	if wakeCalls.Load() != 0 {
		t.Fatalf("WakeByRingFD called %d times on portable backend, want 0", wakeCalls.Load())
	}

	pageSize := os.Getpagesize()
	for gen := uint64(1); gen <= 16; gen++ {
		batch, err := c.Begin(1)
		if err != nil {
			t.Fatal(err)
		}
		buf, err := batch.PageBuffer(0)
		if err != nil {
			t.Fatal(err)
		}
		buf[0] = byte(gen)
		if err := batch.SetPage(0, int64((gen+1)*uint64(pageSize)), pageSize); err != nil {
			t.Fatal(err)
		}
		rootBuf, err := batch.RootBuffer()
		if err != nil {
			t.Fatal(err)
		}
		rootBuf[0] = byte(gen)
		if err := batch.SetRoot(0, pageSize); err != nil {
			t.Fatal(err)
		}
		if err := batch.Publish(gen); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	if got := c.DurableGeneration(); got != 16 {
		t.Fatalf("DurableGeneration() = %d, want 16", got)
	}
	if runtime.GOOS != "linux" && (*Committer)(nil).RingFD() != -1 {
		t.Fatal("nil Committer RingFD() != -1")
	}
}

type wakeInjectingRingQueue struct {
	*fakeRingQueue
	wakes []Completion
}

func (w *wakeInjectingRingQueue) PopBatch(max uint32) ([]Completion, error) {
	if len(w.wakes) == 0 {
		return w.fakeRingQueue.PopBatch(max)
	}
	n := min(int(max), len(w.wakes))
	out := append([]Completion(nil), w.wakes[:n]...)
	w.wakes = w.wakes[n:]
	return out, nil
}

func TestRingDeviceMsgRingWakeDoesNotOverflow(t *testing.T) {
	pageSize := os.Getpagesize()
	fake := newFakeRingQueue(8, 4, pageSize, 4)
	wq := &wakeInjectingRingQueue{
		fakeRingQueue: fake,
		// Seed unsolicited MSG_RING wake and multishot wake-poll completions
		// ahead of real commit completions without disturbing fake.outstanding
		// (matching real Ring.PopBatch behavior); waitCompletions must ignore
		// them cleanly.
		wakes: []Completion{
			{UserData: MsgRingWakeUserData, Result: 0},
			{UserData: ringWakePollTag, Result: int32(PollIn), Flags: CQEFlagMore},
		},
	}
	dev := &ringDevice{
		queue:       wq,
		bufferSize:  pageSize,
		buffers:     4,
		seen:        make([]uint64, 1),
		wakeEventFD: -1,
	}
	defer dev.Close()

	page, err := dev.Buffer(0)
	if err != nil {
		t.Fatal(err)
	}
	root, err := dev.Buffer(1)
	if err != nil {
		t.Fatal(err)
	}
	copy(page, "wake-page")
	copy(root, "wake-root")
	if err := dev.Commit(
		[]Write{{Offset: int64(pageSize), Length: 9, Buffer: 0}},
		Write{Offset: 0, Length: 9, Buffer: 1},
	); err != nil {
		t.Fatalf("Commit with interleaved wake CQEs: %v", err)
	}
	if got := string(fake.backing[0]); got != "wake-root" {
		t.Fatalf("backing root = %q, want %q", got, "wake-root")
	}
	if got := string(fake.backing[int64(pageSize)]); got != "wake-page" {
		t.Fatalf("backing page = %q, want %q", got, "wake-page")
	}
}

func TestCommitterIOUringWakeAndClose(t *testing.T) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	src, err := OpenReactorRing(Config{Entries: 16, SingleIssuer: true})
	if errors.Is(err, ErrUnavailable) || errors.Is(err, ErrUnsupported) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	if !src.Features().MsgRing {
		t.Skip("kernel does not support IORING_OP_MSG_RING")
	}

	dir := t.TempDir()
	path := filepath.Join(dir, "uring-committer.db")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	var msgWakes atomic.Int64
	var forceFallback atomic.Bool
	c, err := NewCommitter(file, DeviceOptions{
		Backend:     BackendIOUring,
		BufferCount: 8,
		BufferSize:  os.Getpagesize(),
		QueueDepth:  8,
	}, CommitterOptions{
		QueueSlots:       4,
		MaxPagesPerBatch: 1,
		GroupLimit:       4,
		WakeByRingFD: func(fd int) error {
			if forceFallback.Load() {
				return ErrUnavailable
			}
			if err := src.PrepareMsgRing(fd, MsgRingWakeUserData, 0, 77); err != nil {
				return err
			}
			if err := src.SubmitAndWait(1); err != nil {
				return err
			}
			comp, ok, err := src.Pop()
			if err != nil || !ok {
				return ErrOverflow
			}
			if err := completionErr(comp); err != nil {
				return err
			}
			msgWakes.Add(1)
			return nil
		},
	})
	if errors.Is(err, ErrUnavailable) || errors.Is(err, ErrUnsupported) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}

	if fd := c.RingFD(); fd < 0 {
		_ = c.Close()
		t.Fatalf("io_uring Committer RingFD() = %d, want >= 0", fd)
	}
	if c.wakeFD.Load() < 0 {
		_ = c.Close()
		t.Fatal("io_uring Committer wakeFD < 0, want armed multishot eventfd")
	}

	pageSize := os.Getpagesize()
	waitParked := func() {
		deadline := time.Now().Add(time.Second)
		for c.workerWait.Load() != 1 {
			if time.Now().After(deadline) {
				return
			}
			time.Sleep(time.Millisecond)
		}
	}
	publishAndWait := func(gen uint64) {
		batch, err := c.Begin(1)
		if err != nil {
			t.Fatal(err)
		}
		buf, err := batch.PageBuffer(0)
		if err != nil {
			t.Fatal(err)
		}
		buf[0] = byte(gen)
		if err := batch.SetPage(0, int64((gen+1)*uint64(pageSize)), pageSize); err != nil {
			t.Fatal(err)
		}
		rootBuf, err := batch.RootBuffer()
		if err != nil {
			t.Fatal(err)
		}
		rootBuf[0] = byte(gen)
		if err := batch.SetRoot(0, pageSize); err != nil {
			t.Fatal(err)
		}
		if err := batch.Publish(gen); err != nil {
			t.Fatal(err)
		}
		if err := c.Wait(gen); err != nil {
			t.Fatal(err)
		}
	}

	// Unsolicited MSG_RING wake while worker is busy or sleeping must never
	// trip ErrOverflow.
	waitParked()
	if err := src.PrepareMsgRing(c.RingFD(), MsgRingWakeUserData, 0, 78); err != nil {
		_ = c.Close()
		t.Fatal(err)
	}
	if err := src.SubmitAndWait(1); err != nil {
		_ = c.Close()
		t.Fatal(err)
	}
	if comp, ok, err := src.Pop(); err != nil || !ok || completionErr(comp) != nil {
		_ = c.Close()
		t.Fatalf("spurious msg_ring send = (%+v, %v, %v)", comp, ok, err)
	}

	waitParked()
	publishAndWait(1)
	if msgWakes.Load() == 0 {
		t.Log("worker was spinning when gen 1 arrived; retrying parked wake")
		waitParked()
		publishAndWait(2)
	}
	if msgWakes.Load() == 0 {
		_ = c.Close()
		t.Fatal("expected at least one live MSG_RING wakeup delivery")
	}

	// Force eventfd fallback wakeups while parked.
	forceFallback.Store(true)
	nextGen := c.DurableGeneration() + 1
	waitParked()
	publishAndWait(nextGen)
	if got := c.DurableGeneration(); got != nextGen {
		_ = c.Close()
		t.Fatalf("DurableGeneration() = %d, want %d", got, nextGen)
	}

	// Ensure Close() returns deterministically without hanging on the armed
	// multishot eventfd poll.
	closed := make(chan error, 1)
	go func() { closed <- c.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close hung on io_uring committer with armed multishot eventfd poll")
	}
}
