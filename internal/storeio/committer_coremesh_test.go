package storeio

import (
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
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
