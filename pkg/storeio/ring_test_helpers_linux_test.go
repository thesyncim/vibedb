//go:build linux && (amd64 || arm64 || riscv64 || loong64)

package storeio

import (
	"errors"
	"os"
	"syscall"
	"testing"
)

func newFixedTestRing(t *testing.T) (*Ring, *os.File) {
	t.Helper()
	ring, err := Open(Config{Entries: 8, SingleIssuer: true})
	if errors.Is(err, ErrUnavailable) || errors.Is(err, ErrUnsupported) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.CreateTemp(t.TempDir(), "ring")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	if err := ring.RegisterFiles([]int{int(file.Fd())}); err != nil {
		if errors.Is(err, syscall.ENOMEM) || errors.Is(err, syscall.EPERM) {
			t.Skip(err)
		}
		t.Fatal(err)
	}
	if err := ring.RegisterBuffers(2, syscall.Getpagesize()); err != nil {
		if errors.Is(err, syscall.ENOMEM) || errors.Is(err, syscall.EPERM) {
			t.Skip(err)
		}
		t.Fatal(err)
	}
	return ring, file
}

func newRingTestDevice(t *testing.T) (Device, *os.File) {
	t.Helper()
	file, err := os.CreateTemp(t.TempDir(), "ring-device")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	device, err := OpenDevice(file, DeviceOptions{
		Backend: BackendIOUring, BufferCount: 3, BufferSize: os.Getpagesize(),
		QueueDepth: 8, SingleIssuer: true,
	})
	if errors.Is(err, ErrUnavailable) || errors.Is(err, ErrUnsupported) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	return device, file
}

func newRingTestCommitter(t *testing.T) (*Committer, *os.File) {
	t.Helper()
	file, err := os.CreateTemp(t.TempDir(), "ring-committer")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	committer, err := NewCommitter(file, DeviceOptions{
		Backend: BackendIOUring, BufferCount: 3, BufferSize: os.Getpagesize(), QueueDepth: 8,
	}, CommitterOptions{QueueSlots: 4, MaxPagesPerBatch: 1, GroupLimit: 4})
	if errors.Is(err, ErrUnavailable) || errors.Is(err, ErrUnsupported) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	return committer, file
}
