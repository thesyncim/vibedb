package storeio

import (
	"bytes"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestMmapReadWindowLifecycleAndBounds(t *testing.T) {
	if !supportsReadOnlyMmap() {
		t.Skip("OS mmap unsupported on this platform")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "window.bin")
	payload := bytes.Repeat([]byte{0x11, 0x22, 0x33, 0x44, 0xaa, 0xbb, 0xcc, 0xdd}, 1024)
	if err := os.WriteFile(path, payload, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer f.Close()

	// Invalid inputs fail safe with (nil, nil).
	if w, err := OpenMmapReadWindow(nil, uint64(len(payload))); err != nil || w != nil {
		t.Fatalf("nil file = (%v, %v), want (nil, nil)", w, err)
	}
	if w, err := OpenMmapReadWindow(f, 0); err != nil || w != nil {
		t.Fatalf("zero length = (%v, %v), want (nil, nil)", w, err)
	}
	if w, err := OpenMmapReadWindow(f, uint64(len(payload))+1); err != nil || w != nil {
		t.Fatalf("past EOF = (%v, %v), want (nil, nil)", w, err)
	}

	w, err := OpenMmapReadWindow(f, uint64(len(payload)))
	if err != nil {
		t.Fatalf("OpenMmapReadWindow: %v", err)
	}
	if w == nil {
		t.Fatal("expected non-nil MmapReadWindow on supported OS")
	}
	if got := w.FileEnd(); got != uint64(len(payload)) {
		t.Fatalf("FileEnd = %d, want %d", got, len(payload))
	}

	// Valid slices are exact and capacity-clipped.
	s, ok := w.Slice(16, 32)
	if !ok {
		t.Fatal("expected valid Slice")
	}
	if !bytes.Equal(s, payload[16:48]) || cap(s) != len(s) {
		t.Fatalf("Slice mismatch or unclipped: len=%d cap=%d", len(s), cap(s))
	}
	if full, ok := w.Slice(0, uint32(len(payload))); !ok || !bytes.Equal(full, payload) {
		t.Fatalf("full Slice failed: ok=%v len=%d", ok, len(full))
	}

	// Out-of-bounds and wraparound rejections.
	if _, ok := w.Slice(0, 0); ok {
		t.Fatal("zero length slice must fail")
	}
	if _, ok := w.Slice(uint64(len(payload)), 1); ok {
		t.Fatal("offset at FileEnd must fail")
	}
	if _, ok := w.Slice(uint64(len(payload))-4, 8); ok {
		t.Fatal("range past FileEnd must fail")
	}
	if _, ok := w.Slice(math.MaxUint64, 1); ok {
		t.Fatal("overflow offset must fail")
	}

	// Retain keeps window alive after base Release.
	r := w.Retain()
	if r != w {
		t.Fatal("Retain returned unexpected pointer")
	}
	w.Release()
	if s2, ok := r.Slice(0, 8); !ok || !bytes.Equal(s2, payload[:8]) {
		t.Fatalf("retained Slice failed after base release: ok=%v", ok)
	}

	// Concurrent Retain/Release under -race.
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 64 {
				c := r.Retain()
				if c == nil {
					t.Error("unexpected nil Retain while live")
					return
				}
				if got, ok := c.Slice(64, 16); !ok || !bytes.Equal(got, payload[64:80]) {
					t.Error("concurrent Slice mismatch")
				}
				c.Release()
			}
		}()
	}
	wg.Wait()

	// Final Release unmaps and invalidates the window.
	r.Release()
	if w.FileEnd() != 0 {
		t.Fatalf("FileEnd after final Release = %d, want 0", w.FileEnd())
	}
	if w.Retain() != nil {
		t.Fatal("Retain after final Release must return nil")
	}
	if _, ok := w.Slice(0, 8); ok {
		t.Fatal("Slice after final Release must fail")
	}
	var nilWin *MmapReadWindow
	nilWin.Release()
	if nilWin.Retain() != nil || nilWin.FileEnd() != 0 {
		t.Fatal("nil window methods must be safe no-ops")
	}
	if _, ok := nilWin.Slice(0, 8); ok {
		t.Fatal("nil window Slice must fail")
	}
}
