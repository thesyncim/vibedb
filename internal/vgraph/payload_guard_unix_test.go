//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package vgraph

import (
	"errors"
	"os"
	"sync/atomic"
	"testing"

	"golang.org/x/sys/unix"
)

// TestMmapProtNoneGuardPagesV2Payloads brackets a PROT_READ FormatVersion2
// payload-bearing image with PROT_NONE leading and trailing guard pages and
// proves:
//  1. Every payload mmap slice and returned payload view carries strict 3-index
//     cap == len bounds (appending never writes into PROT_READ memory).
//  2. All payload reads, copies, and iterations succeed without touching either
//     guard page.
//  3. A simulated PROT_NONE fault (via debug.SetPanicOnFault) or callback panic
//     inside a pinned payload read NEVER leaks a Reader or DeltaOverlay pin.
func TestMmapProtNoneGuardPagesV2Payloads(t *testing.T) {
	raw, _ := buildPayloadFixture(t)
	pageSize := os.Getpagesize()
	if len(raw)%pageSize != 0 {
		t.Fatalf("sealed length %d is not a multiple of OS page size %d", len(raw), pageSize)
	}

	totalLen := len(raw) + 2*pageSize
	mem, err := unix.Mmap(-1, 0, totalLen, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANON)
	if err != nil {
		t.Fatalf("anonymous mmap: %v", err)
	}
	defer func() {
		_ = unix.Munmap(mem)
	}()

	copy(mem[pageSize:pageSize+len(raw)], raw)
	if err := unix.Mprotect(mem[:pageSize], unix.PROT_NONE); err != nil {
		t.Fatalf("mprotect leading guard: %v", err)
	}
	if err := unix.Mprotect(mem[pageSize:pageSize+len(raw)], unix.PROT_READ); err != nil {
		t.Fatalf("mprotect read-only body: %v", err)
	}
	if err := unix.Mprotect(mem[pageSize+len(raw):], unix.PROT_NONE); err != nil {
		t.Fatalf("mprotect trailing guard: %v", err)
	}

	var unmapCalls atomic.Int32
	roBody := mem[pageSize : pageSize+len(raw) : pageSize+len(raw)]
	r, err := openMappedForTest(roBody, func() error {
		unmapCalls.Add(1)
		return nil
	})
	if err != nil {
		t.Fatalf("openMappedForTest v2: %v", err)
	}

	assertCapEqLen := func(name string, l, c int) {
		t.Helper()
		if l != c {
			t.Fatalf("slice %s has cap=%d != len=%d", name, c, l)
		}
	}
	assertCapEqLen("outPayloadRank", len(r.outPayloadRank), cap(r.outPayloadRank))
	assertCapEqLen("inPayloadRank", len(r.inPayloadRank), cap(r.inPayloadRank))
	assertCapEqLen("payloadOffsets", len(r.payloadOffsets), cap(r.payloadOffsets))
	assertCapEqLen("inPayloadMap", len(r.inPayloadMap), cap(r.inPayloadMap))
	assertCapEqLen("payloadBlob", len(r.payloadBlob), cap(r.payloadBlob))

	if err := r.VerifyFullSHA256(); err != nil {
		t.Fatalf("VerifyFullSHA256 under guard pages: %v", err)
	}

	// Exercise all edge indices and append safety on returned 3-index views.
	var cbuf [MaxEdgePayloadWidth]byte
	if !r.Pin() {
		t.Fatal("r.Pin failed")
	}
	for idx := uint64(0); idx < r.EdgeCount(); idx++ {
		if p, ok := r.RawOutEdgePayload(idx); ok {
			assertCapEqLen("RawOutEdgePayload", len(p), cap(p))
			_ = append(p, 0xff)
			if !r.OutEdgePayloadCopy(idx, cbuf[:]) {
				r.Unpin()
				t.Fatalf("OutEdgePayloadCopy(%d) failed", idx)
			}
		}
		if p, ok := r.RawInEdgePayload(idx); ok {
			assertCapEqLen("RawInEdgePayload", len(p), cap(p))
			_ = append(p, 0xff)
			if !r.InEdgePayloadCopy(idx, cbuf[:]) {
				r.Unpin()
				t.Fatalf("InEdgePayloadCopy(%d) failed", idx)
			}
		}
	}
	r.Unpin()
	for id := uint32(0); id < r.NodeCount(); id++ {
		r.ForEachOutWithPayload(id, AllEdgeTypesMask(), UnknownDay, func(e CSREdge, p []byte) bool {
			if p != nil {
				assertCapEqLen("ForEachOutWithPayload", len(p), cap(p))
				_ = append(p, 0xaa)
			}
			return true
		})
		r.ForEachInWithPayload(id, AllEdgeTypesMask(), UnknownDay, func(e CSREdge, p []byte) bool {
			if p != nil {
				assertCapEqLen("ForEachInWithPayload", len(p), cap(p))
				_ = append(p, 0xbb)
			}
			return true
		})
	}

	// Prove a genuine PROT_NONE fault during a pinned ForEachOutWithPayload
	// executes defer Unpin() cleanly so zero pins leak.
	memBase, memEnd := sliceAddrRange(mem)
	var sink byte
	faultErr := withFaultGuard(memBase, memEnd, func() error {
		r.ForEachOutWithPayload(0, AllEdgeTypesMask(), UnknownDay, func(_ CSREdge, _ []byte) bool {
			sink = mem[0] // trigger PROT_NONE fault while Reader pin is active
			return true
		})
		return nil
	})
	if !errors.Is(faultErr, ErrFault) {
		t.Fatalf("expected ErrFault from guard page touch inside ForEachOutWithPayload, got %v (sink=%d)", faultErr, sink)
	}
	if pins := r.pinState.Load(); pins != 0 {
		t.Fatalf("Reader pin leaked after fault: pinState=%d", pins)
	}

	// Same non-leak verification on DeltaOverlay over guard-paged Reader.
	db, err := NewDeltaBuilder(r, 43)
	if err != nil {
		t.Fatalf("NewDeltaBuilder: %v", err)
	}
	if err := db.AddEdgeWithPayload(0, CSREdge{Target: 1, Span: InvalidSpanID, Type: 1}, []byte{0x42}); err != nil {
		t.Fatal(err)
	}
	ov, err := db.Build()
	if err != nil {
		t.Fatal(err)
	}
	faultErr = withFaultGuard(memBase, memEnd, func() error {
		ov.ForEachOutWithPayload(0, AllEdgeTypesMask(), UnknownDay, func(_ CSREdge, _ []byte) bool {
			sink = mem[pageSize+len(raw)] // trigger trailing PROT_NONE fault while overlay pin is active
			return true
		})
		return nil
	})
	if !errors.Is(faultErr, ErrFault) {
		t.Fatalf("expected ErrFault from guard page touch inside DeltaOverlay.ForEachOutWithPayload, got %v (sink=%d)", faultErr, sink)
	}
	if pins := ov.pinState.Load(); pins != 0 {
		t.Fatalf("DeltaOverlay pin leaked after fault: pinState=%d", pins)
	}

	// Closing overlay and reader must immediately invoke unmap exactly once (0 leaked pins).
	if err := ov.Close(); err != nil {
		t.Fatalf("ov.Close: %v", err)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("r.Close: %v", err)
	}
	if got := unmapCalls.Load(); got != 1 {
		t.Fatalf("unmapCalls=%d after Close, want 1 (leaked pin prevented release)", got)
	}
}
