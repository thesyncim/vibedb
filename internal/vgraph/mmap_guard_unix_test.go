//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package vgraph

import (
	"errors"
	"os"
	"testing"

	"golang.org/x/sys/unix"
)

// TestMmapProtNoneGuardPages brackets a PROT_READ-only VGRAPH01 mapping with
// PROT_NONE guard pages immediately before and after the image and proves:
//  1. Guard pages are genuinely armed (faulting into them yields ErrFault via
//     debug.SetPanicOnFault).
//  2. Every mmap-backed slice carries strict 3-index cap == len bounds.
//  3. Every read, traversal, PPR, and boundary access executes without reading
//     past either boundary or writing into PROT_READ memory (zero SIGBUS).
func TestMmapProtNoneGuardPages(t *testing.T) {
	raw := buildCanonicalFixture(t)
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

	// Copy valid VGRAPH01 image into the middle pages, then lock permissions:
	// [0, pageSize)           -> PROT_NONE (leading guard page)
	// [pageSize, pageSize+N)  -> PROT_READ (read-only VGRAPH01 image)
	// [pageSize+N, totalLen)  -> PROT_NONE (trailing guard page)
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

	// Prove guard pages are truly armed via address-scoped debug.SetPanicOnFault.
	memBase, memEnd := sliceAddrRange(mem)
	var sink byte
	if err := withFaultGuard(memBase, memEnd, func() error {
		sink = mem[0]
		return nil
	}); !errors.Is(err, ErrFault) {
		t.Fatalf("leading PROT_NONE guard did not fault (err=%v, sink=%d)", err, sink)
	}
	if err := withFaultGuard(memBase, memEnd, func() error {
		sink = mem[pageSize+len(raw)]
		return nil
	}); !errors.Is(err, ErrFault) {
		t.Fatalf("trailing PROT_NONE guard did not fault (err=%v, sink=%d)", err, sink)
	}

	// Prove faults OUTSIDE [baseAddr, endAddr) (e.g. nil deref or guard page outside
	// body range) are re-panicked and never swallowed as ErrFault.
	roBody := mem[pageSize : pageSize+len(raw) : pageSize+len(raw)]
	bodyBase, bodyEnd := sliceAddrRange(roBody)
	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected nil-pointer dereference to re-panic instead of returning ErrFault")
			}
		}()
		var p *int
		_ = withFaultGuard(bodyBase, bodyEnd, func() error {
			*p = 1
			return nil
		})
	}()
	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected fault outside [bodyBase, bodyEnd) to re-panic")
			}
		}()
		_ = withFaultGuard(bodyBase, bodyEnd, func() error {
			sink = mem[0]
			return nil
		})
	}()

	r, err := openMappedForTest(roBody, nil)
	if err != nil {
		t.Fatalf("openMappedForTest: %v", err)
	}
	defer r.Close()

	// Assert strict 3-index cap == len on EVERY mmap-backed slice.
	assertCapEqLen := func(name string, l, c int) {
		t.Helper()
		if l != c {
			t.Fatalf("slice %s has cap=%d != len=%d", name, c, l)
		}
	}
	assertCapEqLen("raw", len(r.raw), cap(r.raw))
	assertCapEqLen("hashTable", len(r.hashTable), cap(r.hashTable))
	assertCapEqLen("kinds", len(r.kinds), cap(r.kinds))
	assertCapEqLen("scopeMasks", len(r.scopeMasks), cap(r.scopeMasks))
	assertCapEqLen("fromDays", len(r.fromDays), cap(r.fromDays))
	assertCapEqLen("toDays", len(r.toDays), cap(r.toDays))
	assertCapEqLen("flags", len(r.flags), cap(r.flags))
	assertCapEqLen("keyHashes", len(r.keyHashes), cap(r.keyHashes))
	assertCapEqLen("treeLinks", len(r.treeLinks), cap(r.treeLinks))
	assertCapEqLen("outOffsets", len(r.outOffsets), cap(r.outOffsets))
	assertCapEqLen("outEdges", len(r.outEdges), cap(r.outEdges))
	assertCapEqLen("inOffsets", len(r.inOffsets), cap(r.inOffsets))
	assertCapEqLen("inEdges", len(r.inEdges), cap(r.inEdges))
	assertCapEqLen("spans", len(r.spans), cap(r.spans))
	assertCapEqLen("hyperOffsets", len(r.hyperOffsets), cap(r.hyperOffsets))
	assertCapEqLen("hyperTuples", len(r.hyperTuples), cap(r.hyperTuples))
	assertCapEqLen("docSpans", len(r.docSpans), cap(r.docSpans))
	assertCapEqLen("coldOffsets", len(r.coldOffsets), cap(r.coldOffsets))
	assertCapEqLen("coldBlob", len(r.coldBlob), cap(r.coldBlob))

	// Exercise all reads, boundary lookups, and append safety against PROT_READ mmap.
	if err := r.VerifyFullSHA256(); err != nil {
		t.Fatalf("VerifyFullSHA256 under guard pages: %v", err)
	}
	n := r.NodeCount()
	for id := uint32(0); id < n; id++ {
		m, ok := r.NodeMeta(id)
		if !ok {
			t.Fatalf("NodeMeta(%d) missing", id)
		}
		if m.KeyHash != 0 {
			got, ok := r.LookupByHash(m.KeyHash)
			if !ok || got != id {
				t.Fatalf("LookupByHash(%x) = (%d, %v), want (%d, true)", m.KeyHash, got, ok, id)
			}
		}
		rawOut := r.RawOutEdges(id)
		assertCapEqLen("RawOutEdges", len(rawOut), cap(rawOut))
		// Appending to a 3-index mmap slice must allocate a heap slice, never SIGBUS.
		_ = append(rawOut, CSREdge{Target: 0})

		rawIn := r.RawInEdges(id)
		assertCapEqLen("RawInEdges", len(rawIn), cap(rawIn))
		_ = append(rawIn, CSREdge{Target: 0})

		rawH := r.RawHypers(id)
		assertCapEqLen("RawHypers", len(rawH), cap(rawH))
		_ = append(rawH, HyperTuple{})

		if cold, ok := r.RawColdRecord(id); ok {
			assertCapEqLen("RawColdRecord", len(cold), cap(cold))
			_ = append(cold, 0xaa)
		}
		if coldCopy, ok := r.ColdRecord(id); ok {
			if len(coldCopy) == 0 {
				t.Fatalf("ColdRecord(%d) returned empty with ok=true", id)
			}
		}
		if coldBuf, ok := r.ColdRecordInto(id, make([]byte, 0, 64)); ok && len(coldBuf) == 0 {
			t.Fatalf("ColdRecordInto(%d) returned empty with ok=true", id)
		}
		_ = r.OutEdgesInto(id, EdgeFilter{}, nil)
		_ = r.InEdgesInto(id, EdgeFilter{}, nil)
		_ = r.HyperByContextInto(id, HyperFilter{}, nil)
		_ = r.DocSpansInto(id, nil)
		_ = r.DocOrdsInto(id, nil)
		_ = r.SubtreeContains(0, id)
	}

	// Out-of-bounds / sentinel probes must stay safely in bounds.
	for _, bad := range []uint32{n, n + 1, InvalidNodeID} {
		if _, ok := r.NodeMeta(bad); ok {
			t.Fatalf("NodeMeta(%d) unexpectedly succeeded", bad)
		}
		if len(r.OutEdgesInto(bad, EdgeFilter{}, nil)) != 0 {
			t.Fatalf("OutEdgesInto(%d) non-empty", bad)
		}
		if len(r.InEdgesInto(bad, EdgeFilter{}, nil)) != 0 {
			t.Fatalf("InEdgesInto(%d) non-empty", bad)
		}
		if len(r.HyperByContextInto(bad, HyperFilter{}, nil)) != 0 {
			t.Fatalf("HyperByContextInto(%d) non-empty", bad)
		}
	}
	if _, ok := r.Span(r.SpanCount()); ok {
		t.Fatal("out-of-bounds Span succeeded")
	}

	// Exercise all traversals over the guard-page-bracketed mapping.
	var is IntersectScratch
	gotInter := r.SubtreeUnionIntersectInto(3, 0, EdgeFilter{}, &is, nil)
	if len(gotInter) != 2 || gotInter[0] != 1 || gotInter[1] != 4 {
		t.Fatalf("SubtreeUnionIntersectInto under guard pages = %v, want [1 4]", gotInter)
	}
	var ps PPRScratch
	gotPPR := r.PPRInto([]uint32{3}, PPRConfig{TopK: 5}, &ps, nil)
	if len(gotPPR) == 0 {
		t.Fatal("PPRInto under guard pages returned empty")
	}
	var ts TraverseScratch
	gotTrav := r.TraverseTypedInto([]uint32{3}, 3, DirBoth, EdgeFilter{}, &ts, nil)
	if len(gotTrav) == 0 {
		t.Fatal("TraverseTypedInto under guard pages returned empty")
	}
	if path, _, ok := r.ShortestPathInto(3, 2, DirOut, EdgeFilter{}, nil, nil, nil); !ok || len(path) != 3 {
		t.Fatalf("ShortestPathInto(3->2) = (%v, %v), want len 3", path, ok)
	}
	if _, offsets := r.StronglyConnectedComponentsInto(EdgeFilter{}, nil, nil, nil); len(offsets)-1 != int(n) {
		t.Fatalf("SCC count = %d, want %d", len(offsets)-1, n)
	}
}
