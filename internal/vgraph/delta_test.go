package vgraph

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
)

func TestTombstonesCoWChunkSharing(t *testing.T) {
	t0 := &Tombstones{}
	// Populate ordinals across 3 separate 4096-bit chunks: chunk 0, chunk 1, chunk 2.
	if !t0.Set(5) || !t0.Set(4096+7) || !t0.Set(8192+9) {
		t.Fatal("initial Set failed")
	}
	if t0.Set(5) {
		t.Fatal("duplicate Set unexpectedly returned true")
	}
	if t0.Count() != 3 {
		t.Fatalf("t0.Count = %d, want 3", t0.Count())
	}

	// Derive t1 and mutate ONLY chunk 1. Chunks 0 and 2 must remain pointer-shared!
	t1 := t0.Derive()
	if shared := t1.sharedChunkCount(t0); shared != 3 {
		t.Fatalf("derived before mutation shared chunks = %d, want 3", shared)
	}
	if !t1.Set(4096 + 100) {
		t.Fatal("t1.Set failed")
	}
	if shared := t1.sharedChunkCount(t0); shared != 2 {
		t.Fatalf("derived after 1-chunk mutation shared chunks = %d, want 2", shared)
	}
	// Parent t0 must remain completely untouched.
	if t0.Has(4096+100) || t0.Count() != 3 {
		t.Fatal("mutating derived Tombstones corrupted parent")
	}
	if !t1.Has(5) || !t1.Has(4096+7) || !t1.Has(4096+100) || !t1.Has(8192+9) || t1.Count() != 4 {
		t.Fatal("t1 membership mismatch")
	}
}

func TestDeltaOverlayBaseVerificationMutationsAndParity(t *testing.T) {
	raw := buildCanonicalFixture(t)
	base, err := OpenBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()

	// BaseContentSHA256 mismatch must fail cleanly.
	badSHA := base.BaseContentSHA256()
	badSHA[0] ^= 0xff
	if _, err := NewDeltaBuilderWithExpectedBase(base, badSHA, 8); !errors.Is(err, ErrBaseMismatch) {
		t.Fatalf("mismatched base SHA err = %v, want ErrBaseMismatch", err)
	}

	db, err := NewDeltaBuilderWithExpectedBase(base, base.BaseContentSHA256(), 8)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Tombstone edge 3 -> 1 (outPos at base.OutEdgeRange(3) start).
	out3Start, _, ok := base.OutEdgeRange(3)
	if !ok {
		t.Fatal("missing out range for node 3")
	}
	if err := db.TombstoneBaseEdge(3, out3Start); err != nil {
		t.Fatalf("TombstoneBaseEdge: %v", err)
	}

	// 2. Add a new provenance span + new node 7 + new edge 7 -> 2 + new edge 3 -> 7.
	sp2, err := db.AddSpan(ProvenanceSpan{DocOrd: 55, StartByte: 8, EndByte: 32, Flags: 4})
	if err != nil || sp2 != 2 {
		t.Fatalf("AddSpan = (%d, %v), want (2, nil)", sp2, err)
	}
	newHash := HashKey(base.HashSeed(), []byte("node:overlay-7"))
	n7, err := db.AddNode(NodeMeta{
		KeyHash:   newHash,
		Kind:      9,
		ScopeMask: 0xff,
		FromDay:   -1461,
		ToDay:     UnknownDay,
		Flags:     0x77,
	})
	if err != nil || n7 != 7 {
		t.Fatalf("AddNode = (%d, %v), want (7, nil)", n7, err)
	}
	if err := db.AddEdge(3, CSREdge{Target: n7, Span: sp2, FromDay: -1461, Type: 2, Conf: 210}); err != nil {
		t.Fatal(err)
	}
	if err := db.AddEdge(n7, CSREdge{Target: 2, Span: sp2, FromDay: -1461, Type: 2, Conf: 210}); err != nil {
		t.Fatal(err)
	}

	// 3. Amend node 4 metadata, update its KeyHash (old hash must stop resolving!),
	//    attach non-contiguous multi-span DocSpans, and override ColdRecord.
	oldMeta4, _ := base.NodeMeta(4)
	newHash4 := HashKey(base.HashSeed(), []byte("node:entity-y-amended"))
	amended4 := oldMeta4
	amended4.KeyHash = newHash4
	amended4.FromDay = -29900
	amended4.Kind = 42
	if err := db.AmendNode(4, amended4); err != nil {
		t.Fatal(err)
	}
	if err := db.AppendDocSpan(4, DocSpanRange{Start: 0, Count: 2, Source: DocSpanSourceBaseTable}); err != nil {
		t.Fatal(err)
	}
	if err := db.AppendDocOrds(4, []uint32{9001, 9002, 9003}); err != nil {
		t.Fatal(err)
	}
	if err := db.SetColdRecord(4, []byte("amended-cold-4")); err != nil {
		t.Fatal(err)
	}

	// 4. Add a new contextual hyperedge on context 0.
	if err := db.AddHyper(HyperTuple{
		Context: 0, Subject: n7, Object: 2, Span: sp2,
		FromDay: -1461, Type: 11, Role: 3,
	}); err != nil {
		t.Fatal(err)
	}

	// Node 5 and Node 6 were NEVER touched -> hasDelta must remain false!
	d1, err := db.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer d1.Close()

	if err := d1.ValidateBase(base); err != nil {
		t.Fatalf("ValidateBase(base): %v", err)
	}
	// Construct a different sealed base and verify ValidateBase rejects it.
	otherRaw, err := NewBuilder(99).SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	otherBase, err := OpenBytes(otherRaw)
	if err != nil {
		t.Fatal(err)
	}
	defer otherBase.Close()
	if err := d1.ValidateBase(otherBase); !errors.Is(err, ErrBaseMismatch) {
		t.Fatalf("ValidateBase(other) err = %v, want ErrBaseMismatch", err)
	}

	// Verify hasDelta bitset gate.
	if d1.NodeHasDelta(5) || d1.NodeHasDelta(6) {
		t.Fatal("unmodified nodes 5/6 unexpectedly have hasDelta bit set")
	}
	for _, mutated := range []uint32{0, 1, 2, 3, 4, 7} {
		if !d1.NodeHasDelta(mutated) {
			t.Fatalf("mutated node %d missing hasDelta bit", mutated)
		}
	}

	// Verify live counts: base had 6 edges, -1 tombstoned, +2 added = 7.
	if d1.NodeCount() != 8 || d1.EdgeCount() != 7 || d1.OutTombstoneCount() != 1 || d1.InTombstoneCount() != 1 {
		t.Fatalf("counts = (nodes=%d edges=%d outTomb=%d inTomb=%d), want (8,7,1,1)",
			d1.NodeCount(), d1.EdgeCount(), d1.OutTombstoneCount(), d1.InTombstoneCount())
	}

	// Verify hash-index delta: old hash of node 4 tombstoned, new hashes resolve, untouched base hashes resolve.
	if id, ok := d1.LookupByHash(oldMeta4.KeyHash); ok || id != InvalidNodeID {
		t.Fatalf("old hash of amended node 4 still resolved to (%d, %v)", id, ok)
	}
	if id, ok := d1.LookupByHash(newHash4); !ok || id != 4 {
		t.Fatalf("new hash of amended node 4 = (%d, %v), want (4, true)", id, ok)
	}
	if id, ok := d1.LookupByHash(newHash); !ok || id != 7 {
		t.Fatalf("new node 7 hash = (%d, %v), want (7, true)", id, ok)
	}
	m0, _ := base.NodeMeta(0)
	if id, ok := d1.LookupByHash(m0.KeyHash); !ok || id != 0 {
		t.Fatalf("untouched base hash 0 = (%d, %v), want (0, true)", id, ok)
	}

	// Verify OutEdgesInto / InEdgesInto reflect tombstoned 3->1 and added 3->7, 7->2.
	out3 := d1.OutEdgesInto(3, EdgeFilter{}, nil)
	if len(out3) != 2 || out3[0].Target != 4 || out3[1].Target != 7 {
		t.Fatalf("d1.OutEdgesInto(3) = %+v, want targets [4, 7]", out3)
	}
	in1 := d1.InEdgesInto(1, EdgeFilter{}, nil)
	if len(in1) != 1 || in1[0].Target != 0 {
		t.Fatalf("d1.InEdgesInto(1) = %+v, want only source 0 (3->1 tombstoned)", in1)
	}
	in2 := d1.InEdgesInto(2, EdgeFilter{}, nil)
	if len(in2) != 3 || in2[2].Target != 7 {
		t.Fatalf("d1.InEdgesInto(2) = %+v, want 3 incoming edges ending with source 7", in2)
	}

	// Verify non-contiguous multi-span DocSpans and DocOrds on amended node 4.
	spans4 := d1.DocSpansInto(4, nil)
	wantSpans4 := []DocSpanRange{
		{Start: 0, Count: 2, Source: DocSpanSourceBaseTable},
		{Start: 0, Count: 3, Source: DocSpanSourceOverlayTable},
	}
	if !slices.Equal(spans4, wantSpans4) {
		t.Fatalf("DocSpansInto(4) = %+v, want %+v", spans4, wantSpans4)
	}
	ords4 := d1.DocOrdsInto(4, nil)
	if !slices.Equal(ords4, []uint32{100, 101, 9001, 9002, 9003}) {
		t.Fatalf("DocOrdsInto(4) = %v, want [100 101 9001 9002 9003]", ords4)
	}

	// Verify ColdRecord override and untouched base ColdRecord.
	if c4, ok := d1.ColdRecord(4); !ok || string(c4) != "amended-cold-4" || cap(c4) != len(c4) {
		t.Fatalf("ColdRecord(4) = (%q, %v, cap=%d)", c4, ok, cap(c4))
	}
	if c0, ok := d1.ColdRecord(0); !ok || string(c0) != "cold-root-payload" {
		t.Fatalf("ColdRecord(0) = (%q, %v)", c0, ok)
	}

	// Verify HyperByContextInto merges base + overlay hypers.
	hypers0 := d1.HyperByContextInto(0, HyperFilter{}, nil)
	if len(hypers0) != 3 || hypers0[2].Subject != 7 {
		t.Fatalf("d1.HyperByContextInto(0) = %+v", hypers0)
	}

	// Verify SubtreeUnionIntersectInto on DeltaOverlay:
	// Node 3 is now connected to 4 (which refs 2 in [0,2]) and 7 (which refs 2 in [0,2]);
	// 3->1 was tombstoned so 1 is NO LONGER in the result!
	var is IntersectScratch
	inter := d1.SubtreeUnionIntersectInto(3, 0, EdgeFilter{}, &is, nil)
	if !slices.Equal(inter, []uint32{4, 7}) {
		t.Fatalf("d1.SubtreeUnionIntersectInto(3, 0) = %v, want [4 7]", inter)
	}

	// Verify PPRInto on DeltaOverlay conserves exact fixed-point mass.
	var ps PPRScratch
	pprScores := d1.PPRInto([]uint32{3}, PPRConfig{TopK: 8}, &ps, nil)
	if ps.LastStats().MassP+ps.LastStats().MassR != PPRScale || len(pprScores) == 0 {
		t.Fatalf("d1.PPRInto stats=%+v scores=%+v", ps.LastStats(), pprScores)
	}

	// Derive generation 9 from d1 (CoW derivation) and verify d1 stays immutable!
	db2, err := DeriveDeltaBuilder(d1, 9)
	if err != nil {
		t.Fatal(err)
	}
	okRemoved, err := db2.TombstoneBaseEdgeMatching(0, CSREdge{Target: 1, Span: 0, FromDay: -30000, Type: 1, Conf: 250, Cond: 1})
	if err != nil || !okRemoved {
		t.Fatalf("TombstoneBaseEdgeMatching = (%v, %v)", okRemoved, err)
	}
	d2, err := db2.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer d2.Close()

	// d1 must still see 0->1 while d2 must not!
	if len(d1.OutEdgesInto(0, EdgeFilter{}, nil)) != 2 {
		t.Fatal("deriving d2 mutated immutable parent d1")
	}
	if len(d2.OutEdgesInto(0, EdgeFilter{}, nil)) != 1 {
		t.Fatalf("d2.OutEdgesInto(0) len=%d, want 1", len(d2.OutEdgesInto(0, EdgeFilter{}, nil)))
	}

	// Concurrent reads across d1 and d2 sharing base (race test).
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var eBuf []CSREdge
			var isLocal IntersectScratch
			var psLocal PPRScratch
			for range 50 {
				eBuf = d1.OutEdgesInto(3, EdgeFilter{}, eBuf[:0])
				eBuf = d2.OutEdgesInto(0, EdgeFilter{}, eBuf[:0])
				_ = d1.SubtreeUnionIntersectInto(3, 0, EdgeFilter{}, &isLocal, nil)
				_ = d2.PPRInto([]uint32{3}, PPRConfig{TopK: 4}, &psLocal, nil)
			}
		}()
	}
	wg.Wait()
}

// TestDocSpanUnambiguousSourceRegressions verifies P0-4 Case A and Case B:
//   - Case A: base without SecDocSpans + node A with delta bit + node B calling
//     AppendDocOrds must keep node A's implicit [Start, Start+Count) distinct
//     from node B's overlay table!
//   - Case B: out-of-bounds / straddling / incompatible-source DocSpanRange is
//     rejected cleanly with ErrInvalidTree.
func TestDocSpanUnambiguousSourceRegressions(t *testing.T) {
	t.Run("CaseA_ImplicitBaseAndOverlayTableNoCollision", func(t *testing.T) {
		b := NewBuilder(1)
		// Base has NO SecDocSpans table. Node 0 owns implicit [0, 3), node 1 owns none.
		_, err := b.AddNode(NodeMeta{Tree: TreeLink{Parent: InvalidNodeID, SubtreeEnd: 1, DocSpanStart: 0, DocSpanCount: 3}})
		if err != nil {
			t.Fatal(err)
		}
		_, err = b.AddNode(NodeMeta{Tree: TreeLink{Parent: 0, SubtreeEnd: 1}})
		if err != nil {
			t.Fatal(err)
		}
		raw, err := b.SealBytes()
		if err != nil {
			t.Fatal(err)
		}
		base, err := OpenBytes(raw)
		if err != nil {
			t.Fatal(err)
		}
		defer base.Close()

		db, err := NewDeltaBuilder(base, 2)
		if err != nil {
			t.Fatal(err)
		}
		// Give node 0 a delta bit via metadata amendment, and attach AppendDocOrds to node 1.
		m0, _ := base.NodeMeta(0)
		m0.Kind = 99
		if err := db.AmendNode(0, m0); err != nil {
			t.Fatal(err)
		}
		if err := db.AppendDocOrds(1, []uint32{9001, 9002, 9003}); err != nil {
			t.Fatal(err)
		}
		ov, err := db.Build()
		if err != nil {
			t.Fatal(err)
		}
		defer ov.Close()

		// Node 0 MUST expand its implicit [0, 3) -> [0, 1, 2], NOT node 1's [9001, 9002, 9003]!
		if got0 := ov.DocOrdsInto(0, nil); !slices.Equal(got0, []uint32{0, 1, 2}) {
			t.Fatalf("node 0 DocOrdsInto = %v, want [0 1 2]", got0)
		}
		if got1 := ov.DocOrdsInto(1, nil); !slices.Equal(got1, []uint32{9001, 9002, 9003}) {
			t.Fatalf("node 1 DocOrdsInto = %v, want [9001 9002 9003]", got1)
		}
	})

	t.Run("CaseB_OutOfBoundsAndStraddlingRangesRejected", func(t *testing.T) {
		raw := buildCanonicalFixture(t) // base has 3 entries in SecDocSpans [100, 101, 102]
		base, err := OpenBytes(raw)
		if err != nil {
			t.Fatal(err)
		}
		defer base.Close()

		db, err := NewDeltaBuilder(base, 8)
		if err != nil {
			t.Fatal(err)
		}
		// Out-of-bounds base table span.
		if err := db.AppendDocSpan(0, DocSpanRange{Start: 2, Count: 5, Source: DocSpanSourceBaseTable}); !errors.Is(err, ErrInvalidTree) {
			t.Fatalf("OOB base-table span err = %v, want ErrInvalidTree", err)
		}
		// Out-of-bounds overlay table span (table currently empty).
		if err := db.AppendDocSpan(0, DocSpanRange{Start: 0, Count: 2, Source: DocSpanSourceOverlayTable}); !errors.Is(err, ErrInvalidTree) {
			t.Fatalf("OOB overlay-table span err = %v, want ErrInvalidTree", err)
		}
		// Mixing implicit source with table-backed base is rejected.
		if err := db.AppendDocSpan(0, DocSpanRange{Start: 500, Count: 2, Source: DocSpanSourceImplicit}); !errors.Is(err, ErrInvalidTree) {
			t.Fatalf("implicit span on table-backed base err = %v, want ErrInvalidTree", err)
		}
		// Unknown source enum rejected.
		if err := db.AppendDocSpan(0, DocSpanRange{Start: 0, Count: 1, Source: DocSpanSource(99)}); !errors.Is(err, ErrInvalidTree) {
			t.Fatalf("unknown source err = %v, want ErrInvalidTree", err)
		}
	})
}

func TestDeltaForgedHeaderSHARejectedAndOverlayTreeValidated(t *testing.T) {
	// P1-4: Forged BaseContentSHA256 in header with valid recomputed HeaderCRC32C
	// must be caught when binding a DeltaOverlay!
	raw := buildCanonicalFixture(t)
	forged := append([]byte(nil), raw...)
	forged[headerBaseSHAOff] ^= 0xff
	hdrCRC := crc32.Checksum(forged[:headerCRC32COff], crc32cTable)
	binary.LittleEndian.PutUint32(forged[headerCRC32COff:HeaderSize], hdrCRC)

	rForged, err := OpenBytes(forged)
	if err != nil {
		t.Fatalf("fast OpenBytes expected to pass CRCs on forged SHA: %v", err)
	}
	defer rForged.Close()

	if _, err := NewDeltaBuilderWithExpectedBase(rForged, rForged.BaseContentSHA256(), 2); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("NewDeltaBuilderWithExpectedBase on forged SHA err = %v, want ErrChecksumMismatch", err)
	}

	// P1-6: Invalid overlay TreeLink on added node must be rejected at Build().
	base, err := OpenBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()

	db, err := NewDeltaBuilder(base, 8)
	if err != nil {
		t.Fatal(err)
	}
	// Added node 7 claiming Parent=0 (a base node whose SubtreeEnd is 2 < 7!) violates pre-order.
	if _, err := db.AddNode(NodeMeta{Tree: TreeLink{Parent: 0, SubtreeEnd: 7}}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Build(); !errors.Is(err, ErrInvalidTree) {
		t.Fatalf("Build invalid overlay TreeLink err = %v, want ErrInvalidTree", err)
	}
}

func TestSiblingOverlaysPinBaseAcrossBaseClose(t *testing.T) {
	raw := buildCanonicalFixture(t)
	path := filepath.Join(t.TempDir(), "sibling_pin.vgraph")
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}

	base, err := OpenFile(path)
	if err != nil {
		t.Fatal(err)
	}
	db1, err := NewDeltaBuilder(base, 8)
	if err != nil {
		t.Fatal(err)
	}
	d1, err := db1.Build()
	if err != nil {
		t.Fatal(err)
	}
	db2, err := DeriveDeltaBuilder(d1, 9)
	if err != nil {
		t.Fatal(err)
	}
	d2, err := db2.Build()
	if err != nil {
		t.Fatal(err)
	}

	// Close base while BOTH sibling overlays are alive: mmap must remain pinned!
	if err := base.Close(); err != nil {
		t.Fatalf("base.Close: %v", err)
	}
	if !base.Closed() {
		t.Fatal("base.Closed() = false after Close")
	}

	// Both d1 and d2 must keep reading cleanly.
	if len(d1.OutEdgesInto(0, EdgeFilter{}, nil)) != 2 {
		t.Fatal("d1 failed to read pinned base after base.Close")
	}
	if len(d2.OutEdgesInto(0, EdgeFilter{}, nil)) != 2 {
		t.Fatal("d2 failed to read pinned base after base.Close")
	}

	// Close d1 -> d2 MUST STILL read cleanly because it holds its own independent pin!
	if err := d1.Close(); err != nil {
		t.Fatalf("d1.Close: %v", err)
	}
	if len(d2.OutEdgesInto(0, EdgeFilter{}, nil)) != 2 {
		t.Fatal("d2 failed to read pinned base after sibling d1.Close")
	}

	// Closing d2 drops the final pin on base and cleanly releases mmap.
	if err := d2.Close(); err != nil {
		t.Fatalf("d2.Close: %v", err)
	}
}

func TestPPRMetadataOnlyDeltaBitExactParity(t *testing.T) {
	// P1-11: Setting a metadata-only delta bit on nodes (no edge edits) must
	// produce 100% bit-identical PPR scores AND exact identical PPRStats!
	b := NewBuilder(1)
	for range 6 {
		if _, err := b.AddNode(NodeMeta{}); err != nil {
			t.Fatal(err)
		}
	}
	for _, ed := range [][2]uint32{{0, 1}, {0, 2}, {1, 2}, {1, 4}, {2, 0}, {2, 3}, {3, 5}, {5, 0}} {
		if err := b.AddEdge(ed[0], CSREdge{Target: ed[1], Span: InvalidSpanID, Type: 1}); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := b.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	base, err := OpenBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()

	db, err := NewDeltaBuilder(base, 2)
	if err != nil {
		t.Fatal(err)
	}
	// Amend metadata (Flags only) on nodes 0, 1, 2, 4 -> sets hasDelta without touching edges.
	for _, id := range []uint32{0, 1, 2, 4} {
		m, _ := base.NodeMeta(id)
		m.Flags ^= 0x100
		if err := db.AmendNode(id, m); err != nil {
			t.Fatal(err)
		}
	}
	ov, err := db.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer ov.Close()

	cfg := PPRConfig{Alpha: DefaultPPRAlpha, Epsilon: PPRScale / 100000, MaxPushes: 100000}
	var scBase, scOv PPRScratch
	gotBase := base.PPRInto([]uint32{0}, cfg, &scBase, nil)
	gotOv := ov.PPRInto([]uint32{0}, cfg, &scOv, nil)

	if !slices.Equal(gotBase, gotOv) {
		t.Fatalf("metadata-only delta drifted PPR scores:\nbase=%+v\nov  =%+v", gotBase, gotOv)
	}
	if scBase.LastStats() != scOv.LastStats() {
		t.Fatalf("metadata-only delta drifted PPRStats:\nbase=%+v\nov  =%+v", scBase.LastStats(), scOv.LastStats())
	}
}

// openMappedForTest opens an externally managed read-only memory mapping
// (used by Unix PROT_NONE guard-page tests).
func openMappedForTest(data []byte, unmap func() error) (*Reader, error) {
	if len(data) == 0 {
		return nil, ErrCorrupt
	}
	ro := data[:len(data):len(data)]
	return openRaw(ro, unmap, nil, true)
}

// TestChainedDerivationAfterBaseCloseUnmapsExactlyOnce verifies P1-1:
// base -> overlay1 -> base.Close() -> DeriveDeltaBuilder(overlay1) -> Build()
// -> overlay1.Close() -> concurrent reads on overlay2 -> overlay2.Close()
// succeeds cleanly under -race and unmaps base ONLY when overlay2 closes.
func TestChainedDerivationAfterBaseCloseUnmapsExactlyOnce(t *testing.T) {
	raw := buildCanonicalFixture(t)
	var unmapCalls atomic.Int32
	base, err := openMappedForTest(raw, func() error {
		unmapCalls.Add(1)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	// Abandoned builder must release its pin via Discard().
	abandoned, err := NewDeltaBuilder(base, 1)
	if err != nil {
		t.Fatal(err)
	}
	abandoned.Discard()
	abandoned.Discard() // idempotent
	if _, err := abandoned.Build(); !errors.Is(err, ErrAlreadySealed) {
		t.Fatalf("Build after Discard err = %v, want ErrAlreadySealed", err)
	}

	db1, err := NewDeltaBuilder(base, 8)
	if err != nil {
		t.Fatal(err)
	}
	out3Start, _, _ := base.OutEdgeRange(3)
	if err := db1.TombstoneBaseEdge(3, out3Start); err != nil {
		t.Fatal(err)
	}
	if err := db1.AddEdge(3, CSREdge{Target: 2, Span: InvalidSpanID, FromDay: -100, Type: 2, Conf: 200}); err != nil {
		t.Fatal(err)
	}
	ov1, err := db1.Build()
	if err != nil {
		t.Fatal(err)
	}

	// Close base while ov1 is live: unmap must NOT happen yet.
	if err := base.Close(); err != nil {
		t.Fatalf("base.Close: %v", err)
	}
	if unmapCalls.Load() != 0 {
		t.Fatalf("base unmapped early while ov1 holds pin (calls=%d)", unmapCalls.Load())
	}

	// Failed Build on a derived builder after base.Close() must release its pin too.
	badDB, err := DeriveDeltaBuilder(ov1, 9)
	if err != nil {
		t.Fatalf("DeriveDeltaBuilder after base.Close: %v", err)
	}
	if _, err := badDB.AddNode(NodeMeta{Tree: TreeLink{Parent: 0, SubtreeEnd: 7}}); err != nil {
		t.Fatal(err)
	}
	if _, err := badDB.Build(); !errors.Is(err, ErrInvalidTree) {
		t.Fatalf("expected ErrInvalidTree, got %v", err)
	}

	// Chained derivation AFTER base.Close().
	db2, err := DeriveDeltaBuilder(ov1, 10)
	if err != nil {
		t.Fatalf("DeriveDeltaBuilder(ov1) after base.Close: %v", err)
	}
	if err := db2.AddEdge(4, CSREdge{Target: 0, Span: InvalidSpanID, FromDay: 0, Type: 3, Conf: 150}); err != nil {
		t.Fatal(err)
	}
	ov2, err := db2.Build()
	if err != nil {
		t.Fatalf("db2.Build after base.Close: %v", err)
	}

	// Close ov1: base STILL pinned by ov2!
	if err := ov1.Close(); err != nil {
		t.Fatalf("ov1.Close: %v", err)
	}
	if unmapCalls.Load() != 0 {
		t.Fatalf("base unmapped while chained ov2 still holds pin (calls=%d)", unmapCalls.Load())
	}
	if err := ov2.ValidateBase(base); err != nil {
		t.Fatalf("ov2.ValidateBase(base) after base.Close: %v", err)
	}

	// Concurrent reads on ov2 after base.Close() and ov1.Close().
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var eBuf []CSREdge
			var coldBuf []byte
			var ps PPRScratch
			for range 40 {
				eBuf = ov2.OutEdgesInto(3, EdgeFilter{}, eBuf[:0])
				if len(eBuf) != 2 {
					t.Errorf("ov2.OutEdgesInto(3) len=%d, want 2", len(eBuf))
				}
				eBuf = ov2.InEdgesInto(0, EdgeFilter{}, eBuf[:0])
				if len(eBuf) != 1 || eBuf[0].Target != 4 {
					t.Errorf("ov2.InEdgesInto(0) = %+v", eBuf)
				}
				var ok bool
				coldBuf, ok = ov2.ColdRecordInto(0, coldBuf[:0])
				if !ok || string(coldBuf) != "cold-root-payload" {
					t.Errorf("ov2.ColdRecordInto(0) = (%q, %v)", coldBuf, ok)
				}
				_ = ov2.PPRInto([]uint32{3}, PPRConfig{TopK: 4}, &ps, nil)
			}
		}()
	}
	wg.Wait()

	// Closing ov2 drops the final pin on base -> unmap executes EXACTLY once!
	if err := ov2.Close(); err != nil {
		t.Fatalf("ov2.Close: %v", err)
	}
	if unmapCalls.Load() != 1 {
		t.Fatalf("unmapCalls = %d after all overlays closed, want 1", unmapCalls.Load())
	}
}

func TestParallelDuplicateEdgeRankMirrorAndClampedHasDeltaRange(t *testing.T) {
	// P2-4: Parallel duplicate edges (0 -> 1) tombstoned by exact rank.
	b := NewBuilder(1)
	for range 130 {
		if _, err := b.AddNode(NodeMeta{}); err != nil {
			t.Fatal(err)
		}
	}
	eDup := CSREdge{Target: 1, Span: InvalidSpanID, FromDay: -100, Type: 1, Conf: 200}
	eMid := CSREdge{Target: 1, Span: InvalidSpanID, FromDay: -50, Type: 2, Conf: 180}
	_ = b.AddEdge(0, eDup) // outPos 0, rank 0 of eDup
	_ = b.AddEdge(0, eMid) // outPos 1
	_ = b.AddEdge(0, eDup) // outPos 2, rank 1 of eDup
	raw, err := b.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	base, err := OpenBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()

	db, err := NewDeltaBuilder(base, 2)
	if err != nil {
		t.Fatal(err)
	}
	// Tombstone rank 1 (outPos 2), leaving outPos 0 and outPos 1 live.
	if err := db.TombstoneBaseEdge(0, 2); err != nil {
		t.Fatal(err)
	}
	ov, err := db.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer ov.Close()

	// Both OutEdgesInto(0) and InEdgesInto(1) must keep exact order [eDup, eMid].
	gotOut := ov.OutEdgesInto(0, EdgeFilter{}, nil)
	if !slices.Equal(gotOut, []CSREdge{eDup, eMid}) {
		t.Fatalf("gotOut = %+v, want [eDup, eMid]", gotOut)
	}
	inDup, inMid := eDup, eMid
	inDup.Target, inMid.Target = 0, 0
	gotIn := ov.InEdgesInto(1, EdgeFilter{}, nil)
	if !slices.Equal(gotIn, []CSREdge{inDup, inMid}) {
		t.Fatalf("gotIn = %+v, want [inDup, inMid]", gotIn)
	}
	// Specifically verify inPos 2 (rank 1) was tombstoned while inPos 0 (rank 0) stayed live.
	if ov.InTombstoned(0) || !ov.InTombstoned(2) {
		t.Fatalf("expected rank-1 inPos 2 tombstoned and rank-0 inPos 0 live")
	}

	// P2-5: hasDeltaInRange when hi exceeds len(hasDelta)*64 (clamped wHi) must
	// NOT erroneously mask out high bits in the final word!
	// Construct a tiny overlay where only bit 100 is set (hasDelta len = 3 words,
	// or mutate bit 60 with 64-bit word len 1 and query hi = 65 -> hi&63 == 1 < 60!).
	bSmall := NewBuilder(1)
	for range 64 {
		_, _ = bSmall.AddNode(NodeMeta{})
	}
	rawSmall, _ := bSmall.SealBytes()
	baseSmall, _ := OpenBytes(rawSmall)
	defer baseSmall.Close()
	dbSmall, _ := NewDeltaBuilder(baseSmall, 2)
	m60, _ := baseSmall.NodeMeta(60)
	m60.Kind = 7
	_ = dbSmall.AmendNode(60, m60)
	ovSmall, err := dbSmall.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer ovSmall.Close()
	// len(ovSmall.hasDelta) == 1 (word 0). Querying hi=65 clamps wHi from 1 -> 0;
	// (65 & 63) == 1 < 60, so without !clampedHi this would falsely return false!
	if !ovSmall.hasDeltaInRange(0, 65) {
		t.Fatal("hasDeltaInRange(0, 65) missed delta bit 60 due to clamped wHi mask")
	}
}

func TestPPRDeltaHubO1LiveDegreeParity(t *testing.T) {
	// P1-3: Build a graph with a 2000-edge hub node, tombstone 5 edges and add 3
	// edges in a DeltaOverlay, and verify O(1) liveOutDeg and bit-exact PPR parity
	// against a compacted resealed graph.
	const numNodes = 2500
	const hub = uint32(0)

	bBase := NewBuilder(1)
	for range numNodes {
		_, _ = bBase.AddNode(NodeMeta{})
	}
	for dst := uint32(1); dst <= 2000; dst++ {
		_ = bBase.AddEdge(hub, CSREdge{Target: dst, Span: InvalidSpanID, Type: 1})
		_ = bBase.AddEdge(dst, CSREdge{Target: (dst % 2000) + 1, Span: InvalidSpanID, Type: 1})
	}
	rawBase, err := bBase.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	base, err := OpenBytes(rawBase)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()

	db, err := NewDeltaBuilder(base, 2)
	if err != nil {
		t.Fatal(err)
	}
	deadTargets := map[uint32]bool{10: true, 20: true, 30: true, 40: true, 50: true}
	for pos := uint64(0); pos < 2000; pos++ {
		if deadTargets[base.outEdges[pos].Target] {
			if err := db.TombstoneBaseEdge(hub, pos); err != nil {
				t.Fatal(err)
			}
		}
	}
	addedTargets := []uint32{2001, 2002, 2003}
	for _, dst := range addedTargets {
		if err := db.AddEdge(hub, CSREdge{Target: dst, Span: InvalidSpanID, Type: 1}); err != nil {
			t.Fatal(err)
		}
	}
	ov, err := db.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer ov.Close()

	if gotDeg := liveOutDegreeUnpinned(base, ov, hub); gotDeg != 1998 {
		t.Fatalf("liveOutDegreeUnpinned(hub) = %d, want 1998", gotDeg)
	}

	// Build exact compacted resealed graph for bit-exact PPR comparison.
	bReseal := NewBuilder(2)
	for range numNodes {
		_, _ = bReseal.AddNode(NodeMeta{})
	}
	for dst := uint32(1); dst <= 2000; dst++ {
		if !deadTargets[dst] {
			_ = bReseal.AddEdge(hub, CSREdge{Target: dst, Span: InvalidSpanID, Type: 1})
		}
		_ = bReseal.AddEdge(dst, CSREdge{Target: (dst % 2000) + 1, Span: InvalidSpanID, Type: 1})
	}
	for _, dst := range addedTargets {
		_ = bReseal.AddEdge(hub, CSREdge{Target: dst, Span: InvalidSpanID, Type: 1})
	}
	rawReseal, err := bReseal.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	resealed, err := OpenBytes(rawReseal)
	if err != nil {
		t.Fatal(err)
	}
	defer resealed.Close()

	cfg := PPRConfig{Alpha: DefaultPPRAlpha, Epsilon: DefaultPPREpsilon, MaxPushes: DefaultPPRMaxPushes, TopK: 20}
	var scOv, scReseal PPRScratch
	gotOv := ov.PPRInto([]uint32{hub}, cfg, &scOv, nil)
	gotReseal := resealed.PPRInto([]uint32{hub}, cfg, &scReseal, nil)
	if !slices.Equal(gotOv, gotReseal) {
		t.Fatalf("delta hub PPR mismatch vs compacted reseal:\nov    =%+v\nreseal=%+v", gotOv, gotReseal)
	}
	if scOv.LastStats() != scReseal.LastStats() {
		t.Fatalf("delta hub PPRStats mismatch:\nov    =%+v\nreseal=%+v", scOv.LastStats(), scReseal.LastStats())
	}
}
