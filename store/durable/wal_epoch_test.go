package durable

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"runtime"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func refWALBackedCut(groupID, lineage [sha256.Size]byte, applied uint64) RootVectorCut {
	if applied == 0 {
		return RootVectorCut{Lineage: lineage, GroupID: groupID}
	}
	h := sha256.New()
	_, _ = h.Write(walBackedCutDomain)
	_, _ = h.Write(groupID[:])
	_, _ = h.Write(lineage[:])
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], applied)
	_, _ = h.Write(buf[:])
	var digest [sha256.Size]byte
	h.Sum(digest[:0])
	return RootVectorCut{
		Applied:     applied,
		Term:        1,
		EntryDigest: digest,
		Lineage:     lineage,
		GroupID:     groupID,
	}
}

func refWALBackedRetentionCommitment(groupID, lineage [sha256.Size]byte, applied uint64) [24]byte {
	h := sha256.New()
	_, _ = h.Write(walBackedRetentionDomain)
	_, _ = h.Write(groupID[:])
	_, _ = h.Write(lineage[:])
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], applied)
	_, _ = h.Write(buf[:])
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	var commitment [24]byte
	copy(commitment[:], sum[:24])
	if commitment == ([24]byte{}) {
		commitment[0] = 1
	}
	return commitment
}

func refWALBackedMarkerID(groupID, lineage [sha256.Size]byte) [16]byte {
	h := sha256.New()
	_, _ = h.Write(walBackedRetentionDomain)
	_, _ = h.Write(groupID[:])
	_, _ = h.Write(lineage[:])
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	var id [16]byte
	copy(id[:], sum[:16])
	return id
}

func TestWALBackedHashZeroAllocs(t *testing.T) {
	var groupID, lineage [sha256.Size]byte
	for i := range groupID {
		groupID[i] = byte(i + 1)
		lineage[i] = byte(255 - i)
	}
	if got, want := walBackedCut(groupID, lineage, 0), refWALBackedCut(groupID, lineage, 0); got != want {
		t.Fatalf("walBackedCut(0) = %+v, want %+v", got, want)
	}
	for _, applied := range []uint64{1, 42, 1<<32 + 7, ^uint64(0) - 1} {
		if got, want := walBackedCut(groupID, lineage, applied), refWALBackedCut(groupID, lineage, applied); got != want {
			t.Fatalf("walBackedCut(%d) mismatch", applied)
		}
		if got, want := walBackedRetentionCommitment(groupID, lineage, applied), refWALBackedRetentionCommitment(groupID, lineage, applied); got != want {
			t.Fatalf("walBackedRetentionCommitment(%d) mismatch", applied)
		}
	}
	if got, want := walBackedMarkerID(groupID, lineage), refWALBackedMarkerID(groupID, lineage); got != want {
		t.Fatalf("walBackedMarkerID mismatch")
	}

	var cutSink RootVectorCut
	var commitSink [24]byte
	var markerSink [16]byte
	if allocs := alloctest.PerRun(100, func() {
		cutSink = walBackedCut(groupID, lineage, 12345)
	}); allocs != 0 {
		t.Fatalf("walBackedCut allocs = %.2f, want 0", allocs)
	}
	if allocs := alloctest.PerRun(100, func() {
		commitSink = walBackedRetentionCommitment(groupID, lineage, 12345)
	}); allocs != 0 {
		t.Fatalf("walBackedRetentionCommitment allocs = %.2f, want 0", allocs)
	}
	if allocs := alloctest.PerRun(100, func() {
		markerSink = walBackedMarkerID(groupID, lineage)
	}); allocs != 0 {
		t.Fatalf("walBackedMarkerID allocs = %.2f, want 0", allocs)
	}
	if cutSink.Applied == 0 || commitSink == ([24]byte{}) || markerSink == ([16]byte{}) {
		t.Fatal("unexpected zero sink")
	}
}

func makeSyntheticExactKey(buf []byte, prefix byte, id uint32) []byte {
	var raw [16]byte
	raw[0] = '"'
	raw[1] = prefix
	b := strconv.AppendUint(raw[:2], uint64(id), 10)
	b = append(b, '"')
	out, ok := storeio.AppendIndexTermKey(buf[:0], []storeio.IndexTermComponent{{
		Kind:      storeio.IndexTermString,
		Direction: storeio.IndexTermAscending,
		JSON:      b,
	}})
	if !ok {
		panic("invalid synthetic exact key")
	}
	return out
}

func TestExactBulkTermCollectorMatchesReference(t *testing.T) {
	storeID := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}

	// Empty collector.
	var empty exactBulkTermCollector
	gotEmpty, err := empty.buildTerms(storeID)
	if err != nil || len(gotEmpty) != 0 {
		t.Fatalf("empty buildTerms = (%d, %v), want (0, nil)", len(gotEmpty), err)
	}

	// Mix of unique terms, duplicate (term, tile) merges, <=16-tile terms,
	// and >16-tile terms (spanning insertion sort and slices.SortFunc).
	var collector exactBulkTermCollector
	refTerms := make(map[string]map[uint32]uint64)
	refLive := make(map[uint32]*[storeio.TermPostingTileChunks]uint64)
	var keyBuf [32]byte
	addPair := func(key []byte, tileID uint32, bit uint64) {
		if err := collector.add(key, tileID, bit); err != nil {
			t.Fatalf("collector.add: %v", err)
		}
		k := string(key)
		tm := refTerms[k]
		if tm == nil {
			tm = make(map[uint32]uint64)
			refTerms[k] = tm
		}
		tm[tileID] |= bit
		lm := refLive[tileID]
		if lm == nil {
			lm = new([storeio.TermPostingTileChunks]uint64)
			refLive[tileID] = lm
		}
		lm[0] |= bit
	}

	// 1. High-cardinality unique keys + some same-tile overlaps.
	for i := uint32(0); i < 300; i++ {
		key := makeSyntheticExactKey(keyBuf[:], 'u', (i*73)%300)
		addPair(key, i%29, uint64(1)<<(i&63))
	}
	// 2. Term with exactly 12 tiles (insertion sort path) inserted out of order.
	key12 := makeSyntheticExactKey(keyBuf[:], 'm', 12)
	for i := uint32(0); i < 24; i++ {
		tile := (11 - (i % 12)) * 3
		addPair(key12, tile, uint64(1)<<(i&63))
	}
	// 3. Term with 40 tiles (slices.SortFunc path) inserted out of order.
	key40 := makeSyntheticExactKey(keyBuf[:], 'w', 40)
	for i := uint32(0); i < 80; i++ {
		tile := (39 - (i % 40)) * 5
		addPair(key40, tile, uint64(1)<<(i&63))
	}

	gotTerms, err := collector.buildTerms(storeID)
	if err != nil {
		t.Fatalf("collector.buildTerms: %v", err)
	}
	wantTerms, err := buildPrimaryExactTerms(storeID, refTerms, refLive)
	if err != nil {
		t.Fatalf("buildPrimaryExactTerms: %v", err)
	}
	if len(gotTerms) != len(wantTerms) {
		t.Fatalf("term count = %d, want %d", len(gotTerms), len(wantTerms))
	}
	for i := range wantTerms {
		if !bytes.Equal(gotTerms[i].Key.Canonical, wantTerms[i].Key.Canonical) {
			t.Fatalf("term[%d] key mismatch", i)
		}
		if len(gotTerms[i].Postings) != len(wantTerms[i].Postings) {
			t.Fatalf("term[%d] postings len = %d, want %d", i, len(gotTerms[i].Postings), len(wantTerms[i].Postings))
		}
		for j := range wantTerms[i].Postings {
			g, w := gotTerms[i].Postings[j], wantTerms[i].Postings[j]
			if g.Posting.TileID != w.Posting.TileID || g.Posting.Rows != w.Posting.Rows || g.Chunk0Bits != w.Chunk0Bits {
				t.Fatalf("term[%d].posting[%d] = %+v, want %+v", i, j, g, w)
			}
		}
	}
	gotEnc, err := storeio.AppendIndexTermLeaf(nil, storeID, gotTerms)
	if err != nil {
		t.Fatalf("AppendIndexTermLeaf(got): %v", err)
	}
	wantEnc, err := storeio.AppendIndexTermLeaf(nil, storeID, wantTerms)
	if err != nil {
		t.Fatalf("AppendIndexTermLeaf(want): %v", err)
	}
	if !bytes.Equal(gotEnc, wantEnc) {
		t.Fatalf("encoded leaf bytes mismatch: got %d B, want %d B", len(gotEnc), len(wantEnc))
	}
}

func TestExactBulkTermCollectorHeapObjects(t *testing.T) {
	const n = 50000
	var keyBuf [16]byte

	runtime.GC()
	var m0, m1 runtime.MemStats
	runtime.ReadMemStats(&m0)
	var collector exactBulkTermCollector
	for i := uint32(0); i < n; i++ {
		key := makeSyntheticExactKey(keyBuf[:], 'k', i)
		if err := collector.add(key, i>>6, uint64(1)<<(i&63)); err != nil {
			t.Fatalf("collector.add: %v", err)
		}
	}
	runtime.GC()
	runtime.ReadMemStats(&m1)
	flatObjs := int64(m1.HeapObjects) - int64(m0.HeapObjects)
	flatBytes := int64(m1.HeapAlloc) - int64(m0.HeapAlloc)
	runtime.KeepAlive(collector)

	runtime.GC()
	runtime.ReadMemStats(&m0)
	ref := make(map[string]map[uint32]uint64)
	var arena []byte
	for i := uint32(0); i < n; i++ {
		key := makeSyntheticExactKey(keyBuf[:], 'k', i)
		tileID := i >> 6
		bit := uint64(1) << (i & 63)
		pm := ref[string(key)]
		if pm == nil {
			pm = make(map[uint32]uint64)
			start := len(arena)
			arena = append(arena, key...)
			ref[string(arena[start:])] = pm
		}
		pm[tileID] |= bit
	}
	runtime.GC()
	runtime.ReadMemStats(&m1)
	mapObjs := int64(m1.HeapObjects) - int64(m0.HeapObjects)
	mapBytes := int64(m1.HeapAlloc) - int64(m0.HeapAlloc)
	runtime.KeepAlive(ref)
	runtime.KeepAlive(arena)

	t.Logf("50k unique terms: flat heapObjectsDelta=%d heapAllocDelta=%d B | map heapObjectsDelta=%d heapAllocDelta=%d B",
		flatObjs, flatBytes, mapObjs, mapBytes)
	if flatObjs > 16 {
		t.Fatalf("expected flat collector heapObjectsDelta <= 16, got %d", flatObjs)
	}
}

func BenchmarkWALBackedHashesComparison(b *testing.B) {
	var groupID, lineage [sha256.Size]byte
	for i := range groupID {
		groupID[i] = byte(i + 3)
		lineage[i] = byte(200 - i)
	}
	b.Run("cut/ref", func(b *testing.B) {
		b.ReportAllocs()
		var sink RootVectorCut
		for i := 0; i < b.N; i++ {
			sink = refWALBackedCut(groupID, lineage, uint64(i+1))
		}
		runtime.KeepAlive(sink)
	})
	b.Run("cut/stack", func(b *testing.B) {
		b.ReportAllocs()
		var sink RootVectorCut
		for i := 0; i < b.N; i++ {
			sink = walBackedCut(groupID, lineage, uint64(i+1))
		}
		runtime.KeepAlive(sink)
	})
	b.Run("retention/ref", func(b *testing.B) {
		b.ReportAllocs()
		var sink [24]byte
		for i := 0; i < b.N; i++ {
			sink = refWALBackedRetentionCommitment(groupID, lineage, uint64(i+1))
		}
		runtime.KeepAlive(sink)
	})
	b.Run("retention/stack", func(b *testing.B) {
		b.ReportAllocs()
		var sink [24]byte
		for i := 0; i < b.N; i++ {
			sink = walBackedRetentionCommitment(groupID, lineage, uint64(i+1))
		}
		runtime.KeepAlive(sink)
	})
	b.Run("marker/ref", func(b *testing.B) {
		b.ReportAllocs()
		var sink [16]byte
		for i := 0; i < b.N; i++ {
			sink = refWALBackedMarkerID(groupID, lineage)
		}
		runtime.KeepAlive(sink)
	})
	b.Run("marker/stack", func(b *testing.B) {
		b.ReportAllocs()
		var sink [16]byte
		for i := 0; i < b.N; i++ {
			sink = walBackedMarkerID(groupID, lineage)
		}
		runtime.KeepAlive(sink)
	})
}

func BenchmarkExactBulkTermCollectorComparison(b *testing.B) {
	storeID := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	for _, tc := range []struct {
		name string
		n    uint32
		mod  uint32
	}{
		{name: "unique_16k", n: 16384, mod: 16384},
		{name: "lowcard_16k", n: 16384, mod: 64},
	} {
		keys := make([][]byte, tc.n)
		var kbuf [32]byte
		for i := uint32(0); i < tc.n; i++ {
			k := makeSyntheticExactKey(kbuf[:], 'k', i%tc.mod)
			keys[i] = append([]byte(nil), k...)
		}
		b.Run(fmt.Sprintf("%s/map", tc.name), func(b *testing.B) {
			b.ReportAllocs()
			for iter := 0; iter < b.N; iter++ {
				live := make(map[uint32]*[storeio.TermPostingTileChunks]uint64)
				terms := make(map[string]map[uint32]uint64)
				var arena []byte
				for i := uint32(0); i < tc.n; i++ {
					tileID := i >> 6
					bit := uint64(1) << (i & 63)
					lm := live[tileID]
					if lm == nil {
						lm = new([storeio.TermPostingTileChunks]uint64)
						live[tileID] = lm
					}
					lm[0] |= bit
					pm := terms[string(keys[i])]
					if pm == nil {
						pm = make(map[uint32]uint64)
						start := len(arena)
						arena = append(arena, keys[i]...)
						terms[string(arena[start:])] = pm
					}
					pm[tileID] |= bit
				}
				ordered, err := buildPrimaryExactTerms(storeID, terms, live)
				if err != nil {
					b.Fatal(err)
				}
				runtime.KeepAlive(ordered)
			}
		})
		b.Run(fmt.Sprintf("%s/flat", tc.name), func(b *testing.B) {
			b.ReportAllocs()
			for iter := 0; iter < b.N; iter++ {
				var collector exactBulkTermCollector
				for i := uint32(0); i < tc.n; i++ {
					tileID := i >> 6
					bit := uint64(1) << (i & 63)
					if err := collector.add(keys[i], tileID, bit); err != nil {
						b.Fatal(err)
					}
				}
				ordered, err := collector.buildTerms(storeID)
				if err != nil {
					b.Fatal(err)
				}
				runtime.KeepAlive(ordered)
			}
		})
	}
}
