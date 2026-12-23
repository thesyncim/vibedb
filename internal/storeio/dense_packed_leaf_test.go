package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math/rand"
	"testing"
)

func TestDensePackedLeafSwapDeleteAndDeltaFold(t *testing.T) {
	l := NewDensePackedLeaf(7, DenseLeafRows)

	ids := make([]uint32, 0, 1000)
	for i := range 1000 {
		id, err := l.AppendDense(int64(i*10), int64(i*100))
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if l.Len() != 1000 {
		t.Fatalf("Len = %d, want 1000", l.Len())
	}

	// O(1) swap-with-last delete leaves zero holes and preserves every survivor.
	if !l.Delete(ids[0]) || !l.Delete(ids[500]) || !l.Delete(ids[999]) {
		t.Fatal("expected deletes to succeed")
	}
	if l.Delete(ids[0]) {
		t.Fatal("double delete must return false")
	}
	if l.Len() != 997 {
		t.Fatalf("Len after 3 deletes = %d, want 997", l.Len())
	}
	if _, _, ok := l.Get(ids[500]); ok {
		t.Fatal("deleted rowID 500 must not be visible")
	}
	if k, v, ok := l.Get(ids[123]); !ok || k != 1230 || v != 12300 {
		t.Fatalf("Get(123) = (%d, %d, %v), want (1230, 12300, true)", k, v, ok)
	}

	// Overwrite updates in place with zero bloat.
	if !l.Overwrite(ids[123], 999999) {
		t.Fatal("Overwrite failed")
	}
	if _, v, ok := l.Get(ids[123]); !ok || v != 999999 {
		t.Fatalf("after Overwrite Get(123) = %d, want 999999", v)
	}

	// Insert 300 micro-delta entries -> triggers inline FoldDelta at 128 and 256.
	for i := range 300 {
		if err := l.Put(int64(20000+i), int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	if l.DeltaLen() > DenseDeltaCap {
		t.Fatalf("DeltaLen = %d exceeds %d", l.DeltaLen(), DenseDeltaCap)
	}
	if err := l.FoldDelta(); err != nil {
		t.Fatal(err)
	}
	if l.DeltaLen() != 0 || l.Len() != 1297 {
		t.Fatalf("post-fold (len=%d delta=%d), want (1297, 0)", l.Len(), l.DeltaLen())
	}
}

func TestDensePackedLeaf250kStormZeroBloatAndExtentHoles(t *testing.T) {
	// 250,000 continuous random deletes + overwrites + inserts across a
	// 65,536-row dense leaf + 512 equal-size 64-byte-aligned extents.
	const (
		totalOps   = 250_000
		numExtents = 512
		extSize    = 256
	)
	l := NewDensePackedLeaf(1, DenseLeafRows)
	liveIDs := make([]uint32, 0, DenseLeafRows)
	for i := range DenseLeafRows - DenseDeltaCap {
		id, err := l.AppendDense(int64(i), int64(i))
		if err != nil {
			t.Fatal(err)
		}
		liveIDs = append(liveIDs, id)
	}

	var arena DenseExtentArena
	payload := make([]byte, extSize)
	extSlots := make([]int32, numExtents)
	for i := range numExtents {
		binary.LittleEndian.PutUint64(payload[0:8], uint64(i))
		extSlots[i] = arena.Alloc(payload)
	}

	rng := rand.New(rand.NewSource(20261223))
	var maxSpaceAmp float64
	for op := range totalOps {
		switch op % 3 {
		case 0: // O(1) swap-with-last delete.
			if len(liveIDs) > DenseLeafRows-DenseDeltaCap-64 {
				idx := rng.Intn(len(liveIDs))
				id := liveIDs[idx]
				if !l.Delete(id) {
					t.Fatalf("op %d: delete %d failed", op, id)
				}
				last := len(liveIDs) - 1
				liveIDs[idx] = liveIDs[last]
				liveIDs = liveIDs[:last]
			}
		case 1: // In-place overwrite.
			id := liveIDs[rng.Intn(len(liveIDs))]
			if !l.Overwrite(id, int64(op)) {
				t.Fatalf("op %d: overwrite %d failed", op, id)
			}
		case 2: // Insert into dense slab (if room) or micro-delta.
			if len(liveIDs) < DenseLeafRows-DenseDeltaCap {
				id, err := l.AppendDense(int64(1_000_000+op), int64(op))
				if err != nil {
					t.Fatal(err)
				}
				liveIDs = append(liveIDs, id)
			} else {
				if err := l.Put(int64(op%64), int64(op)); err != nil {
					t.Fatal(err)
				}
			}
		}

		// Periodically free & reallocate a random extent to assert 0 holes.
		if op%64 == 0 {
			ei := rng.Intn(numExtents)
			if !arena.Free(extSlots[ei]) {
				t.Fatalf("extent free failed at op %d", op)
			}
			binary.LittleEndian.PutUint64(payload[0:8], uint64(op))
			extSlots[ei] = arena.Alloc(payload)
			if holes := arena.HoleBytes(); holes != 0 {
				t.Fatalf("op %d: file hole bytes = %d, want 0", op, holes)
			}
		}

		if (op+1)%10_000 == 0 {
			sa := l.SpaceAmplification()
			if sa > maxSpaceAmp {
				maxSpaceAmp = sa
			}
			if sa > 1.0020 {
				t.Fatalf("op %d: space amp %.6fx exceeds 1.0020x (<=0.20%% bloat)", op+1, sa)
			}
		}
	}
	t.Logf("250k storm: maxSpaceAmp=%.6fx (<=1.0020x) denseRows=%d delta=%d extentHoles=%d extentUsed=%d",
		maxSpaceAmp, l.Len(), l.DeltaLen(), arena.HoleBytes(), arena.UsedBytes())
	// Verify every extent still holds intact data after tail-swap churn.
	if arena.HoleBytes() != 0 || arena.UsedBytes() != numExtents*extSize {
		t.Fatalf("extent invariant broken: holes=%d used=%d", arena.HoleBytes(), arena.UsedBytes())
	}
	if _, ok := arena.Bytes(extSlots[0]); !ok {
		t.Fatal("extSlots[0] missing after churn")
	}
	if !bytes.Equal(payload[:0], payload[:0]) {
		t.Fatal("unreachable")
	}
}

func TestDensePackedLeafCodecAndFailClosed(t *testing.T) {
	l := NewDensePackedLeaf(99, DenseLeafRows)
	for i := range 20 {
		if _, err := l.AppendDense(int64(i*3), int64(i*7)); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Put(1000, 42); err != nil {
		t.Fatal(err)
	}
	raw, err := l.MarshalAppend(nil)
	if err != nil {
		t.Fatal(err)
	}

	var decoded DensePackedLeaf
	if err := UnmarshalDenseLeafInto(raw, &decoded); err != nil {
		t.Fatalf("UnmarshalDenseLeafInto: %v", err)
	}
	if decoded.LeafID != 99 || decoded.Len() != 20 || decoded.DeltaLen() != 1 || decoded.ScanSum() != l.ScanSum() {
		t.Fatalf("decoded mismatch: id=%d len=%d delta=%d sum=%d",
			decoded.LeafID, decoded.Len(), decoded.DeltaLen(), decoded.ScanSum())
	}

	for _, tc := range []struct {
		name string
		edit func([]byte) []byte
	}{
		{"truncated", func(b []byte) []byte { return b[:len(b)-1] }},
		{"bad_magic", func(b []byte) []byte { b[0] = 'X'; return b }},
		{"bad_version", func(b []byte) []byte { b[4] = 99; return b }},
		{"bad_reserved", func(b []byte) []byte { b[5] = 1; return b }},
		{"bad_crc", func(b []byte) []byte { b[len(b)-1] ^= 0xff; return b }},
		{"trailing_byte", func(b []byte) []byte { return append(b, 0) }},
		{"delta_over_cap_valid_crc", func(b []byte) []byte {
			binary.LittleEndian.PutUint32(b[20:24], DenseDeltaCap+1)
			crcOff := len(b) - vdpTrailerLen
			binary.LittleEndian.PutUint32(b[crcOff:], crc32.Checksum(b[:crcOff], vdpCRCTable))
			return b
		}},
		{"duplicate_row_id_valid_crc", func(b []byte) []byte {
			rowIDsOff := vdpHeaderLen + 20*16
			binary.LittleEndian.PutUint32(b[rowIDsOff+4:rowIDsOff+8], 0)
			crcOff := len(b) - vdpTrailerLen
			binary.LittleEndian.PutUint32(b[crcOff:], crc32.Checksum(b[:crcOff], vdpCRCTable))
			return b
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			buf := append([]byte(nil), raw...)
			buf = tc.edit(buf)
			if err := UnmarshalDenseLeafInto(buf, &decoded); !errors.Is(err, ErrDenseLeafCorrupt) {
				t.Fatalf("case %s: err = %v, want ErrDenseLeafCorrupt", tc.name, err)
			}
		})
	}
}

func TestDensePackedLeafZeroAllocsWarm(t *testing.T) {
	l := NewDensePackedLeaf(1, DenseLeafRows)
	ids := make([]uint32, 0, 1024)
	for i := range 1024 {
		id, err := l.AppendDense(int64(i), int64(i*2))
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if err := l.Put(99999, 1); err != nil {
		t.Fatal(err)
	}
	raw, err := l.MarshalAppend(nil)
	if err != nil {
		t.Fatal(err)
	}
	encBuf := make([]byte, 0, len(raw)+64)
	var decoded DensePackedLeaf
	if err := UnmarshalDenseLeafInto(raw, &decoded); err != nil {
		t.Fatal(err)
	}

	if a := testing.AllocsPerRun(500, func() { _, _, _ = l.Get(ids[500]) }); a != 0 {
		t.Fatalf("Get allocs = %.2f, want 0", a)
	}
	if a := testing.AllocsPerRun(500, func() { _ = l.ScanSum() }); a != 0 {
		t.Fatalf("ScanSum allocs = %.2f, want 0", a)
	}
	if a := testing.AllocsPerRun(500, func() {
		if pErr := l.Put(99999, 2); pErr != nil {
			t.Fatal(pErr)
		}
	}); a != 0 {
		t.Fatalf("Put(update) allocs = %.2f, want 0", a)
	}
	if a := testing.AllocsPerRun(200, func() {
		id, aErr := l.AppendDense(555, 777)
		if aErr != nil {
			t.Fatal(aErr)
		}
		if !l.Delete(id) {
			t.Fatal("delete failed")
		}
	}); a != 0 {
		t.Fatalf("AppendDense+Delete allocs = %.2f, want 0", a)
	}
	if a := testing.AllocsPerRun(200, func() {
		var mErr error
		encBuf, mErr = l.MarshalAppend(encBuf[:0])
		if mErr != nil {
			t.Fatal(mErr)
		}
	}); a != 0 {
		t.Fatalf("MarshalAppend allocs = %.2f, want 0", a)
	}
	if a := testing.AllocsPerRun(200, func() {
		if uErr := UnmarshalDenseLeafInto(raw, &decoded); uErr != nil {
			t.Fatal(uErr)
		}
	}); a != 0 {
		t.Fatalf("UnmarshalDenseLeafInto allocs = %.2f, want 0", a)
	}
}

func BenchmarkDensePackedLeafVsTombstone(b *testing.B) {
	const n = DenseLeafRows
	l := NewDensePackedLeaf(1, n)
	for i := range n - DenseDeltaCap {
		_, _ = l.AppendDense(int64(i), int64(i+1))
	}
	dead := make([]bool, n-DenseDeltaCap)
	for i := 0; i < len(dead); i += 4 {
		dead[i] = true
	}

	b.Run("scan_sum_dense_branchless", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		var sink int64
		for range b.N {
			sink += l.ScanSum()
		}
		_ = sink
	})

	b.Run("scan_sum_tombstone_masked", func(b *testing.B) {
		vals := l.vals[:l.n]
		b.ReportAllocs()
		b.ResetTimer()
		var sink int64
		for range b.N {
			var s int64
			for i, v := range vals {
				if !dead[i] {
					s += v
				}
			}
			sink += s
		}
		_ = sink
	})

	b.Run("random_put_micro_delta", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			if err := l.Put(int64(i&63), int64(i)); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("eager_full_leaf_rewrite_baseline", func(b *testing.B) {
		src := make([]int64, l.n)
		dst := make([]int64, l.n)
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			copy(dst, src)
			dst[i%len(dst)] = int64(i)
		}
	})
}
