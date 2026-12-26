package leaf

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func TestMicroBlockLeafParityAndPatch(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x4b51, 0x2026))
	const n = 4096
	vals := make([]int64, n)
	vm := make([]uint64, LeafMicroBlocks)
	for i := range n {
		mb := i >> 6
		lane := i & 63
		if mb == 0 {
			vals[i] = 777 // constant micro-block (bitWidth == 0)
			vm[mb] |= uint64(1) << uint(lane)
		} else if mb == 1 {
			vals[i] = int64(i%2)*math.MaxInt64 + int64((i+1)%2)*math.MinInt64 // full 64-bit span
			vm[mb] |= uint64(1) << uint(lane)
		} else if i%11 == 0 {
			// NULL row
		} else {
			vals[i] = int64(mb*1000) + int64(rng.IntN(50))
			vm[mb] |= uint64(1) << uint(lane)
		}
	}

	lf, err := BuildLeaf(vals, vm)
	if err != nil {
		t.Fatal(err)
	}
	// Verify O(1) GetRowAt across every row.
	for i := range n {
		gotV, gotValid, ok := lf.GetRowAt(i)
		wantValid := vm[i>>6]&(uint64(1)<<uint(i&63)) != 0
		if !ok || gotValid != wantValid || (wantValid && gotV != vals[i]) {
			t.Fatalf("row %d: got (%d,%v,%v), want (%d,%v,true)", i, gotV, gotValid, ok, vals[i], wantValid)
		}
	}

	// Selective scan skips 62/64 micro-blocks (only mb 1 spanning [MinInt64,MaxInt64] and mb 5 overlap).
	out, st := lf.ScanBetweenInto(5010, 5030, nil, 0)
	if st.BlocksSkipped != 62 || st.BlocksScanned != 2 {
		t.Fatalf("expected 62 skipped / 2 scanned, got %+v", st)
	}
	var want []uint32
	for i := range n {
		if vm[i>>6]&(uint64(1)<<uint(i&63)) != 0 && vals[i] >= 5010 && vals[i] <= 5030 {
			want = append(want, uint32(i))
		}
	}
	if !slices.Equal(out, want) {
		t.Fatalf("scan mismatch: got %v, want %v", out, want)
	}

	// In-place patch rewrites ONLY 1 micro-block (<< full leaf).
	rewritten, err := lf.PatchRow(5*64+12, 5025, true)
	if err != nil {
		t.Fatal(err)
	}
	if rewritten > 256 {
		t.Fatalf("expected tiny single-microblock rewrite, got %d bytes", rewritten)
	}
	if v, valid, ok := lf.GetRowAt(5*64 + 12); !ok || !valid || v != 5025 {
		t.Fatalf("post-patch GetRowAt = (%d,%v,%v), want (5025,true,true)", v, valid, ok)
	}

	// Width-growing CoW patch (constant block -> non-constant).
	if _, err := lf.PatchRow(3, 99999, true); err != nil {
		t.Fatal(err)
	}
	if v, valid, ok := lf.GetRowAt(3); !ok || !valid || v != 99999 {
		t.Fatalf("post-cow-patch GetRowAt(3) = (%d,%v,%v)", v, valid, ok)
	}
	if v, valid, ok := lf.GetRowAt(0); !ok || !valid || v != 777 {
		t.Fatalf("neighbor row 0 disturbed: (%d,%v,%v)", v, valid, ok)
	}
	// Patch to NULL.
	if _, err := lf.PatchRow(0, 0, false); err != nil {
		t.Fatal(err)
	}
	if _, valid, ok := lf.GetRowAt(0); !ok || valid {
		t.Fatalf("expected row 0 NULL after patch")
	}
}

func TestMBS1CodecFailClosed(t *testing.T) {
	vals := make([]int64, 150)
	for i := range vals {
		vals[i] = int64(i * 3)
	}
	lf, err := BuildLeaf(vals, nil)
	if err != nil {
		t.Fatal(err)
	}
	wire, err := EncodeMBS1Into(nil, lf)
	if err != nil {
		t.Fatal(err)
	}
	var dec MicroBlockLeaf
	if err := DecodeMBS1Into(&dec, wire); err != nil {
		t.Fatalf("decode: %v", err)
	}
	for i, want := range vals {
		if v, valid, ok := dec.GetRowAt(i); !ok || !valid || v != want {
			t.Fatalf("decoded row %d = (%d,%v,%v), want %d", i, v, valid, ok, want)
		}
	}

	// Fail-closed checks.
	if err := DecodeMBS1Into(&dec, wire[:8]); !errors.Is(err, ErrTruncated) {
		t.Fatalf("short frame err=%v, want ErrTruncated", err)
	}
	if err := DecodeMBS1Into(&dec, wire[:len(wire)-1]); !errors.Is(err, ErrTruncated) {
		t.Fatalf("trunc body err=%v, want ErrTruncated", err)
	}
	withExtra := append(append([]byte(nil), wire...), 0xff)
	if err := DecodeMBS1Into(&dec, withExtra); !errors.Is(err, ErrTrailing) {
		t.Fatalf("trailing err=%v, want ErrTrailing", err)
	}
	badMagic := append([]byte(nil), wire...)
	badMagic[0] = 'X'
	if err := DecodeMBS1Into(&dec, badMagic); !errors.Is(err, ErrBadMagic) {
		t.Fatalf("bad magic err=%v, want ErrBadMagic", err)
	}
	badHdr := append([]byte(nil), wire...)
	badHdr[5] ^= 0x01
	if err := DecodeMBS1Into(&dec, badHdr); !errors.Is(err, ErrBadHeaderCRC) {
		t.Fatalf("bad hdr crc err=%v, want ErrBadHeaderCRC", err)
	}
	badBody := append([]byte(nil), wire...)
	badBody[len(badBody)-6] ^= 0x01
	if err := DecodeMBS1Into(&dec, badBody); !errors.Is(err, ErrBadBodyCRC) {
		t.Fatalf("bad body crc err=%v, want ErrBadBodyCRC", err)
	}
}

func TestMicroBlockLeafBoundsAndCorruptMetadata(t *testing.T) {
	vals := make([]int64, 150)
	for i := range vals {
		vals[i] = int64(i)
	}
	// Short validMask must fail cleanly instead of panicking.
	if _, err := BuildLeaf(vals, []uint64{^uint64(0)}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("short validMask err=%v, want ErrCorrupt", err)
	}

	resignMBS1 := func(frame []byte) []byte {
		cp := append([]byte(nil), frame...)
		binary.LittleEndian.PutUint32(cp[16:20], crc32.Checksum(cp[0:16], mbsCRCTable))
		end := len(cp) - mbsCRCSize
		binary.LittleEndian.PutUint32(cp[end:], crc32.Checksum(cp[:end], mbsCRCTable))
		return cp
	}

	lf, err := BuildLeaf(vals, nil)
	if err != nil {
		t.Fatal(err)
	}
	base, err := EncodeMBS1Into(nil, lf)
	if err != nil {
		t.Fatal(err)
	}
	var dec MicroBlockLeaf

	// 1. Non-final micro-block with RowCount != 64 (keeping total rows equal).
	badRC := append([]byte(nil), base...)
	badRC[mbsHeaderSize+31] = 63
	badRC[mbsHeaderSize+mbsMetaSize+31] = 64
	badRC[mbsHeaderSize+2*mbsMetaSize+31] = 23
	if err := DecodeMBS1Into(&dec, resignMBS1(badRC)); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("non-final RowCount err=%v, want ErrCorrupt", err)
	}

	// 2. Final partial block with ValidMask bit set >= RowCount.
	badMask := append([]byte(nil), base...)
	lastOff := mbsHeaderSize + 2*mbsMetaSize
	binary.LittleEndian.PutUint64(badMask[lastOff+16:lastOff+24], uint64(1)<<63)
	if err := DecodeMBS1Into(&dec, resignMBS1(badMask)); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("out-of-range ValidMask bit err=%v, want ErrCorrupt", err)
	}

	// 3. DataLen smaller than required for BitWidth.
	badLen := append([]byte(nil), base...)
	binary.LittleEndian.PutUint16(badLen[mbsHeaderSize+28:mbsHeaderSize+30], 1)
	if err := DecodeMBS1Into(&dec, resignMBS1(badLen)); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("truncated DataLen err=%v, want ErrCorrupt", err)
	}

	// 4. BitWidth == 0 with Min != Max.
	badConst := append([]byte(nil), base...)
	badConst[mbsHeaderSize+30] = 0
	if err := DecodeMBS1Into(&dec, resignMBS1(badConst)); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("BitWidth=0 with Min!=Max err=%v, want ErrCorrupt", err)
	}

	// 5. Nil destination and mismatched mbCount for rows.
	if err := DecodeMBS1Into(nil, base); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("nil dst err=%v, want ErrCorrupt", err)
	}
	emptyWrongMB := make([]byte, mbsHeaderSize+mbsMetaSize+mbsCRCSize)
	copy(emptyWrongMB[0:4], mbsMagic)
	binary.LittleEndian.PutUint32(emptyWrongMB[4:8], 0)
	binary.LittleEndian.PutUint32(emptyWrongMB[8:12], 1)
	if err := DecodeMBS1Into(&dec, resignMBS1(emptyWrongMB)); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("rows=0 mbCount=1 err=%v, want ErrCorrupt", err)
	}

	// 6. Multi-leaf NewMicroBlockStore with short validMask must fail cleanly.
	many := make([]int64, LeafMaxRows+10)
	if _, err := NewMicroBlockStore(many, make([]uint64, 4)); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("multi-leaf short validMask err=%v, want ErrCorrupt", err)
	}
}

func TestMicroBlockStoreZeroAllocsWarm(t *testing.T) {
	const rows = 65_536
	vals := make([]int64, rows)
	for i := range vals {
		vals[i] = int64((i>>6)*100 + (i & 31))
	}
	store, err := NewMicroBlockStore(vals, nil)
	if err != nil {
		t.Fatal(err)
	}
	dst := make([]uint32, 0, 128)
	wire := make([]byte, 0, 8192)
	var dec MicroBlockLeaf

	if a := testing.AllocsPerRun(500, func() {
		if _, _, ok := store.GetRowAt(32_777); !ok {
			t.Fatal("missing row")
		}
		dst, _ = store.ScanBetweenInto(50_005, 50_020, dst)
		if _, err := store.PatchRow(32_777, 51_205, true); err != nil {
			t.Fatal(err)
		}
		var err error
		wire, err = EncodeMBS1Into(wire[:0], store.leaves[0])
		if err != nil {
			t.Fatal(err)
		}
		if err := DecodeMBS1Into(&dec, wire); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("micro-block warm allocs=%.2f, want 0", a)
	}
}

func BenchmarkMicroBlockStore_64K(b *testing.B) {
	const rows = 65_536 // 16 leaves x 64 micro-blocks x 64 rows
	vals := make([]int64, rows)
	for i := range vals {
		// Monotonic block ranges with 64-row tight variance (6-bit deltas => ~48 B/block).
		vals[i] = int64((i>>6)*1000 + (i & 63))
	}
	store, err := NewMicroBlockStore(vals, nil)
	if err != nil {
		b.Fatal(err)
	}

	b.Run("PointGet", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			if _, _, ok := store.GetRowAt((i * 997) & (rows - 1)); !ok {
				b.Fatal("miss")
			}
		}
	})

	b.Run("SelectiveScan", func(b *testing.B) {
		dst := make([]uint32, 0, 128)
		var st ScanStats
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			dst, st = store.ScanBetweenInto(500_010, 500_020, dst)
		}
		skipPct := float64(st.BlocksSkipped) * 100.0 / float64(st.BlocksTotal)
		b.ReportMetric(skipPct, "%skipped")
	})

	b.Run("SingleRowPatch", func(b *testing.B) {
		var rewritten int
		fullLeafBytes := store.TotalPayloadBytes() / store.LeafCount()
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			rewritten, err = store.PatchRow(10*64+7, int64(10*1000+(i&63)), true)
			if err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(rewritten), "B/patch")
		b.ReportMetric(float64(fullLeafBytes), "B/leaf")
	})
}
