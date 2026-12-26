package bitmap

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"slices"
	"testing"
)

func TestBitmapContainersAndOps(t *testing.T) {
	// Sparse array IDs + dense bitmap IDs + contiguous run IDs across 2 chunks.
	var ids []uint32
	for i := range 20 {
		ids = append(ids, uint32(i*100)) // chunk 0 sparse
	}
	for i := 10_000; i < 16_000; i++ {
		ids = append(ids, uint32(i)) // chunk 0 run (1 single run!)
	}
	for i := 0; i < 10_000; i += 2 {
		ids = append(ids, uint32(ChunkSize+i)) // chunk 1 bitmap (alternating!)
	}
	// Add duplicates to verify deduplication.
	ids = append(ids, 100, 10_005, ChunkSize+4)

	bm := Build(slices.Clone(ids))
	if bm == nil || len(bm.Chunks) != 2 {
		t.Fatalf("unexpected chunk count: %+v", bm)
	}
	// Chunk 1 has 5,000 alternating elements -> must pick ChunkBitmap.
	if bm.Chunks[1].Kind != ChunkBitmap {
		t.Fatalf("expected ChunkBitmap for alternating 5k chunk, got %v", bm.Chunks[1].Kind)
	}
	// Pure run bitmap.
	var runIDs []uint32
	for i := 10; i < 500; i++ {
		runIDs = append(runIDs, uint32(i))
	}
	rb := Build(runIDs)
	if len(rb.Chunks) != 1 || rb.Chunks[0].Kind != ChunkRun {
		t.Fatalf("expected ChunkRun, got %+v", rb.Chunks)
	}
	// Verify Contains parity.
	if !rb.Contains(10) || !rb.Contains(499) || rb.Contains(9) || rb.Contains(500) {
		t.Fatalf("run Contains boundary failure")
	}
	// Verify rarest-first AndInto against set intersection.
	var sc Scratch
	var out Bitmap
	AndInto(&out, []*Bitmap{bm, rb}, &sc)
	if out.Card != 4 || !out.Contains(100) || !out.Contains(200) || !out.Contains(300) || !out.Contains(400) {
		t.Fatalf("unexpected AndInto result: card=%d", out.Card)
	}

	// Verify Arena / Span Load/Or/And/MaterializeIDsInto parity.
	var arena Arena
	sp1, runBuf := arena.AppendSorted([]uint32{1, 5, 10, 100, 70_000}, nil)
	sp2, _ := arena.AppendSorted([]uint32{5, 10, 20, 70_000, 70_005}, runBuf)
	words := (70_010 + 63) / 64
	dst := make([]uint64, words)
	tmp := make([]uint64, words)
	arena.LoadSpanBitmap(sp1, dst)
	arena.AndSpanBitmap(sp2, dst, tmp)
	got := MaterializeIDsInto(dst, 70_010, nil)
	if !slices.Equal(got, []uint32{5, 10, 70_000}) {
		t.Fatalf("Arena AndSpanBitmap got %v, want [5 10 70000]", got)
	}
	arena.OrSpanBitmap(sp2, dst)
	gotOr := MaterializeIDsInto(dst, 70_010, nil)
	if !slices.Equal(gotOr, []uint32{5, 10, 20, 70_000, 70_005}) {
		t.Fatalf("Arena OrSpanBitmap got %v", gotOr)
	}

	// Verify AppendSorted and SetSorted deduplicate sorted duplicate inputs.
	dupArr := []uint32{1, 1, 5, 5, 5, 9, 100, 100, 70_000, 70_000}
	spDup, _ := arena.AppendSorted(dupArr, runBuf)
	if spDup.Card != 5 {
		t.Fatalf("AppendSorted dup card = %d, want 5", spDup.Card)
	}
	var dupBM Bitmap
	dupBM.SetSorted(dupArr, nil)
	if dupBM.Card != 5 {
		t.Fatalf("SetSorted dup card = %d, want 5", dupBM.Card)
	}
	wireDup, err := dupBM.MarshalAppend(nil)
	if err != nil {
		t.Fatalf("MarshalAppend dupBM: %v", err)
	}
	if _, err := Unmarshal(wireDup); err != nil {
		t.Fatalf("Unmarshal dupBM: %v", err)
	}
}

func TestBitmapCodecFailClosed(t *testing.T) {
	var ids []uint32
	for i := 0; i < 100; i++ {
		ids = append(ids, uint32(i))
	}
	for i := 0; i < 9000; i += 2 {
		ids = append(ids, uint32(ChunkSize+i))
	}
	ids = append(ids, 2*ChunkSize+7, 2*ChunkSize+19)
	bm := Build(ids)
	wire, err := bm.MarshalAppend(nil)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(wire[:4], []byte("VBM1")) {
		t.Fatalf("bad magic %q", wire[:4])
	}
	bm2, err := Unmarshal(wire)
	if err != nil {
		t.Fatal(err)
	}
	if bm2.Card != bm.Card {
		t.Fatalf("card mismatch: got %d want %d", bm2.Card, bm.Card)
	}
	for _, id := range ids {
		if !bm2.Contains(id) {
			t.Fatalf("missing id=%d after round-trip", id)
		}
	}
	for _, cut := range []int{0, 1, 16, vbmHdrLen - 1, vbmHdrLen, len(wire) - 1} {
		dst := Build([]uint32{1, 2, 3})
		if err := UnmarshalInto(wire[:cut], dst); err == nil {
			t.Fatalf("expected error on truncation len=%d", cut)
		}
		if dst.Card != 0 || len(dst.Chunks) != 0 {
			t.Fatalf("truncation len=%d left partial state card=%d chunks=%d", cut, dst.Card, len(dst.Chunks))
		}
	}
	if _, err := Unmarshal(append(slices.Clone(wire), 0)); err == nil {
		t.Fatalf("expected error on trailing byte")
	}
	for _, pos := range []int{0, 4, 5, 8, 12, 28, len(wire) - 1} {
		bad := slices.Clone(wire)
		bad[pos] ^= 1
		if _, err := Unmarshal(bad); err == nil {
			t.Fatalf("expected error on bit-flip at %d", pos)
		}
	}
	// Forged CRC with mismatched total cardinality.
	forged := slices.Clone(wire)
	binary.LittleEndian.PutUint32(forged[8:12], bm.Card+1)
	crcOff := len(forged) - vbmTrailerLen
	binary.LittleEndian.PutUint32(forged[crcOff:], crc32.Checksum(forged[:crcOff], vbmCRCTable))
	if _, err := Unmarshal(forged); err == nil {
		t.Fatalf("expected error on forged CRC card mismatch")
	}

	reseedCRC := func(frame []byte) []byte {
		off := len(frame) - vbmTrailerLen
		binary.LittleEndian.PutUint32(frame[off:], crc32.Checksum(frame[:off], vbmCRCTable))
		return frame
	}
	buildSingleChunk := func(kind ChunkKind, cCard uint32, arr []uint16, runs []uint32) []byte {
		total := vbmHdrLen + vbmChunkLen + len(arr)*2 + len(runs)*4 + vbmTrailerLen
		buf := make([]byte, total)
		buf[0], buf[1], buf[2], buf[3], buf[4] = vbmMagic0, vbmMagic1, vbmMagic2, vbmMagic3, vbmVersion
		binary.LittleEndian.PutUint32(buf[8:12], cCard)
		binary.LittleEndian.PutUint32(buf[12:16], 1)
		binary.LittleEndian.PutUint32(buf[16:20], uint32(len(arr)))
		binary.LittleEndian.PutUint32(buf[24:28], uint32(len(runs)))
		pos := vbmHdrLen
		buf[pos+2] = byte(kind)
		binary.LittleEndian.PutUint32(buf[pos+4:pos+8], cCard)
		if kind == ChunkArray {
			binary.LittleEndian.PutUint32(buf[pos+12:pos+16], uint32(len(arr)))
		} else {
			binary.LittleEndian.PutUint32(buf[pos+12:pos+16], uint32(len(runs)))
		}
		pos += vbmChunkLen
		for _, v := range arr {
			binary.LittleEndian.PutUint16(buf[pos:pos+2], v)
			pos += 2
		}
		for _, v := range runs {
			binary.LittleEndian.PutUint32(buf[pos:pos+4], v)
			pos += 4
		}
		return reseedCRC(buf)
	}

	// Crafted valid-CRC frames that would previously panic or corrupt lookups.
	crafted := []struct {
		name  string
		frame []byte
	}{
		{"run_out_of_range", buildSingleChunk(ChunkRun, 1, nil, []uint32{0xFFFFFFFF})},
		{"run_overlapping", buildSingleChunk(ChunkRun, 12, nil, []uint32{10 | (5 << 16), 12 | (5 << 16)})},
		{"run_unsorted", buildSingleChunk(ChunkRun, 6, nil, []uint32{20 | (2 << 16), 5 | (2 << 16)})},
		{"run_card_mismatch", buildSingleChunk(ChunkRun, 99, nil, []uint32{10 | (5 << 16)})},
		{"array_card_mismatch", buildSingleChunk(ChunkArray, 5, []uint16{1, 2, 3}, nil)},
		{"array_unsorted", buildSingleChunk(ChunkArray, 3, []uint16{1, 5, 3}, nil)},
		{"array_duplicate", buildSingleChunk(ChunkArray, 3, []uint16{1, 5, 5}, nil)},
	}
	for _, tc := range crafted {
		dst := Build([]uint32{1, 2, 3})
		if err := UnmarshalInto(tc.frame, dst); err == nil {
			t.Fatalf("%s: expected ErrCorrupt, got nil", tc.name)
		}
		if dst.Card != 0 || len(dst.Chunks) != 0 {
			t.Fatalf("%s: failed UnmarshalInto left partial state card=%d chunks=%d", tc.name, dst.Card, len(dst.Chunks))
		}
	}
}

func TestBitmapZeroAllocsWarm(t *testing.T) {
	a := Build([]uint32{1, 3, 5, 7, 100, 1000, 70_000})
	b := Build([]uint32{3, 7, 100, 200, 70_000})
	var sc Scratch
	var out Bitmap
	wire, err := a.MarshalAppend(nil)
	if err != nil {
		t.Fatal(err)
	}
	var dec Bitmap
	for _, tc := range []struct {
		name string
		fn   func()
	}{
		{"Contains", func() { _ = a.Contains(100) }},
		{"AndInto", func() { AndInto(&out, []*Bitmap{a, b}, &sc) }},
		{"MarshalAppend", func() { wire, _ = a.MarshalAppend(wire[:0]) }},
		{"UnmarshalInto", func() { _ = UnmarshalInto(wire, &dec) }},
	} {
		for range 5 {
			tc.fn()
		}
		if allocs := testing.AllocsPerRun(100, tc.fn); allocs != 0 {
			t.Fatalf("%s warm allocs = %.2f, want 0", tc.name, allocs)
		}
	}
}
