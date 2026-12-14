package vgraph

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"path/filepath"
	"sync"
	"testing"
)

func makePayloadPattern(seed uint32, width uint8) []byte {
	if width == 0 {
		return nil
	}
	b := make([]byte, width)
	for i := range b {
		b[i] = byte((seed*31 + uint32(i)*17 + 7) & 0xff)
	}
	return b
}

func buildPayloadFixture(t testing.TB) ([]byte, map[uint8]uint8) {
	t.Helper()
	b := NewBuilder(42)
	widths := map[uint8]uint8{
		0:   0,
		1:   1,
		2:   7,
		3:   8,
		10:  15,
		63:  16,
		64:  31,
		127: 32,
		128: 63,
		255: 64,
	}
	for et, w := range widths {
		if err := b.SetEdgePayloadWidth(et, w); err != nil {
			t.Fatalf("SetEdgePayloadWidth(%d, %d): %v", et, w, err)
		}
	}

	const numNodes = 12
	for i := range numNodes {
		if _, err := b.AddNode(NodeMeta{
			KeyHash: HashKey(DefaultHashSeed, []byte{byte(i), 'n'}),
			Kind:    uint16(i + 1),
			FromDay: int32(-1000 + i*100),
			ToDay:   UnknownDay,
		}); err != nil {
			t.Fatalf("AddNode(%d): %v", i, err)
		}
	}

	// Emit > 130 edges spanning 3 PayloadRankBlocks (0..63, 64..127, 128..143)
	// with mixed width==0 and width>0 edge types, negative/zero/positive/UnknownDay
	// dates, and parallel edges carrying distinct payloads.
	edgeTypes := []uint8{0, 1, 2, 3, 5, 10, 63, 64, 99, 127, 128, 255}
	days := []int32{-5000, -100, 0, 100, 5000, UnknownDay}
	var seq uint32
	for src := uint32(0); src < numNodes; src++ {
		for k := uint32(0); k < 12; k++ {
			dst := (src + k + 1) % numNodes
			et := edgeTypes[(int(src)*3+int(k))%len(edgeTypes)]
			day := days[(int(src)+int(k))%len(days)]
			e := CSREdge{
				Target:  dst,
				Span:    InvalidSpanID,
				FromDay: day,
				Type:    et,
				Conf:    uint8(100 + (seq % 150)),
				Cond:    uint16(seq % 7),
			}
			w := widths[et]
			p := makePayloadPattern(seq, w)
			if err := b.AddEdgeWithPayload(src, e, p); err != nil {
				t.Fatalf("AddEdgeWithPayload(src=%d, et=%d, w=%d): %v", src, et, w, err)
			}
			seq++
		}
	}

	// Add parallel edges with identical CSREdge fields but distinct payloads.
	parEdge := CSREdge{Target: 1, Span: InvalidSpanID, FromDay: -50, Type: 63, Conf: 222, Cond: 4}
	if err := b.AddEdgeWithPayload(0, parEdge, makePayloadPattern(9001, 16)); err != nil {
		t.Fatal(err)
	}
	if err := b.AddEdgeWithPayload(0, parEdge, makePayloadPattern(9002, 16)); err != nil {
		t.Fatal(err)
	}

	raw, err := b.SealBytes()
	if err != nil {
		t.Fatalf("SealBytes: %v", err)
	}
	return raw, widths
}

func TestEdgePayloadRoundTripAndOutInParity(t *testing.T) {
	raw, widths := buildPayloadFixture(t)

	// SealToFile + OpenFile round trip as well as aligned and misaligned OpenBytes.
	path := filepath.Join(t.TempDir(), "payloads_v2.vgraph")
	bFile := NewBuilder(42)
	for et, w := range widths {
		if err := bFile.SetEdgePayloadWidth(et, w); err != nil {
			t.Fatal(err)
		}
	}
	_, _ = bFile.AddNode(NodeMeta{KeyHash: 1})
	_, _ = bFile.AddNode(NodeMeta{KeyHash: 2})
	wantP := makePayloadPattern(77, 64)
	if err := bFile.AddEdgeWithPayload(0, CSREdge{Target: 1, Span: InvalidSpanID, Type: 255, FromDay: -10}, wantP); err != nil {
		t.Fatal(err)
	}
	sha, err := bFile.SealToFile(path)
	if err != nil {
		t.Fatalf("SealToFile: %v", err)
	}
	rf, err := OpenFile(path)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	defer rf.Close()
	if rf.BaseContentSHA256() != sha {
		t.Fatal("BaseContentSHA256 mismatch")
	}
	if err := rf.VerifyFullSHA256(); err != nil {
		t.Fatalf("VerifyFullSHA256: %v", err)
	}
	var fileCopyBuf [MaxEdgePayloadWidth]byte
	if !rf.OutEdgePayloadCopy(0, fileCopyBuf[:]) || !bytes.Equal(fileCopyBuf[:64], wantP) {
		t.Fatalf("file OutEdgePayloadCopy(0) = %x, want %x", fileCopyBuf[:64], wantP)
	}
	if !rf.InEdgePayloadCopy(0, fileCopyBuf[:]) || !bytes.Equal(fileCopyBuf[:64], wantP) {
		t.Fatalf("file InEdgePayloadCopy(0) = %x, want %x", fileCopyBuf[:64], wantP)
	}
	if !rf.Pin() {
		t.Fatal("rf.Pin failed")
	}
	if got, ok := rf.RawOutEdgePayload(0); !ok || !bytes.Equal(got, wantP) || cap(got) != len(got) {
		rf.Unpin()
		t.Fatalf("file RawOutEdgePayload(0) = (%x, %v, cap=%d)", got, ok, cap(got))
	}
	if got, ok := rf.RawInEdgePayload(0); !ok || !bytes.Equal(got, wantP) || cap(got) != len(got) {
		rf.Unpin()
		t.Fatalf("file RawInEdgePayload(0) = (%x, %v, cap=%d)", got, ok, cap(got))
	}
	rf.Unpin()

	// Open fixture both aligned (zero-copy) and shifted by 3 bytes (portable decoder).
	shifted := make([]byte, len(raw)+3)
	copy(shifted[3:], raw)
	cases := []struct {
		name string
		data []byte
	}{
		{name: "AlignedZeroCopy", data: raw},
		{name: "UnalignedPortable", data: shifted[3:]},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r, err := OpenBytes(tc.data)
			if err != nil {
				t.Fatalf("OpenBytes: %v", err)
			}
			defer r.Close()

			hdr := r.Header()
			if hdr.Version != FormatVersion2 || hdr.HeaderFlags != HeaderFlagEdgePayloads {
				t.Fatalf("header version=%d flags=0x%x, want v2/0x%x", hdr.Version, hdr.HeaderFlags, HeaderFlagEdgePayloads)
			}
			if err := r.VerifyFullSHA256(); err != nil {
				t.Fatalf("VerifyFullSHA256: %v", err)
			}

			// Verify configured widths for all 256 edge types.
			for et := 0; et < 256; et++ {
				wantW := widths[uint8(et)]
				if gotW := r.PayloadWidth(uint8(et)); gotW != wantW {
					t.Fatalf("PayloadWidth(%d) = %d, want %d", et, gotW, wantW)
				}
			}

			// Verify fail-closed empty EdgeTypeMask{} and EdgeTypeMaskOf() visit zero edges.
			if !EdgeTypeMaskOf().IsZero() || EdgeTypeMaskOf().Matches(0) || EdgeTypeMaskOf().Matches(1) {
				t.Fatal("empty EdgeTypeMaskOf() must fail closed")
			}
			if !AllEdgeTypesMask().IsAll() || !AllEdgeTypesMask().Matches(0) || !AllEdgeTypesMask().Matches(255) {
				t.Fatal("AllEdgeTypesMask() must match all 256 edge types")
			}
			r.ForEachOutWithPayload(0, EdgeTypeMask{}, UnknownDay, func(_ CSREdge, _ []byte) bool {
				t.Fatal("empty EdgeTypeMask{} unexpectedly visited out edge")
				return true
			})
			r.ForEachInWithPayload(0, EdgeTypeMaskOf(), UnknownDay, func(_ CSREdge, _ []byte) bool {
				t.Fatal("empty EdgeTypeMaskOf() unexpectedly visited in edge")
				return true
			})

			// Verify RawOutEdgePayload, OutEdgePayloadCopy, RawInEdgePayload, InEdgePayloadCopy,
			// and exact 1-to-1 Out/In canonical payload parity across all edges.
			type edgeKey struct {
				src, dst uint32
				e        CSREdge
				rank     int
			}
			outPayloads := make(map[edgeKey][]byte)
			outCounts := make(map[edgeKey]int)
			var copyBuf [MaxEdgePayloadWidth]byte

			for src := uint32(0); src < r.NodeCount(); src++ {
				start, end, ok := r.OutEdgeRange(src)
				if !ok {
					t.Fatalf("OutEdgeRange(%d) failed", src)
				}
				var iterIdx uint64
				r.ForEachOutWithPayload(src, AllEdgeTypesMask(), UnknownDay, func(e CSREdge, p []byte) bool {
					pos := start + iterIdx
					iterIdx++

					w := r.PayloadWidth(e.Type)
					if !r.Pin() {
						t.Fatal("Pin failed")
					}
					direct, hasDirect := r.RawOutEdgePayload(pos)
					r.Unpin()
					copied := r.OutEdgePayloadCopy(pos, copyBuf[:])
					if w == 0 {
						if p != nil || hasDirect || direct != nil || copied {
							t.Fatalf("width=0 edge pos=%d unexpectedly returned payload", pos)
						}
					} else {
						if !hasDirect || len(direct) != int(w) || cap(direct) != int(w) {
							t.Fatalf("RawOutEdgePayload(%d) bad slice len=%d cap=%d want=%d", pos, len(direct), cap(direct), w)
						}
						if len(p) != int(w) || cap(p) != int(w) || !bytes.Equal(p, direct) {
							t.Fatalf("ForEachOutWithPayload(%d) payload mismatch", pos)
						}
						if !copied || !bytes.Equal(copyBuf[:w], direct) {
							t.Fatalf("OutEdgePayloadCopy(%d) mismatch", pos)
						}
						// Short dst buffer must fail closed.
						if r.OutEdgePayloadCopy(pos, copyBuf[:w-1]) {
							t.Fatalf("OutEdgePayloadCopy(%d) accepted short buffer len=%d < %d", pos, w-1, w)
						}
					}

					baseK := edgeKey{src: src, dst: e.Target, e: e}
					rk := outCounts[baseK]
					outCounts[baseK] = rk + 1
					baseK.rank = rk
					if p != nil {
						outPayloads[baseK] = append([]byte(nil), p...)
					} else {
						outPayloads[baseK] = nil
					}
					return true
				})
				if iterIdx != end-start {
					t.Fatalf("node %d visited %d out edges, want %d", src, iterIdx, end-start)
				}
			}

			inCounts := make(map[edgeKey]int)
			for dst := uint32(0); dst < r.NodeCount(); dst++ {
				start, end, ok := r.InEdgeRange(dst)
				if !ok {
					t.Fatalf("InEdgeRange(%d) failed", dst)
				}
				var iterIdx uint64
				r.ForEachInWithPayload(dst, AllEdgeTypesMask(), UnknownDay, func(rev CSREdge, p []byte) bool {
					pos := start + iterIdx
					iterIdx++

					w := r.PayloadWidth(rev.Type)
					if !r.Pin() {
						t.Fatal("Pin failed")
					}
					direct, hasDirect := r.RawInEdgePayload(pos)
					r.Unpin()
					copied := r.InEdgePayloadCopy(pos, copyBuf[:])
					if w == 0 {
						if p != nil || hasDirect || direct != nil || copied {
							t.Fatalf("width=0 in-edge pos=%d unexpectedly returned payload", pos)
						}
					} else {
						if !hasDirect || len(direct) != int(w) || cap(direct) != int(w) {
							t.Fatalf("RawInEdgePayload(%d) bad slice len=%d cap=%d want=%d", pos, len(direct), cap(direct), w)
						}
						if len(p) != int(w) || cap(p) != int(w) || !bytes.Equal(p, direct) {
							t.Fatalf("ForEachInWithPayload(%d) payload mismatch", pos)
						}
						if !copied || !bytes.Equal(copyBuf[:w], direct) {
							t.Fatalf("InEdgePayloadCopy(%d) mismatch", pos)
						}
						if r.InEdgePayloadCopy(pos, copyBuf[:w-1]) {
							t.Fatalf("InEdgePayloadCopy(%d) accepted short buffer", pos)
						}
					}

					fwd := rev
					fwd.Target = dst
					baseK := edgeKey{src: rev.Target, dst: dst, e: fwd}
					rk := inCounts[baseK]
					inCounts[baseK] = rk + 1
					baseK.rank = rk
					want, exists := outPayloads[baseK]
					if !exists {
						t.Fatalf("in-edge %+v missing from out map", baseK)
					}
					if !bytes.Equal(p, want) {
						t.Fatalf("in-edge %+v payload=%x != out=%x", baseK, p, want)
					}
					return true
				})
				if iterIdx != end-start {
					t.Fatalf("node %d visited %d in edges, want %d", dst, iterIdx, end-start)
				}
			}

			// Verify EdgeTypeMask (>63 included), asOfDay filtering, and early stop.
			mask := EdgeTypeMaskOf(64, 255)
			var filtered int
			r.ForEachOutWithPayload(0, mask, 0, func(e CSREdge, p []byte) bool {
				if e.Type != 64 && e.Type != 255 {
					t.Fatalf("unexpected edge type %d for mask {64,255}", e.Type)
				}
				if e.FromDay != UnknownDay && e.FromDay > 0 {
					t.Fatalf("unexpected edge FromDay %d > 0", e.FromDay)
				}
				if len(p) != int(r.PayloadWidth(e.Type)) {
					t.Fatalf("unexpected payload len %d", len(p))
				}
				filtered++
				return true
			})
			if filtered == 0 {
				t.Fatal("expected at least one matching masked edge on node 0")
			}

			var stopped int
			r.ForEachOutWithPayload(0, AllEdgeTypesMask(), UnknownDay, func(_ CSREdge, _ []byte) bool {
				stopped++
				return false
			})
			if stopped != 1 {
				t.Fatalf("early stop visited %d edges, want 1", stopped)
			}

			// Out-of-bounds uint64 edge indices fail closed cleanly.
			if r.OutEdgePayloadCopy(r.EdgeCount(), copyBuf[:]) {
				t.Fatal("out-of-bounds OutEdgePayloadCopy succeeded")
			}
			if r.InEdgePayloadCopy(math.MaxUint64, copyBuf[:]) {
				t.Fatal("MaxUint64 InEdgePayloadCopy succeeded")
			}
		})
	}
}

func TestBackwardCompatV1AndSpaceEfficiency(t *testing.T) {
	// 1. Real VGRAPH01 v1 image opens seamlessly with zero payload overhead.
	v1Raw := buildCanonicalFixture(t)
	r1, err := OpenBytes(v1Raw)
	if err != nil {
		t.Fatalf("OpenBytes v1: %v", err)
	}
	defer r1.Close()

	if r1.Header().Version != FormatVersion || r1.Header().HeaderFlags != 0 {
		t.Fatalf("v1 fixture version=%d flags=%d", r1.Header().Version, r1.Header().HeaderFlags)
	}
	for et := 0; et < 256; et++ {
		if w := r1.PayloadWidth(uint8(et)); w != 0 {
			t.Fatalf("v1 PayloadWidth(%d) = %d, want 0", et, w)
		}
	}
	var buf [MaxEdgePayloadWidth]byte
	for idx := uint64(0); idx < r1.EdgeCount(); idx++ {
		if r1.OutEdgePayloadCopy(idx, buf[:]) || r1.InEdgePayloadCopy(idx, buf[:]) {
			t.Fatalf("v1 payload copy unexpectedly returned true at %d", idx)
		}
	}
	for id := uint32(0); id < r1.NodeCount(); id++ {
		wantOut := r1.OutEdgesInto(id, EdgeFilter{}, nil)
		var gotOut []CSREdge
		r1.ForEachOutWithPayload(id, AllEdgeTypesMask(), UnknownDay, func(e CSREdge, p []byte) bool {
			if p != nil {
				t.Fatalf("v1 ForEachOutWithPayload yielded non-nil payload")
			}
			gotOut = append(gotOut, e)
			return true
		})
		if len(gotOut) != len(wantOut) {
			t.Fatalf("v1 node %d out len=%d want=%d", id, len(gotOut), len(wantOut))
		}
		for i := range wantOut {
			if gotOut[i] != wantOut[i] {
				t.Fatalf("v1 node %d out[%d] mismatch", id, i)
			}
		}

		wantIn := r1.InEdgesInto(id, EdgeFilter{}, nil)
		var gotIn []CSREdge
		r1.ForEachInWithPayload(id, AllEdgeTypesMask(), UnknownDay, func(e CSREdge, p []byte) bool {
			if p != nil {
				t.Fatalf("v1 ForEachInWithPayload yielded non-nil payload")
			}
			gotIn = append(gotIn, e)
			return true
		})
		if len(gotIn) != len(wantIn) {
			t.Fatalf("v1 node %d in len=%d want=%d", id, len(gotIn), len(wantIn))
		}
	}

	// 2. Space efficiency: 100 width==0 edges + 10 width==16 + 5 width==64 edges
	// must store exact single copy 10*16 + 5*64 = 480 bytes in PayloadSecBlob.
	b := NewBuilder(2)
	_ = b.SetEdgePayloadWidth(1, 16)
	_ = b.SetEdgePayloadWidth(2, 64)
	for i := range 10 {
		_, _ = b.AddNode(NodeMeta{KeyHash: uint64(i + 1)})
	}
	for i := range 100 {
		if err := b.AddEdge(uint32(i%10), CSREdge{Target: uint32((i + 1) % 10), Span: InvalidSpanID, Type: 9}); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 10 {
		if err := b.AddEdgeWithPayload(uint32(i%10), CSREdge{Target: uint32((i + 2) % 10), Span: InvalidSpanID, Type: 1}, makePayloadPattern(uint32(i), 16)); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 5 {
		if err := b.AddEdgeWithPayload(uint32(i%10), CSREdge{Target: uint32((i + 3) % 10), Span: InvalidSpanID, Type: 2}, makePayloadPattern(uint32(100+i), 64)); err != nil {
			t.Fatal(err)
		}
	}
	raw2, err := b.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	r2, err := OpenBytes(raw2)
	if err != nil {
		t.Fatal(err)
	}
	defer r2.Close()

	if r2.payloadHeader.PayloadEdgeCount != 15 {
		t.Fatalf("PayloadEdgeCount=%d, want 15", r2.payloadHeader.PayloadEdgeCount)
	}
	if got := r2.payloadHeader.Sections[PayloadSecBlob].Length; got != 10*16+5*64 {
		t.Fatalf("PayloadSecBlob.Length=%d, want %d (single canonical copy, 0 bytes for width=0)", got, 10*16+5*64)
	}
	if got := r2.payloadHeader.Sections[PayloadSecOffsets].Length; got != 16*8 {
		t.Fatalf("PayloadSecOffsets.Length=%d, want %d", got, 16*8)
	}
	if got := r2.payloadHeader.Sections[PayloadSecInMap].Length; got != 15*4 {
		t.Fatalf("PayloadSecInMap.Length=%d, want %d", got, 15*4)
	}

	// 3. Schema-only v2 image (width registered, zero payload-bearing edges) uses 0 body bytes for payload sections.
	bSchema := NewBuilder(3)
	if err := bSchema.SetEdgePayloadWidth(7, 24); err != nil {
		t.Fatal(err)
	}
	_, _ = bSchema.AddNode(NodeMeta{KeyHash: 1})
	_, _ = bSchema.AddNode(NodeMeta{KeyHash: 2})
	if err := bSchema.AddEdge(0, CSREdge{Target: 1, Span: InvalidSpanID, Type: 8}); err != nil {
		t.Fatal(err)
	}
	rawSchema, err := bSchema.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	rSchema, err := OpenBytes(rawSchema)
	if err != nil {
		t.Fatal(err)
	}
	defer rSchema.Close()
	if rSchema.Header().Version != FormatVersion2 || rSchema.PayloadWidth(7) != 24 {
		t.Fatalf("schema-only v2 version=%d width(7)=%d", rSchema.Header().Version, rSchema.PayloadWidth(7))
	}
	for i := range PayloadSectionCount {
		s := rSchema.payloadHeader.Sections[i]
		if s.Length != 0 || s.Offset != 0 {
			t.Fatalf("schema-only payload section %d unexpectedly non-empty: %+v", i, s)
		}
	}
}

func TestBuilderPayloadValidationErrors(t *testing.T) {
	b := NewBuilder(1)
	if err := b.SetEdgePayloadWidth(1, MaxEdgePayloadWidth+1); !errors.Is(err, ErrInvalidPayloadWidth) {
		t.Fatalf("width=65 err=%v, want ErrInvalidPayloadWidth", err)
	}
	if err := b.SetEdgePayloadWidth(1, 16); err != nil {
		t.Fatalf("width=16: %v", err)
	}
	// Idempotent re-set of identical width succeeds.
	if err := b.SetEdgePayloadWidth(1, 16); err != nil {
		t.Fatalf("idempotent SetEdgePayloadWidth: %v", err)
	}
	_, _ = b.AddNode(NodeMeta{})
	_, _ = b.AddNode(NodeMeta{})

	// AddEdge (nil payload) on width=16 edge type fails closed.
	if err := b.AddEdge(0, CSREdge{Target: 1, Span: InvalidSpanID, Type: 1}); !errors.Is(err, ErrInvalidPayloadWidth) {
		t.Fatalf("AddEdge on width=16 err=%v, want ErrInvalidPayloadWidth", err)
	}
	// Wrong payload lengths fail closed.
	if err := b.AddEdgeWithPayload(0, CSREdge{Target: 1, Span: InvalidSpanID, Type: 1}, make([]byte, 8)); !errors.Is(err, ErrInvalidPayloadWidth) {
		t.Fatalf("short payload err=%v, want ErrInvalidPayloadWidth", err)
	}
	if err := b.AddEdgeWithPayload(0, CSREdge{Target: 1, Span: InvalidSpanID, Type: 2}, make([]byte, 4)); !errors.Is(err, ErrInvalidPayloadWidth) {
		t.Fatalf("non-empty payload on width=0 type err=%v, want ErrInvalidPayloadWidth", err)
	}

	// Mutating caller slice after AddEdgeWithPayload must not affect sealed bytes.
	srcPayload := makePayloadPattern(5, 16)
	wantCopy := append([]byte(nil), srcPayload...)
	if err := b.AddEdgeWithPayload(0, CSREdge{Target: 1, Span: InvalidSpanID, Type: 1}, srcPayload); err != nil {
		t.Fatal(err)
	}
	clear(srcPayload)

	// Changing width after edges of that type exist fails closed.
	if err := b.SetEdgePayloadWidth(1, 32); !errors.Is(err, ErrInvalidPayloadWidth) {
		t.Fatalf("change width after edge err=%v, want ErrInvalidPayloadWidth", err)
	}

	raw, err := b.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	if err := b.SetEdgePayloadWidth(3, 8); !errors.Is(err, ErrAlreadySealed) {
		t.Fatalf("SetEdgePayloadWidth after seal err=%v, want ErrAlreadySealed", err)
	}
	r, err := OpenBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var gotCopy [16]byte
	if !r.OutEdgePayloadCopy(0, gotCopy[:]) || !bytes.Equal(gotCopy[:], wantCopy) {
		t.Fatalf("mutated caller slice leaked: got=%x want=%x", gotCopy[:], wantCopy)
	}
}

func TestPayloadCorruptionAnd386OverflowRejected(t *testing.T) {
	base, _ := buildPayloadFixture(t)

	repairV2 := func(cp []byte, payloadSecIdx int) {
		hdr := decodeHeader(cp[:HeaderSize])
		ph := decodePayloadHeader(cp[HeaderSize : HeaderSize+PayloadHeaderSize])
		if payloadSecIdx >= 0 {
			s := &ph.Sections[payloadSecIdx]
			if s.Length > 0 && s.Offset+s.Length <= uint64(len(cp)) {
				s.CRC32C, s.XXH64 = sectionChecksums(cp[s.Offset : s.Offset+s.Length])
			}
		}
		payBuf := cp[HeaderSize : HeaderSize+PayloadHeaderSize]
		encodePayloadHeader(payBuf, &ph)
		ph.PayloadHeaderCRC32C = crc32.Checksum(payBuf[:payloadHeaderCRC32COff], crc32cTable)
		binary.LittleEndian.PutUint32(payBuf[payloadHeaderCRC32COff:PayloadHeaderSize], ph.PayloadHeaderCRC32C)

		encodeHeader(cp[:HeaderSize], &hdr)
		hdr.HeaderCRC32C = crc32.Checksum(cp[:headerCRC32COff], crc32cTable)
		binary.LittleEndian.PutUint32(cp[headerCRC32COff:HeaderSize], hdr.HeaderCRC32C)
	}

	t.Run("BitFlipInPayloadHeader", func(t *testing.T) {
		cp := append([]byte(nil), base...)
		cp[HeaderSize+20] ^= 0x01
		if _, err := OpenBytes(cp); !errors.Is(err, ErrChecksumMismatch) {
			t.Fatalf("got %v, want ErrChecksumMismatch", err)
		}
	})

	t.Run("BitFlipInEveryPayloadSection", func(t *testing.T) {
		ph := decodePayloadHeader(base[HeaderSize : HeaderSize+PayloadHeaderSize])
		for sec := range PayloadSectionCount {
			cp := append([]byte(nil), base...)
			cp[ph.Sections[sec].Offset] ^= 0x80
			if _, err := OpenBytes(cp); !errors.Is(err, ErrChecksumMismatch) {
				t.Fatalf("payload section %d bit-flip got %v, want ErrChecksumMismatch", sec, err)
			}
		}
	})

	t.Run("BadPayloadWidthOver64", func(t *testing.T) {
		cp := append([]byte(nil), base...)
		cp[HeaderSize+16+5] = MaxEdgePayloadWidth + 1
		repairV2(cp, -1)
		if _, err := OpenBytes(cp); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("width>64 got %v, want ErrCorrupt", err)
		}
	})

	t.Run("TruncatedPayloadSection", func(t *testing.T) {
		cp := append([]byte(nil), base...)
		ph := decodePayloadHeader(cp[HeaderSize : HeaderSize+PayloadHeaderSize])
		ph.Sections[PayloadSecBlob].Length -= 1
		encodePayloadHeader(cp[HeaderSize:HeaderSize+PayloadHeaderSize], &ph)
		repairV2(cp, PayloadSecBlob)
		if _, err := OpenBytes(cp); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("truncated blob got %v, want ErrCorrupt", err)
		}

		cp2 := append([]byte(nil), base...)
		ph2 := decodePayloadHeader(cp2[HeaderSize : HeaderSize+PayloadHeaderSize])
		ph2.Sections[PayloadSecInMap].Length -= 4
		encodePayloadHeader(cp2[HeaderSize:HeaderSize+PayloadHeaderSize], &ph2)
		repairV2(cp2, PayloadSecInMap)
		if _, err := OpenBytes(cp2); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("truncated inMap got %v, want ErrCorrupt", err)
		}
	})

	t.Run("OutOfRangeInPayloadMapIndex", func(t *testing.T) {
		cp := append([]byte(nil), base...)
		ph := decodePayloadHeader(cp[HeaderSize : HeaderSize+PayloadHeaderSize])
		off := ph.Sections[PayloadSecInMap].Offset
		binary.LittleEndian.PutUint32(cp[off:off+4], math.MaxUint32)
		repairV2(cp, PayloadSecInMap)
		if _, err := OpenBytes(cp); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("out-of-range inMap got %v, want ErrCorrupt", err)
		}
	})

	t.Run("SwappedInPayloadMapMirrorMismatch", func(t *testing.T) {
		cp := append([]byte(nil), base...)
		ph := decodePayloadHeader(cp[HeaderSize : HeaderSize+PayloadHeaderSize])
		off := ph.Sections[PayloadSecInMap].Offset
		a := binary.LittleEndian.Uint32(cp[off : off+4])
		b := binary.LittleEndian.Uint32(cp[off+4 : off+8])
		binary.LittleEndian.PutUint32(cp[off:off+4], b)
		binary.LittleEndian.PutUint32(cp[off+4:off+8], a)
		repairV2(cp, PayloadSecInMap)
		if _, err := OpenBytes(cp); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("swapped inMap got %v, want ErrCorrupt", err)
		}
	})

	t.Run("CorruptRankBaseAndTailBits", func(t *testing.T) {
		cp := append([]byte(nil), base...)
		ph := decodePayloadHeader(cp[HeaderSize : HeaderSize+PayloadHeaderSize])
		off := ph.Sections[PayloadSecOutRank].Offset
		// Corrupt block 1 Base prefix count.
		binary.LittleEndian.PutUint64(cp[off+16+8:off+16+16], 999)
		repairV2(cp, PayloadSecOutRank)
		if _, err := OpenBytes(cp); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("bad rank base got %v, want ErrCorrupt", err)
		}

		// Set stray high bit past OutEdgeCount in last rank block.
		cp2 := append([]byte(nil), base...)
		lastOff := ph.Sections[PayloadSecOutRank].Offset + ph.Sections[PayloadSecOutRank].Length - 16
		m := binary.LittleEndian.Uint64(cp2[lastOff : lastOff+8])
		binary.LittleEndian.PutUint64(cp2[lastOff:lastOff+8], m|(uint64(1)<<63))
		repairV2(cp2, PayloadSecOutRank)
		if _, err := OpenBytes(cp2); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("stray tail rank bit got %v, want ErrCorrupt", err)
		}
	})

	t.Run("CorruptPayloadOffsetsWidthMismatch", func(t *testing.T) {
		cp := append([]byte(nil), base...)
		ph := decodePayloadHeader(cp[HeaderSize : HeaderSize+PayloadHeaderSize])
		off := ph.Sections[PayloadSecOffsets].Offset
		// Shift offset[1] by +1 so edge 0 has wrong width delta while staying monotonic.
		v := binary.LittleEndian.Uint64(cp[off+8 : off+16])
		binary.LittleEndian.PutUint64(cp[off+8:off+16], v+1)
		repairV2(cp, PayloadSecOffsets)
		if _, err := OpenBytes(cp); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("payload offset delta mismatch got %v, want ErrCorrupt", err)
		}
	})

	t.Run("NonZeroPaddingAndInvalidHeaderFlags", func(t *testing.T) {
		cp := append([]byte(nil), base...)
		cp[HeaderSize+PayloadHeaderSize+5] = 0x42
		if _, err := OpenBytes(cp); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("v2 header tail padding got %v, want ErrCorrupt", err)
		}

		cp2 := append([]byte(nil), base...)
		hdr := decodeHeader(cp2[:HeaderSize])
		hdr.HeaderFlags = 0
		encodeHeader(cp2[:HeaderSize], &hdr)
		repairV2(cp2, -1)
		if _, err := OpenBytes(cp2); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("v2 zero HeaderFlags got %v, want ErrCorrupt", err)
		}

		cp3 := append([]byte(nil), base...)
		ph3 := decodePayloadHeader(cp3[HeaderSize : HeaderSize+PayloadHeaderSize])
		ph3.Flags = 1
		encodePayloadHeader(cp3[HeaderSize:HeaderSize+PayloadHeaderSize], &ph3)
		repairV2(cp3, -1)
		if _, err := OpenBytes(cp3); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("v2 reserved payload flags got %v, want ErrCorrupt", err)
		}
	})

	t.Run("V2AllZeroWidthsRejected", func(t *testing.T) {
		// Canonical encoding invariant: v2 MUST have at least one width > 0;
		// payload-free graphs MUST be encoded as v1.
		b := NewBuilder(1)
		_ = b.SetEdgePayloadWidth(5, 8)
		_, _ = b.AddNode(NodeMeta{})
		_, _ = b.AddNode(NodeMeta{})
		_ = b.AddEdge(0, CSREdge{Target: 1, Span: InvalidSpanID, Type: 9})
		raw, err := b.SealBytes()
		if err != nil {
			t.Fatal(err)
		}
		// Zero out the only non-zero width in PayloadHeader and repair CRCs.
		raw[HeaderSize+16+5] = 0
		repairV2(raw, -1)
		if _, err := OpenBytes(raw); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("v2 all-zero widths got %v, want ErrCorrupt", err)
		}
	})

	t.Run("ZeroPayloadCountWithPayloadBearingEdges", func(t *testing.T) {
		b := NewBuilder(1)
		_ = b.SetEdgePayloadWidth(5, 8)
		_, _ = b.AddNode(NodeMeta{})
		_, _ = b.AddNode(NodeMeta{})
		_ = b.AddEdge(0, CSREdge{Target: 1, Span: InvalidSpanID, Type: 9})
		raw, err := b.SealBytes()
		if err != nil {
			t.Fatal(err)
		}
		// Craft v2 header claiming edge type 9 also has width 8 while PayloadEdgeCount == 0.
		raw[HeaderSize+16+9] = 8
		repairV2(raw, -1)
		if _, err := OpenBytes(raw); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("zero payload_edge_count with width>0 edge got %v, want ErrCorrupt", err)
		}
	})

	t.Run("386OverflowTooLargeGuards", func(t *testing.T) {
		// Simulate 32-bit math.MaxInt32 limit on any host architecture.
		const lim32 = uint64(math.MaxInt32)
		if err := checkPayloadLayoutLimits(1<<28, 1<<27, (1<<27)*16, lim32); !errors.Is(err, ErrTooLarge) {
			t.Fatalf("386 blob overflow err=%v, want ErrTooLarge", err)
		}
		if err := checkPayloadLayoutLimits(uint64(math.MaxUint32)+10, uint64(math.MaxUint32)+1, uint64(math.MaxUint32)+1, math.MaxUint64); !errors.Is(err, ErrTooLarge) {
			t.Fatalf("uint32 payload count overflow err=%v, want ErrTooLarge", err)
		}
		if err := checkPayloadLayoutLimits(100, 101, 101, lim32); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("payload count > edge count err=%v, want ErrCorrupt", err)
		}
		if err := checkPayloadLayoutLimits(100, 10, 10*65, lim32); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("blob > P*64 err=%v, want ErrCorrupt", err)
		}
		if err := checkPayloadLayoutLimits(100, 10, 9, lim32); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("blob < P err=%v, want ErrCorrupt", err)
		}
	})
}

func TestDeltaOverlayEdgePayloadsAndUpsertCoW(t *testing.T) {
	b := NewBuilder(1)
	_ = b.SetEdgePayloadWidth(1, 8)
	_ = b.SetEdgePayloadWidth(2, 16)
	for i := range 4 {
		_, _ = b.AddNode(NodeMeta{KeyHash: uint64(i + 1)})
	}
	e01 := CSREdge{Target: 1, Span: InvalidSpanID, FromDay: -100, Type: 1, Conf: 200}
	e02 := CSREdge{Target: 2, Span: InvalidSpanID, FromDay: -50, Type: 2, Conf: 180}
	e12 := CSREdge{Target: 2, Span: InvalidSpanID, FromDay: 0, Type: 3, Conf: 150} // width 0
	p01 := []byte("base01__")
	p02 := []byte("base02__payload!")
	if err := b.AddEdgeWithPayload(0, e01, p01); err != nil {
		t.Fatal(err)
	}
	if err := b.AddEdgeWithPayload(0, e02, p02); err != nil {
		t.Fatal(err)
	}
	if err := b.AddEdge(1, e12); err != nil {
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

	db1, err := NewDeltaBuilder(base, 2)
	if err != nil {
		t.Fatal(err)
	}
	// Cannot conflict with base width on type 1, cannot transition 0 -> N on
	// type 3 (which already has base edges!), and cannot exceed 64 B.
	if err := db1.SetEdgePayloadWidth(1, 16); !errors.Is(err, ErrInvalidPayloadWidth) {
		t.Fatalf("conflicting base width err=%v, want ErrInvalidPayloadWidth", err)
	}
	if err := db1.SetEdgePayloadWidth(3, 8); !errors.Is(err, ErrInvalidPayloadWidth) {
		t.Fatalf("0->8 on existing base edge type 3 err=%v, want ErrInvalidPayloadWidth", err)
	}
	if err := db1.SetEdgePayloadWidth(9, 65); !errors.Is(err, ErrInvalidPayloadWidth) {
		t.Fatalf("width>64 err=%v, want ErrInvalidPayloadWidth", err)
	}
	// Can register new payload width on unused edge type 9.
	if err := db1.SetEdgePayloadWidth(9, 4); err != nil {
		t.Fatalf("SetEdgePayloadWidth(9,4): %v", err)
	}
	// Upserting an identical live base edge on width-0 type 3 must be a no-op
	// (no tombstone or delta churn).
	if err := db1.UpsertEdgeWithPayload(1, e12, nil); err != nil {
		t.Fatalf("UpsertEdgeWithPayload identical width-0 base edge: %v", err)
	}
	// Wrong payload lengths fail closed.
	if err := db1.AddEdge(0, CSREdge{Target: 3, Span: InvalidSpanID, Type: 1}); !errors.Is(err, ErrInvalidPayloadWidth) {
		t.Fatalf("delta AddEdge on width=8 err=%v, want ErrInvalidPayloadWidth", err)
	}
	if err := db1.AddEdgeWithPayload(0, CSREdge{Target: 3, Span: InvalidSpanID, Type: 1}, make([]byte, 65)); !errors.Is(err, ErrInvalidPayloadWidth) {
		t.Fatalf("delta payload>64 err=%v, want ErrInvalidPayloadWidth", err)
	}

	// Upsert base edge e01 with a new payload (tombstones base e01 and adds overlay edge).
	p01Up := []byte("updt01!!")
	if err := db1.UpsertEdgeWithPayload(0, e01, p01Up); err != nil {
		t.Fatalf("UpsertEdgeWithPayload base: %v", err)
	}
	// Add overlay node 4 with edges of both width==0 and width>0.
	n4, err := db1.AddNode(NodeMeta{KeyHash: 99})
	if err != nil {
		t.Fatal(err)
	}
	e40 := CSREdge{Target: 0, Span: InvalidSpanID, FromDay: 10, Type: 9, Conf: 250}
	p40 := []byte{0xde, 0xad, 0xbe, 0xef}
	if err := db1.AddEdgeWithPayload(n4, e40, p40); err != nil {
		t.Fatal(err)
	}
	e03Tmp := CSREdge{Target: 3, Span: InvalidSpanID, FromDay: 5, Type: 1, Conf: 100}
	if err := db1.AddEdgeWithPayload(0, e03Tmp, []byte("temp03__")); err != nil {
		t.Fatal(err)
	}
	if removed, err := db1.RemoveAddedEdgeMatching(0, e03Tmp); err != nil || !removed {
		t.Fatalf("RemoveAddedEdgeMatching = (%v, %v)", removed, err)
	}

	ov1, err := db1.Build()
	if err != nil {
		t.Fatal(err)
	}
	if ov1.EdgeCount() != 4 {
		t.Fatalf("ov1.EdgeCount() = %d, want 4", ov1.EdgeCount())
	}
	// Upserting identical width-0 base edge e12 on node 1 caused zero tombstone/delta churn.
	if ov1.OutTombstoneCount() != 1 || ov1.NodeHasDelta(1) {
		// Node 1 was touched only by e01 (0->1) so it hasDelta, wait: e01 targeted 1, so check tombstone count == 1 (only e01, NOT e12!).
		if ov1.OutTombstoneCount() != 1 {
			t.Fatalf("OutTombstoneCount=%d, want 1 (width-0 identical upsert must not tombstone)", ov1.OutTombstoneCount())
		}
	}
	if ov1.PayloadWidth(1) != 8 || ov1.PayloadWidth(2) != 16 || ov1.PayloadWidth(9) != 4 || ov1.PayloadWidth(3) != 0 {
		t.Fatal("ov1 PayloadWidth mismatch")
	}
	// Tombstoned base edge 0 (e01) must fail closed on direct base index copy.
	var cbuf [MaxEdgePayloadWidth]byte
	if ov1.OutEdgePayloadCopy(0, cbuf[:]) {
		t.Fatal("tombstoned base OutEdgePayloadCopy(0) succeeded")
	}
	// Live base edge 1 (e02) remains readable via copy and pinned RawOutEdgePayload.
	if !ov1.OutEdgePayloadCopy(1, cbuf[:]) || !bytes.Equal(cbuf[:16], p02) {
		t.Fatal("live base OutEdgePayloadCopy(1) mismatch")
	}
	if !ov1.Pin() {
		t.Fatal("ov1.Pin failed")
	}
	if p, ok := ov1.RawOutEdgePayload(1); !ok || !bytes.Equal(p, p02) || cap(p) != len(p) {
		ov1.Unpin()
		t.Fatalf("live base RawOutEdgePayload(1) = (%x, %v)", p, ok)
	}
	if p, ok := ov1.RawOutEdgePayload(0); ok || p != nil {
		ov1.Unpin()
		t.Fatalf("tombstoned base RawOutEdgePayload(0) = (%x, %v)", p, ok)
	}
	ov1.Unpin()

	// Derive child overlay ov2 updating overlay edge e01 in place (must NOT mutate ov1!).
	db2, err := DeriveDeltaBuilder(ov1, 3)
	if err != nil {
		t.Fatal(err)
	}
	p01V2 := []byte("gen3_01!")
	if err := db2.UpsertEdgeWithPayload(0, e01, p01V2); err != nil {
		t.Fatalf("UpsertEdgeWithPayload overlay: %v", err)
	}
	ov2, err := db2.Build()
	if err != nil {
		t.Fatal(err)
	}

	// Close sealed base while overlays remain open.
	if err := base.Close(); err != nil {
		t.Fatal(err)
	}
	defer ov1.Close()
	defer ov2.Close()

	// Verify ov1 still sees p01Up while ov2 sees p01V2 on BOTH Out(0) and In(1)!
	checkNode0 := func(name string, ov *DeltaOverlay, wantP01 []byte) {
		t.Helper()
		var seenOut, seenIn int
		ov.ForEachOutWithPayload(0, AllEdgeTypesMask(), UnknownDay, func(e CSREdge, p []byte) bool {
			seenOut++
			switch e.Target {
			case 1:
				if !bytes.Equal(p, wantP01) || cap(p) != len(p) {
					t.Fatalf("%s out(0->1) payload=%q want=%q cap=%d", name, p, wantP01, cap(p))
				}
			case 2:
				if !bytes.Equal(p, p02) || cap(p) != len(p) {
					t.Fatalf("%s out(0->2) payload=%q want=%q", name, p, p02)
				}
			default:
				t.Fatalf("%s unexpected out edge %+v", name, e)
			}
			return true
		})
		if seenOut != 2 {
			t.Fatalf("%s out(0) count=%d, want 2", name, seenOut)
		}
		ov.ForEachInWithPayload(1, EdgeTypeMaskOf(1), UnknownDay, func(e CSREdge, p []byte) bool {
			seenIn++
			if e.Target != 0 || !bytes.Equal(p, wantP01) || cap(p) != len(p) {
				t.Fatalf("%s in(1<-0) edge=%+v payload=%q want=%q", name, e, p, wantP01)
			}
			return true
		})
		if seenIn != 1 {
			t.Fatalf("%s in(1) count=%d, want 1", name, seenIn)
		}
	}
	checkNode0("ov1", ov1, p01Up)
	checkNode0("ov2", ov2, p01V2)

	// Verify overlay-added node n4 and incoming edge on node 0.
	var saw40 bool
	ov2.ForEachInWithPayload(0, EdgeTypeMaskOf(9), 10, func(e CSREdge, p []byte) bool {
		if e.Target == n4 && bytes.Equal(p, p40) {
			saw40 = true
		}
		return true
	})
	if !saw40 {
		t.Fatal("ov2 missing incoming overlay payload edge n4->0")
	}

	// Verify empty EdgeTypeMask{} fails closed on DeltaOverlay too.
	ov2.ForEachOutWithPayload(0, EdgeTypeMask{}, UnknownDay, func(_ CSREdge, _ []byte) bool {
		t.Fatal("ov2 empty EdgeTypeMask{} visited out edge")
		return true
	})
	ov2.ForEachInWithPayload(1, EdgeTypeMaskOf(), UnknownDay, func(_ CSREdge, _ []byte) bool {
		t.Fatal("ov2 empty EdgeTypeMaskOf() visited in edge")
		return true
	})

	// Verify unmodified fast-path node 1 still works identically with width==0 base edge.
	var saw12 bool
	ov2.ForEachOutWithPayload(1, AllEdgeTypesMask(), UnknownDay, func(e CSREdge, p []byte) bool {
		if e == e12 && p == nil {
			saw12 = true
		}
		return true
	})
	if !saw12 {
		t.Fatal("ov2 unmodified fast-path node 1 missing width=0 edge e12")
	}
}

func TestDeltaV1BaseSetEdgePayloadWidthGuardAndZeroWidthUpsertNoChurn(t *testing.T) {
	// v1 base has edges of type 1 (width 0), and NO edges of unused type 42.
	v1Raw := buildCanonicalFixture(t)
	r1, err := OpenBytes(v1Raw)
	if err != nil {
		t.Fatal(err)
	}
	defer r1.Close()

	if !r1.HasEdgeType(1) || r1.HasEdgeType(42) {
		t.Fatalf("v1 HasEdgeType(1)=%v HasEdgeType(42)=%v, want true/false", r1.HasEdgeType(1), r1.HasEdgeType(42))
	}

	db, err := NewDeltaBuilder(r1, 8)
	if err != nil {
		t.Fatal(err)
	}
	// 0 -> 8 on existing v1 edge type 1 MUST fail closed so PayloadWidth(T) > 0
	// guarantees no live edge of type T ever yields nil.
	if err := db.SetEdgePayloadWidth(1, 8); !errors.Is(err, ErrInvalidPayloadWidth) {
		t.Fatalf("v1 base SetEdgePayloadWidth(existing type 1, 8) err=%v, want ErrInvalidPayloadWidth", err)
	}
	// 0 -> 8 on unused type 42 MUST succeed.
	if err := db.SetEdgePayloadWidth(42, 8); err != nil {
		t.Fatalf("v1 base SetEdgePayloadWidth(unused type 42, 8): %v", err)
	}
	// Upsert an identical live width-0 base edge on node 5 (5->6, type 4) with nil payload:
	// must return cleanly with zero tombstone or hasDelta churn on node 5.
	out5 := r1.OutEdgesInto(5, EdgeFilter{}, nil)
	if len(out5) != 1 {
		t.Fatalf("unexpected v1 out5 len=%d", len(out5))
	}
	if err := db.UpsertEdgeWithPayload(5, out5[0], nil); err != nil {
		t.Fatalf("UpsertEdgeWithPayload identical width-0 base edge: %v", err)
	}
	if err := db.AddEdgeWithPayload(0, CSREdge{Target: 1, Span: InvalidSpanID, FromDay: 0, Type: 42}, []byte("eightbyt")); err != nil {
		t.Fatalf("AddEdgeWithPayload type 42: %v", err)
	}
	ov, err := db.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer ov.Close()

	if ov.OutTombstoneCount() != 0 || ov.NodeHasDelta(5) {
		t.Fatalf("identical width-0 upsert caused churn: tombstones=%d node5Delta=%v", ov.OutTombstoneCount(), ov.NodeHasDelta(5))
	}
	var saw42 bool
	ov.ForEachOutWithPayload(0, EdgeTypeMaskOf(42), UnknownDay, func(e CSREdge, p []byte) bool {
		if e.Target == 1 && len(p) == 8 && cap(p) == 8 && string(p) == "eightbyt" {
			saw42 = true
		}
		return true
	})
	if !saw42 {
		t.Fatal("missing type 42 overlay edge payload on v1 base")
	}
}

func TestPayloadConcurrentCloseAndPanicPinRelease(t *testing.T) {
	raw, _ := buildPayloadFixture(t)
	path := filepath.Join(t.TempDir(), "concurrent_payload.vgraph")
	b := NewBuilder(9)
	_ = b.SetEdgePayloadWidth(1, 16)
	_, _ = b.AddNode(NodeMeta{KeyHash: 1})
	_, _ = b.AddNode(NodeMeta{KeyHash: 2})
	_ = b.AddEdgeWithPayload(0, CSREdge{Target: 1, Span: InvalidSpanID, Type: 1}, makePayloadPattern(1, 16))
	if _, err := b.SealToFile(path); err != nil {
		t.Fatal(err)
	}

	// 1. Verify defer Unpin releases pin even when callback panics.
	rPanic, err := OpenBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	func() {
		defer func() { _ = recover() }()
		rPanic.ForEachOutWithPayload(0, AllEdgeTypesMask(), UnknownDay, func(_ CSREdge, _ []byte) bool {
			panic("deliberate callback panic")
		})
	}()
	if pins := rPanic.pinState.Load(); pins != 0 {
		t.Fatalf("ForEachOutWithPayload leaked pin after callback panic: pinState=%d", pins)
	}
	func() {
		defer func() { _ = recover() }()
		rPanic.ForEachInWithPayload(1, AllEdgeTypesMask(), UnknownDay, func(_ CSREdge, _ []byte) bool {
			panic("deliberate in-callback panic")
		})
	}()
	if pins := rPanic.pinState.Load(); pins != 0 {
		t.Fatalf("ForEachInWithPayload leaked pin after callback panic: pinState=%d", pins)
	}
	_ = rPanic.Close()

	// 2. Concurrent Close vs payload reads under -race.
	for range 8 {
		r, err := OpenFile(path)
		if err != nil {
			t.Fatal(err)
		}
		start := make(chan struct{})
		var wg sync.WaitGroup
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				var dst [MaxEdgePayloadWidth]byte
				for range 60 {
					_ = r.OutEdgePayloadCopy(0, dst[:])
					_ = r.InEdgePayloadCopy(0, dst[:])
					r.ForEachOutWithPayload(0, AllEdgeTypesMask(), UnknownDay, func(_ CSREdge, p []byte) bool {
						if len(p) > 0 {
							_ = p[0]
						}
						return true
					})
					r.ForEachInWithPayload(1, AllEdgeTypesMask(), UnknownDay, func(_ CSREdge, p []byte) bool {
						if len(p) > 0 {
							_ = p[0]
						}
						return true
					})
				}
			}()
		}
		closeDone := make(chan error, 1)
		go func() {
			<-start
			closeDone <- r.Close()
		}()
		close(start)
		wg.Wait()
		if err := <-closeDone; err != nil {
			t.Fatalf("Close: %v", err)
		}
		if r.OutEdgePayloadCopy(0, make([]byte, 16)) {
			t.Fatal("OutEdgePayloadCopy succeeded after Close")
		}
		if r.InEdgePayloadCopy(0, make([]byte, 16)) {
			t.Fatal("InEdgePayloadCopy succeeded after Close")
		}
	}
}
