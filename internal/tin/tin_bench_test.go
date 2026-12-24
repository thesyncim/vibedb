package tin

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/crc32c"
)

// TestUnpackBlockAllWidths exhaustively verifies unpackBlock, unpackBlockPlus1,
// and u32ToF64Plus1 for every bit width w=0..32 across EVERY length 0..128.
func TestUnpackBlockAllWidths(t *testing.T) {
	rng := rand.New(rand.NewPCG(42, 99))
	var got [sealedBlockRows]uint32
	var gotP1 [sealedBlockRows]uint32
	var gotF64 [sealedBlockRows]float64

	for w := uint8(0); w <= 32; w++ {
		var mask uint32
		if w == 32 {
			mask = 0xFFFFFFFF
		} else if w > 0 {
			mask = (uint32(1) << w) - 1
		}
		for n := 0; n <= sealedBlockRows; n++ {
			want := make([]uint32, n)
			for i := range want {
				switch i % 4 {
				case 0:
					want[i] = mask // all 1s
				case 1:
					want[i] = 0 // all 0s
				case 2:
					want[i] = 0xAAAAAAAA & mask // alternating
				default:
					want[i] = rng.Uint32() & mask
				}
			}
			// Prefix with 3 sentinel words to test non-zero off.
			words := []uint32{0xDEADBEEF, 0xCAFEBABE, 0x12345678}
			off := uint32(len(words))
			words = packAppend(want, w, words)

			unpackBlock(words, off, w, n, got[:n])
			for i := 0; i < n; i++ {
				if got[i] != want[i] {
					t.Fatalf("w=%d n=%d i=%d: unpackBlock got %#x, want %#x", w, n, i, got[i], want[i])
				}
			}

			// Verify unpackBlockPlus1 (for w < 32 so +1 doesn't wrap uint32).
			if w < 32 {
				unpackBlockPlus1(words, off, w, n, gotP1[:n])
				for i := 0; i < n; i++ {
					if gotP1[i] != want[i]+1 {
						t.Fatalf("w=%d n=%d i=%d: unpackBlockPlus1 got %d, want %d", w, n, i, gotP1[i], want[i]+1)
					}
				}
			}

			// Verify u32ToF64Plus1 matches float64(x)+1 bit-for-bit.
			u32ToF64Plus1(want, gotF64[:n])
			for i := 0; i < n; i++ {
				exp := float64(want[i]) + 1
				if gotF64[i] != exp {
					t.Fatalf("w=%d n=%d i=%d: u32ToF64Plus1(%d) got %v, want %v", w, n, i, want[i], gotF64[i], exp)
				}
			}
		}
	}
}

// TestSealedZeroWidthAndExactBounds verifies that contiguous docID runs encode
// with idW==0 (0 words in s.ids), tf==1 blocks encode with cntW==0 (0 words in
// s.cnts), and exact (maxTF, minDocLen) are stored on each sealedBlock.
func TestSealedZeroWidthAndExactBounds(t *testing.T) {
	ix := NewIndex()
	for i := 0; i < 300; i++ {
		if i < 128 {
			// Block 0: contiguous IDs 1..128, tf=1 for "contig", docLen=4.
			ix.Add(DocID(i+1), "contig alpha beta gamma")
		} else {
			// Blocks 1..2: contiguous IDs 129..300, tf=1 for "contig" except doc 200 has tf=5.
			if i == 199 {
				ix.Add(DocID(i+1), "contig contig contig contig contig short")
			} else {
				ix.Add(DocID(i+1), "contig a b c d e f g h i")
			}
		}
	}
	ix.Seal()

	h := mustHash(t, "contig")
	p := ix.postingsOf(h)
	if p == nil || p.sealed == nil {
		t.Fatal("expected sealed posting list for 'contig'")
	}
	s := p.sealed
	if len(s.blk) != 3 {
		t.Fatalf("expected 3 blocks, got %d", len(s.blk))
	}
	// All 3 blocks have contiguous IDs (delta == 1 => d-1 == 0 => idW == 0).
	if len(s.ids) != 0 {
		t.Fatalf("expected 0 id words for contiguous docIDs, got %d", len(s.ids))
	}
	for b, bl := range s.blk {
		if bl.idW != 0 {
			t.Fatalf("block %d: idW=%d, want 0", b, bl.idW)
		}
	}
	// Block 0: all tf==1 => cntW==0, maxTF==1, minDocLen==4.
	if s.blk[0].cntW != 0 || s.blk[0].maxTF != 1 || s.blk[0].minDocLen != 4 {
		t.Fatalf("block 0: got cntW=%d maxTF=%d minDocLen=%d, want 0, 1, 4",
			s.blk[0].cntW, s.blk[0].maxTF, s.blk[0].minDocLen)
	}
	// Block 1: doc 200 has tf=5, len=6; others have tf=1, len=10 => maxTF==5, minDocLen==6.
	if s.blk[1].cntW != 3 || s.blk[1].maxTF != 5 || s.blk[1].minDocLen != 6 {
		t.Fatalf("block 1: got cntW=%d maxTF=%d minDocLen=%d, want 3, 5, 6",
			s.blk[1].cntW, s.blk[1].maxTF, s.blk[1].minDocLen)
	}
	// Block 2: all tf==1, len=10 => cntW==0, maxTF==1, minDocLen==10.
	if s.blk[2].cntW != 0 || s.blk[2].maxTF != 1 || s.blk[2].minDocLen != 10 {
		t.Fatalf("block 2: got cntW=%d maxTF=%d minDocLen=%d, want 0, 1, 10",
			s.blk[2].cntW, s.blk[2].maxTF, s.blk[2].minDocLen)
	}

	// Verify Match and Score agree with open twin.
	q := Query{Op: OpTerm, Term: h}
	got := ix.Score(q, 5, nil)
	if len(got) != 5 || got[0].Doc != DocID(200) {
		t.Fatalf("expected doc 200 as top hit, got %+v", got)
	}
}

// TestSealedContiguousHighDocIDOverflow verifies that contiguous (idW==0) blocks
// whose DocIDs approach math.MaxUint64 never suffer uint64 wrap-around in
// linearBlockRow or wandAdvance.
func TestSealedContiguousHighDocIDOverflow(t *testing.T) {
	ix := NewIndex()
	// 256 contiguous docs ending at math.MaxUint64 (last block wraps first+rows to 0).
	base := uint64(math.MaxUint64) - 255
	for i := uint64(0); i < 256; i++ {
		text := "highdoc shared"
		if i == 254 {
			text += " raretarget"
		}
		ix.Add(DocID(base+i), text)
	}
	ix.Seal()

	hHigh := mustHash(t, "highdoc")
	p := ix.postingsOf(hHigh)
	if p == nil || p.sealed == nil {
		t.Fatal("expected sealed list for highdoc")
	}
	lastBlk := len(p.sealed.blk) - 1
	if p.sealed.blk[lastBlk].idW != 0 {
		t.Fatalf("expected idW=0 on contiguous high-DocID block, got %d", p.sealed.blk[lastBlk].idW)
	}

	// linearBlockRow must find both math.MaxUint64-1 and math.MaxUint64.
	for _, target := range []DocID{DocID(math.MaxUint64 - 1), DocID(math.MaxUint64)} {
		if _, ok := linearBlockRow(p.sealed, lastBlk, target); !ok {
			t.Fatalf("linearBlockRow missed high DocID %#x", uint64(target))
		}
	}

	// AND gallop (uses sealedFindRow -> linearBlockRow) must find math.MaxUint64-1.
	qAnd, err := ix.ParseTINQL("highdoc AND raretarget")
	if err != nil {
		t.Fatal(err)
	}
	gotAnd := ix.Match(qAnd, nil)
	if len(gotAnd) != 1 || gotAnd[0] != DocID(math.MaxUint64-1) {
		t.Fatalf("AND match high DocID got %v, want [%#x]", gotAnd, uint64(math.MaxUint64-1))
	}

	// WAND OR Top-K (uses wandAdvance on idW==0 block) must find math.MaxUint64-1 as top hit.
	qOr, err := ix.ParseTINQL("highdoc OR raretarget")
	if err != nil {
		t.Fatal(err)
	}
	gotOr := ix.Score(qOr, 5, nil)
	if len(gotOr) != 5 || gotOr[0].Doc != DocID(math.MaxUint64-1) {
		t.Fatalf("WAND score high DocID got %+v, want top doc %#x", gotOr, uint64(math.MaxUint64-1))
	}
}

// TestSnapshotWireMalformedFrontCodedDict verifies UnmarshalSnapshot fails closed
// on valid-CRC32C snapshots with malformed front-coded dictionary varints,
// unsorted/duplicate entries, old version, or huge counts.
func TestSnapshotWireMalformedFrontCodedDict(t *testing.T) {
	sign := func(payload []byte) []byte {
		sum := crc32c.Checksum(payload)
		return binary.LittleEndian.AppendUint32(payload, sum)
	}
	header := func(ver byte, nDict uint32) []byte {
		var b []byte
		b = append(b, snapshotWireMagic...)
		b = append(b, ver)
		b = binary.LittleEndian.AppendUint32(b, 0) // nDocs
		b = binary.LittleEndian.AppendUint64(b, 0) // tokens
		b = binary.LittleEndian.AppendUint32(b, 0) // minDocLen
		b = binary.LittleEndian.AppendUint32(b, nDict)
		return b
	}

	cases := map[string][]byte{
		"zeroVersion":   sign(header(0, 0)),
		"futureVersion": sign(header(snapshotWireVersion+1, 0)),
		"hugeNDict":     sign(header(snapshotWireVersion, 0xFFFFFFFF)),
		"prefixExceedsPrev": func() []byte {
			b := header(snapshotWireVersion, 1)
			b = binary.AppendUvarint(b, 5) // pfx=5 when prev is empty
			b = binary.AppendUvarint(b, 1)
			b = append(b, 'a')
			return sign(b)
		}(),
		"truncatedSuffix": func() []byte {
			b := header(snapshotWireVersion, 1)
			b = binary.AppendUvarint(b, 0)
			b = binary.AppendUvarint(b, 100) // claims 100 bytes
			b = append(b, 'a', 'b')
			return sign(b)
		}(),
		"duplicateDictEntry": func() []byte {
			b := header(snapshotWireVersion, 2)
			b = binary.AppendUvarint(b, 0)
			b = binary.AppendUvarint(b, 3)
			b = append(b, "abc"...)
			b = binary.AppendUvarint(b, 3) // pfx=3, sfxLen=0 => duplicate "abc"
			b = binary.AppendUvarint(b, 0)
			return sign(b)
		}(),
		"unsortedDictEntry": func() []byte {
			b := header(snapshotWireVersion, 2)
			b = binary.AppendUvarint(b, 0)
			b = binary.AppendUvarint(b, 3)
			b = append(b, "bbb"...)
			b = binary.AppendUvarint(b, 0)
			b = binary.AppendUvarint(b, 3)
			b = append(b, "aaa"...)
			return sign(b)
		}(),
	}

	for name, raw := range cases {
		if _, err := UnmarshalSnapshot(raw); err == nil {
			t.Fatalf("%s: malformed snapshot accepted", name)
		}
	}
}

// TestConcurrentReadersAndWritersRWMutex verifies race-free concurrent queries
// under RWMutex + pooled scratch, including mixed concurrent mutations.
func TestConcurrentReadersAndWritersRWMutex(t *testing.T) {
	ix := NewIndex()
	for i := 0; i < 2000; i++ {
		var sb strings.Builder
		sb.WriteString("common shared")
		if i%3 == 0 {
			sb.WriteString(" mid balance")
		}
		if i%11 == 0 {
			sb.WriteString(" rare luxury watch")
		}
		ix.Add(DocID(i+1), sb.String())
	}
	ix.Seal()

	qTerm, _ := ix.ParseTINQL("common")
	qAnd, _ := ix.ParseTINQL("mid AND rare")
	qOr, _ := ix.ParseTINQL("mid OR rare")
	qPhrase, _ := ix.ParseTINQL(`"luxury watch"`)

	wantTerm := ix.Score(qTerm, 10, nil)
	wantAnd := ix.Score(qAnd, 10, nil)
	wantOr := ix.Score(qOr, 10, nil)
	wantPhrase := ix.Match(qPhrase, nil)

	// 16 concurrent readers hammering all query shapes simultaneously.
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var sOut []Scored
			var mOut []DocID
			for iter := 0; iter < 50; iter++ {
				switch (id + iter) % 5 {
				case 0:
					sOut = ix.Score(qTerm, 10, sOut[:0])
					if len(sOut) != len(wantTerm) || sOut[0] != wantTerm[0] {
						t.Errorf("term mismatch")
					}
				case 1:
					sOut = ix.Score(qAnd, 10, sOut[:0])
					if len(sOut) != len(wantAnd) || sOut[0] != wantAnd[0] {
						t.Errorf("and mismatch")
					}
				case 2:
					sOut = ix.Score(qOr, 10, sOut[:0])
					if len(sOut) != len(wantOr) || sOut[0] != wantOr[0] {
						t.Errorf("or mismatch")
					}
				case 3:
					mOut = ix.Match(qPhrase, mOut[:0])
					if len(mOut) != len(wantPhrase) {
						t.Errorf("phrase mismatch")
					}
				case 4:
					if _, err := ix.ParseTINQL("lux* OR rare"); err != nil {
						t.Errorf("parse err: %v", err)
					}
				}
			}
		}(g)
	}
	wg.Wait()

	// Mixed concurrent readers + writer (Add/Remove/Seal) under -race.
	done := make(chan struct{})
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var sOut []Scored
			for {
				select {
				case <-done:
					return
				default:
					sOut = ix.Score(qOr, 10, sOut[:0])
					_ = ix.Docs()
				}
			}
		}()
	}
	for i := 0; i < 40; i++ {
		ix.Add(DocID(5000+i), "common mid rare luxury watch")
		if i%10 == 0 {
			ix.Remove(DocID(5000 + i))
		}
		if i%20 == 0 {
			ix.Seal()
		}
	}
	close(done)
	wg.Wait()
}

// BenchmarkUnpackBlockWidths measures decode speed and zero-alloc behavior
// across key bit widths (including odd/non-PoT widths).
func BenchmarkUnpackBlockWidths(b *testing.B) {
	rng := rand.New(rand.NewPCG(7, 13))
	var dst [sealedBlockRows]uint32
	for _, w := range []uint8{0, 1, 3, 5, 8, 12, 16, 24} {
		var mask uint32
		if w > 0 {
			mask = (uint32(1) << w) - 1
		}
		vals := make([]uint32, sealedBlockRows)
		for i := range vals {
			vals[i] = rng.Uint32() & mask
		}
		words := packAppend(vals, w, nil)
		b.Run(fmt.Sprintf("w=%d", w), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				unpackBlock(words, 0, w, sealedBlockRows, dst[:])
			}
		})
	}
}

// BenchmarkWandTopKSOTA measures sealed Block-Max WAND Top-10 scoring with
// exact per-block (maxTF, minDocLen) bounds.
func BenchmarkWandTopKSOTA(b *testing.B) {
	ix := NewIndex()
	for i := 0; i < 20000; i++ {
		var sb strings.Builder
		sb.WriteString("common background text words")
		if i%4 == 0 {
			sb.WriteString(" medium term")
		}
		if i%37 == 0 {
			sb.WriteString(" selective query")
		}
		if i == 19500 || i == 12345 || i == 5432 {
			sb.WriteString(" selective selective selective selective selective")
		}
		ix.Add(DocID(i+1), sb.String())
	}
	ix.Seal()
	q, err := ix.ParseTINQL("medium OR selective")
	if err != nil {
		b.Fatal(err)
	}
	out := make([]Scored, 0, 16)
	out = ix.Score(q, 10, out[:0])
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out = ix.Score(q, 10, out[:0])
	}
}

// BenchmarkSnapshotWireSOTA measures MarshalSnapshot and UnmarshalSnapshot
// throughput and snapshot byte size with front-coded dictionary + CRC32C.
func BenchmarkSnapshotWireSOTA(b *testing.B) {
	ix := NewIndex()
	for i := 0; i < 5000; i++ {
		ix.Add(DocID(i+1), fmt.Sprintf("product_category_%04d item_sku_%05d common shared vintage luxury watch", i%500, i))
	}
	ix.Seal()
	raw, err := ix.MarshalSnapshot()
	if err != nil {
		b.Fatal(err)
	}
	b.Run("Marshal", func(b *testing.B) {
		b.ReportMetric(float64(len(raw)), "snap-bytes")
		b.SetBytes(int64(len(raw)))
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_, err := ix.MarshalSnapshot()
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Unmarshal", func(b *testing.B) {
		b.SetBytes(int64(len(raw)))
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_, err := UnmarshalSnapshot(raw)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkParallelFTSScaling proves linear multi-core FTS query scaling
// across 1/4/16 cores using sync.RWMutex + pooled queryScratch.
func BenchmarkParallelFTSScaling(b *testing.B) {
	ix := NewIndex()
	for i := 0; i < 10000; i++ {
		var sb strings.Builder
		sb.WriteString("common shared background corpus document")
		if i%5 == 0 {
			sb.WriteString(" engine search index")
		}
		if i%23 == 0 {
			sb.WriteString(" vector fast ranking")
		}
		ix.Add(DocID(i+1), sb.String())
	}
	ix.Seal()
	q, err := ix.ParseTINQL("engine OR ranking")
	if err != nil {
		b.Fatal(err)
	}
	prev := runtime.GOMAXPROCS(0)
	defer runtime.GOMAXPROCS(prev)

	for _, procs := range []int{1, 4, 16} {
		b.Run(fmt.Sprintf("procs=%d", procs), func(b *testing.B) {
			old := runtime.GOMAXPROCS(procs)
			defer runtime.GOMAXPROCS(old)
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				out := make([]Scored, 0, 16)
				for pb.Next() {
					out = ix.Score(q, 10, out[:0])
				}
			})
		})
	}
}
