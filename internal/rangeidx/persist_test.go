package rangeidx

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

func TestVRNGRoundtripEmptyAndExtremes(t *testing.T) {
	dir := t.TempDir()

	// 1. Completely empty global RangeIndex.
	gEmpty := NewRangeIndex()
	gEmptyPath := filepath.Join(dir, "global_empty.vrng")
	if err := gEmpty.SaveToFile(gEmptyPath); err != nil {
		t.Fatalf("save empty global: %v", err)
	}
	if err := VerifyFile(gEmptyPath); err != nil {
		t.Fatalf("verify empty global: %v", err)
	}
	gEmptyRe, err := OpenRangeIndex(gEmptyPath)
	if err != nil || gEmptyRe.Len() != 0 {
		t.Fatalf("open empty global: len=%d err=%v", gEmptyRe.Len(), err)
	}

	// 2. Completely empty PartitionedRangeIndex.
	pEmpty := NewPartitionedRangeIndex()
	pEmptyPath := filepath.Join(dir, "part_empty.vrng")
	if err := pEmpty.SaveToFile(pEmptyPath); err != nil {
		t.Fatalf("save empty partitioned: %v", err)
	}
	if err := VerifyFile(pEmptyPath); err != nil {
		t.Fatalf("verify empty partitioned: %v", err)
	}
	pEmptyRe, err := OpenPartitionedRangeIndex(pEmptyPath)
	if err != nil || pEmptyRe.Len() != 0 {
		t.Fatalf("open empty partitioned: len=%d err=%v", pEmptyRe.Len(), err)
	}

	// 3. Extreme docIDs & endpoints (0, MaxUint64, 1<<63, NegInfDay, PosInfDay, EmptyRange, empty key).
	gExt := NewRangeIndex()
	gExt.Insert(0, DateRange{NegInfDay, PosInfDay})
	gExt.Insert(math.MaxUint64, DateRange{NegInfDay, MinFiniteDay + 1})
	gExt.Insert(1<<63, DateRange{MaxFiniteDay - 1, PosInfDay})
	gExt.Insert(1, EmptyRange)
	gExt.Insert(2, DateRange{MinFiniteDay, MaxFiniteDay})

	gExtPath := filepath.Join(dir, "global_ext.vrng")
	if err := gExt.SaveToFile(gExtPath); err != nil {
		t.Fatalf("save extreme global: %v", err)
	}
	if err := VerifyFile(gExtPath); err != nil {
		t.Fatalf("verify extreme global: %v", err)
	}
	gExtRe, err := OpenRangeIndex(gExtPath)
	if err != nil {
		t.Fatalf("open extreme global: %v", err)
	}
	for _, id := range []uint64{0, 1, 2, 1 << 63, math.MaxUint64} {
		w, _ := gExt.Get(id)
		g, ok := gExtRe.Get(id)
		if !ok || g != w {
			t.Fatalf("extreme global docID=%d got=(%v,%v) want=%v", id, g, ok, w)
		}
	}

	// Wrong-kind open must fail closed with ErrWrongIndexKind.
	if _, err := OpenPartitionedRangeIndex(gExtPath); !errors.Is(err, ErrWrongIndexKind) {
		t.Fatalf("OpenPartitionedRangeIndex on global file err = %v, want ErrWrongIndexKind", err)
	}

	// Extreme PartitionedRangeIndex.
	pExt := NewPartitionedRangeIndex()
	pExt.Insert([]byte(""), 0, EmptyRange)
	pExt.Insert([]byte(""), math.MaxUint64, DateRange{NegInfDay, PosInfDay})
	pExt.Insert([]byte("k1"), 1<<63, DateRange{NegInfDay, 100})
	pExt.Insert([]byte("k1"), (1<<63)+1, DateRange{100, PosInfDay})
	pExt.Insert([]byte("k2"), 5, DateRange{MinFiniteDay, MaxFiniteDay})
	pExt.Insert([]byte("k2"), 6, DateRange{MinFiniteDay, MaxFiniteDay}) // intentional overlap (non-disjoint)

	pExtPath := filepath.Join(dir, "part_ext.vrng")
	if err := pExt.SaveToFile(pExtPath); err != nil {
		t.Fatalf("save extreme partitioned: %v", err)
	}
	if err := VerifyFile(pExtPath); err != nil {
		t.Fatalf("verify extreme partitioned: %v", err)
	}
	if _, err := OpenRangeIndex(pExtPath); !errors.Is(err, ErrWrongIndexKind) {
		t.Fatalf("OpenRangeIndex on partitioned file err = %v, want ErrWrongIndexKind", err)
	}
	pExtRe, err := OpenPartitionedRangeIndex(pExtPath)
	if err != nil {
		t.Fatalf("open extreme partitioned: %v", err)
	}
	if pExtRe.Len() != pExt.Len() {
		t.Fatalf("extreme partitioned len=%d want=%d", pExtRe.Len(), pExt.Len())
	}
}

func TestVRNGFailClosedCorruptionAndTruncation(t *testing.T) {
	dir := t.TempDir()

	// Build both a non-trivial global and partitioned .vrng fixture.
	rng := rand.New(rand.NewSource(777))
	gIdx := NewRangeIndex()
	pIdx := NewPartitionedRangeIndex()
	for i := 0; i < 200; i++ {
		r := randomAnyRange(rng)
		gIdx.Insert(uint64(i+1), r)
		key := []byte(fmt.Sprintf("diploma:%02d/art:%02d", i/10, i%10))
		pIdx.Insert(key, uint64(i+1), r)
	}

	gPath := filepath.Join(dir, "global.vrng")
	pPath := filepath.Join(dir, "part.vrng")
	if err := gIdx.SaveToFile(gPath); err != nil {
		t.Fatalf("save global: %v", err)
	}
	if err := pIdx.SaveToFile(pPath); err != nil {
		t.Fatalf("save part: %v", err)
	}

	for _, tc := range []struct {
		name string
		path string
		open func(string) error
	}{
		{"global", gPath, func(p string) error { _, err := OpenRangeIndex(p); return err }},
		{"partitioned", pPath, func(p string) error { _, err := OpenPartitionedRangeIndex(p); return err }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := os.ReadFile(tc.path)
			if err != nil {
				t.Fatalf("read fixture: %v", err)
			}

			// 1. Truncation tests across header, body, and footer.
			truncOffsets := []int{0, 1, 7, 8, 32, 63, 64, 65, len(raw) / 2, len(raw) - vrngFooterSize, len(raw) - 1}
			for _, off := range truncOffsets {
				if off < 0 || off >= len(raw) {
					continue
				}
				corruptPath := filepath.Join(dir, fmt.Sprintf("%s_trunc_%d.vrng", tc.name, off))
				if err := os.WriteFile(corruptPath, raw[:off], 0o600); err != nil {
					t.Fatal(err)
				}
				if err := VerifyFile(corruptPath); err == nil {
					t.Errorf("VerifyFile succeeded on truncated(%d/%d) file", off, len(raw))
				}
				if err := tc.open(corruptPath); err == nil {
					t.Errorf("Open succeeded on truncated(%d/%d) file", off, len(raw))
				}
			}

			// 2. Single-bit flips in header, body, and footer.
			flipOffsets := []int{
				0, 4, // magic
				8, 12, 16, 20, // version, kind, flags, reserved0
				24, 32, 40, 48, // counts
				56, 60, // header CRC, reserved1
				vrngHeaderSize,
				vrngHeaderSize + (len(raw)-vrngHeaderSize-vrngFooterSize)/3,
				vrngHeaderSize + (len(raw)-vrngHeaderSize-vrngFooterSize)*2/3,
				len(raw) - vrngFooterSize - 1,  // last body byte
				len(raw) - vrngFooterSize,      // footer BodyBytes
				len(raw) - vrngFooterSize + 8,  // footer TotalCRC
				len(raw) - vrngFooterSize + 12, // footer FooterCRC
				len(raw) - vrngFooterSize + 16, // footer magic
				len(raw) - 1,                   // footer reserved2
			}
			for _, off := range flipOffsets {
				if off < 0 || off >= len(raw) {
					continue
				}
				corrupt := bytes.Clone(raw)
				corrupt[off] ^= 0x01
				corruptPath := filepath.Join(dir, fmt.Sprintf("%s_flip_%d.vrng", tc.name, off))
				if err := os.WriteFile(corruptPath, corrupt, 0o600); err != nil {
					t.Fatal(err)
				}
				if err := VerifyFile(corruptPath); err == nil {
					t.Errorf("VerifyFile succeeded on bitflip at offset %d/%d", off, len(raw))
				}
				if err := tc.open(corruptPath); err == nil {
					t.Errorf("Open succeeded on bitflip at offset %d/%d", off, len(raw))
				}
			}

			// 3. Trailing garbage appended after valid footer.
			trailing := append(bytes.Clone(raw), 0x00)
			trailingPath := filepath.Join(dir, tc.name+"_trailing.vrng")
			if err := os.WriteFile(trailingPath, trailing, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := VerifyFile(trailingPath); err == nil {
				t.Errorf("VerifyFile succeeded with trailing garbage byte")
			}
			if err := tc.open(trailingPath); err == nil {
				t.Errorf("Open succeeded with trailing garbage byte")
			}
			if err := Verify(bytes.NewReader(trailing)); err == nil {
				t.Errorf("Verify(io.Reader) succeeded with trailing garbage byte")
			}
		})
	}
}

func TestVRNGLexSimplex65kCompactFootprint(t *testing.T) {
	globalIdx, partIdx, _, _ := buildLexSimplexDataset(65_000, 20_000)

	dir := t.TempDir()
	gPath := filepath.Join(dir, "lexsimplex_global_65k.vrng")
	pPath := filepath.Join(dir, "lexsimplex_part_65k.vrng")

	if err := globalIdx.SaveToFile(gPath); err != nil {
		t.Fatalf("save global 65k: %v", err)
	}
	if err := partIdx.SaveToFile(pPath); err != nil {
		t.Fatalf("save partitioned 65k: %v", err)
	}
	if err := VerifyFile(gPath); err != nil {
		t.Fatalf("verify global 65k: %v", err)
	}
	if err := VerifyFile(pPath); err != nil {
		t.Fatalf("verify partitioned 65k: %v", err)
	}

	gSt, err := os.Stat(gPath)
	if err != nil {
		t.Fatal(err)
	}
	pSt, err := os.Stat(pPath)
	if err != nil {
		t.Fatal(err)
	}

	gBytesPerRow := float64(gSt.Size()) / float64(globalIdx.Len())
	pBytesPerRow := float64(pSt.Size()) / float64(partIdx.Len())
	t.Logf("LexSimplex 65k .vrng disk footprint: global=%d bytes (%.2f B/row), partitioned=%d bytes (%.2f B/row) [vs PG GiST btree_gist ~80-120 B/row]",
		gSt.Size(), gBytesPerRow, pSt.Size(), pBytesPerRow)

	if gBytesPerRow > 20.0 {
		t.Fatalf("global .vrng footprint %.2f B/row exceeds 20 B/row budget", gBytesPerRow)
	}
	if pBytesPerRow > 20.0 {
		t.Fatalf("partitioned .vrng footprint %.2f B/row exceeds 20 B/row budget", pBytesPerRow)
	}
}
