package trgm

import (
	"math/rand"
	"path/filepath"
	"testing"
)

func assertZeroAllocs(t *testing.T, name string, fn func()) {
	t.Helper()
	// Warm up once before measuring.
	fn()
	allocs := testing.AllocsPerRun(100, fn)
	if allocs != 0 {
		t.Errorf("%s allocated %v allocs/op, want 0", name, allocs)
	}
}

func TestZeroAllocExtractionAndSimilarity(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("skipping zero-alloc assertions under -race")
	}

	docA := "Acórdão do Supremo Tribunal de Justiça n.º 142/2025 — Inconstitucionalidade Orgânica"
	docB := "Acórdão do Tribunal Constitucional n.º 88/2025 — Fiscalização Abstrata da Constitucionalidade"
	pat := "%supremo%tribunal_justiça%"

	dstA := make([]uint32, 0, 256)
	dstB := make([]uint32, 0, 256)
	dstPat := make([]uint32, 0, 128)
	var ws WordScratch

	var sinkF32 float32
	var sinkInt int

	assertZeroAllocs(t, "ExtractInto", func() {
		dstA = ExtractInto(dstA, docA)
	})
	assertZeroAllocs(t, "ExtractWithOptionsInto(Unaccent)", func() {
		dstB = ExtractWithOptionsInto(dstB, docB, ExtractOptions{Unaccent: true})
	})
	assertZeroAllocs(t, "ExtractPatternTrigramsInto", func() {
		dstPat = ExtractPatternTrigramsInto(dstPat, pat)
	})
	assertZeroAllocs(t, "ExtractPatternTrigramsWithOptionsInto", func() {
		dstPat = ExtractPatternTrigramsWithOptionsInto(dstPat, pat, ExtractOptions{Unaccent: true})
	})

	dstA = ExtractInto(dstA, docA)
	dstB = ExtractInto(dstB, docB)
	assertZeroAllocs(t, "Similarity", func() {
		sinkF32 = Similarity(dstA, dstB)
	})
	assertZeroAllocs(t, "TextSimilarity", func() {
		sinkF32 = TextSimilarity(docA, docB, ExtractOptions{}, &ws)
	})
	assertZeroAllocs(t, "WordSimilarityWithOptions", func() {
		sinkF32 = WordSimilarityWithOptions("tribunal constitucional", docB, ExtractOptions{}, &ws)
	})
	assertZeroAllocs(t, "StrictWordSimilarityWithOptions", func() {
		sinkF32 = StrictWordSimilarityWithOptions("tribunal constitucional", docB, ExtractOptions{}, &ws)
	})

	// Balanced and skewed SIMD set intersection.
	rng := rand.New(rand.NewSource(123))
	setA := makeSortedUniqueUint32(rng, 256, 2000)
	setB := makeSortedUniqueUint32(rng, 256, 2000)
	setSmall := makeSortedUniqueUint32(rng, 16, 20000)
	setLarge := makeSortedUniqueUint32(rng, 4096, 20000)
	interOut := make([]uint32, 0, 256)

	assertZeroAllocs(t, "IntersectSortedUint32Count(balanced)", func() {
		sinkInt = IntersectSortedUint32Count(setA, setB)
	})
	assertZeroAllocs(t, "IntersectSortedUint32Count(skewed)", func() {
		sinkInt = IntersectSortedUint32Count(setSmall, setLarge)
	})
	assertZeroAllocs(t, "IntersectSortedUint32Into(balanced)", func() {
		interOut = IntersectSortedUint32Into(interOut, setA, setB)
	})
	assertZeroAllocs(t, "IntersectSortedUint32Into(skewed)", func() {
		interOut = IntersectSortedUint32Into(interOut, setSmall, setLarge)
	})

	_, _ = sinkF32, sinkInt
}

func TestZeroAllocCodecs(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("skipping zero-alloc assertions under -race")
	}

	rng := rand.New(rand.NewSource(456))
	var encBuf [1024]byte
	var decBlock [BP128BlockSize]uint32
	var decSlice = make([]uint32, 0, 256)

	for _, bwTarget := range []int{0, 1, 5, 8, 13, 17, 32} {
		var slots [BP128BlockSize]uint32
		prev := uint32(100)
		slots[0] = prev
		for i := 1; i < BP128BlockSize; i++ {
			var d uint32
			if bwTarget == 0 {
				d = 0
			} else if bwTarget == 32 {
				if i == 10 {
					d = 0x80000000
				} else {
					d = 5
				}
			} else {
				d = uint32(1) << (bwTarget - 1)
				if i != 50 {
					d = uint32(rng.Intn(int(d)))
				}
			}
			prev += d + 1
			slots[i] = prev
		}

		var bw uint8
		var encoded []byte
		assertZeroAllocs(t, "EncodeBP128Block", func() {
			bw, encoded = EncodeBP128Block(encBuf[:0], &slots)
		})
		assertZeroAllocs(t, "DecodeBP128Block", func() {
			if err := DecodeBP128Block(&decBlock, encoded, slots[0], bw); err != nil {
				t.Fatalf("DecodeBP128Block: %v", err)
			}
		})
	}

	tailSlots := makeSortedUniqueUint32(rng, 97, 50000)
	var encodedTail []byte
	assertZeroAllocs(t, "EncodePostingDeltaVarint", func() {
		encodedTail = EncodePostingDeltaVarint(encBuf[:0], tailSlots)
	})
	assertZeroAllocs(t, "DecodePostingDeltaVarint", func() {
		var err error
		decSlice, err = DecodePostingDeltaVarint(decSlice, encodedTail, len(tailSlots))
		if err != nil {
			t.Fatalf("DecodePostingDeltaVarint: %v", err)
		}
	})

	trgms := Extract("Acórdão do Supremo Tribunal de Justiça sobre Inconstitucionalidade")
	var encodedTrgms []byte
	assertZeroAllocs(t, "EncodeTrigramsInto", func() {
		encodedTrgms = EncodeTrigramsInto(encBuf[:0], trgms)
	})
	assertZeroAllocs(t, "DecodeTrigramsInto", func() {
		var err error
		decSlice, err = DecodeTrigramsInto(decSlice, encodedTrgms)
		if err != nil {
			t.Fatalf("DecodeTrigramsInto: %v", err)
		}
	})
}

func TestZeroAllocSearchModes(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("skipping zero-alloc assertions under -race")
	}

	corpus := syntheticPortugueseLegalCorpus(1200, 777)
	idx := New(Config{})
	for i, txt := range corpus {
		idx.Insert(uint64(i+1), txt)
	}
	// Create tombstones to verify zero-alloc with tombstones active too.
	for i := 0; i < len(corpus); i += 10 {
		idx.Delete(uint64(i + 1))
	}

	dir := t.TempDir()
	path := filepath.Join(dir, "zeroalloc.vtrgm")

	// Prepare three index states: live-with-tombstones, compacted, and reopened from .vtrgm.
	compacted := New(Config{})
	for i, txt := range corpus {
		compacted.Insert(uint64(i+1), txt)
	}
	for i := 0; i < len(corpus); i += 10 {
		compacted.Delete(uint64(i + 1))
	}
	compacted.Compact()
	if err := compacted.Save(path); err != nil {
		t.Fatalf("Save: %v", err)
	}
	reopened, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	states := []struct {
		name string
		idx  *TrigramIndex
	}{
		{"LiveWithTombstones", idx},
		{"Compacted", compacted},
		{"ReopenedVTRGM", reopened},
	}

	filterEven := func(id uint64) bool { return id%2 == 0 }

	for _, st := range states {
		t.Run(st.name, func(t *testing.T) {
			scratch := NewSearchScratch()
			var sinkIDs []uint64
			var sinkHits []Hit

			assertZeroAllocs(t, "SearchSubstringInto(ILIKE)", func() {
				sinkIDs = st.idx.SearchSubstringInto("%inconstitucionalidade%", true, nil, scratch)
			})
			assertZeroAllocs(t, "SearchSubstringInto(LIKE+filter)", func() {
				sinkIDs = st.idx.SearchSubstringInto("%Tribunal%", false, filterEven, scratch)
			})
			assertZeroAllocs(t, "SearchSubstringInto(short_fallback)", func() {
				sinkIDs = st.idx.SearchSubstringInto("%ab%", true, filterEven, scratch)
			})
			assertZeroAllocs(t, "SearchSimilarInto", func() {
				sinkHits = st.idx.SearchSimilarInto("Acórdão do Supremo Tribunal de Justiça", 0.30, nil, scratch)
			})
			assertZeroAllocs(t, "SearchSimilarInto(filter)", func() {
				sinkHits = st.idx.SearchSimilarInto("Decreto-Lei Contratação Pública", 0.25, filterEven, scratch)
			})
			assertZeroAllocs(t, "SearchTopKInto", func() {
				sinkHits = st.idx.SearchTopKInto("Inconstitucionalidade Orgânica Tribunal Constitucional", 10, nil, scratch)
			})
			assertZeroAllocs(t, "SearchTopKInto(filter)", func() {
				sinkHits = st.idx.SearchTopKInto("Código de Processo Penal Medidas de Coação", 10, filterEven, scratch)
			})
			assertZeroAllocs(t, "SearchTopKInto(zero_sim_pad)", func() {
				sinkHits = st.idx.SearchTopKInto("zzzzzz_no_match", 10, filterEven, scratch)
			})

			_, _ = sinkIDs, sinkHits
		})
	}
}
