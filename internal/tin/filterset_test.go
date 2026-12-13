package tin

import (
	"bytes"
	"fmt"
	"math"
	"math/rand"
	"testing"

	"github.com/thesyncim/vibedb/internal/filterset"
)

func buildFilterTestCorpus(t *testing.T, nDocs int) (*Index, *SealedReader, *Layered, *Index) {
	t.Helper()
	vocab := []string{"alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta"}
	baseIdx := NewIndex()
	for i := 0; i < nDocs; i++ {
		w1 := vocab[i%len(vocab)]
		w2 := vocab[(i*3+1)%len(vocab)]
		w3 := vocab[(i*7+2)%len(vocab)]
		txt := fmt.Sprintf("%s %s %s common common_%d", w1, w2, w3, i%13)
		if i%17 == 0 {
			txt += " alpha beta gamma"
		}
		baseIdx.Add(DocID(i), txt)
	}
	baseIdx.Seal()

	var buf bytes.Buffer
	if _, err := WriteSealedStream(baseIdx, &buf); err != nil {
		t.Fatalf("WriteSealedStream: %v", err)
	}
	raw := buf.Bytes()
	sr, err := OpenSealedAt(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		t.Fatalf("OpenSealedAt: %v", err)
	}

	// Derive a Layered view with tombstones + updated base docs + newly added delta docs,
	// alongside a fresh ground-truth Index holding the exact same live documents.
	fresh := NewIndex()
	dead := &Tombstones{}
	lay := NewLayered(sr)
	lay = lay.Derive(dead)

	for i := 0; i < nDocs; i++ {
		if i%23 == 0 {
			// Deleted in layered view.
			TombstoneLayers(dead, []*Layered{lay}, DocID(i))
			continue
		}
		if i%29 == 0 {
			// Updated in layered view under same ordinal.
			TombstoneLayers(dead, []*Layered{lay}, DocID(i))
			upd := fmt.Sprintf("alpha delta theta updated common common_%d", i%13)
			lay.Add(DocID(i), upd)
			fresh.Add(DocID(i), upd)
			continue
		}
		w1 := vocab[i%len(vocab)]
		w2 := vocab[(i*3+1)%len(vocab)]
		w3 := vocab[(i*7+2)%len(vocab)]
		txt := fmt.Sprintf("%s %s %s common common_%d", w1, w2, w3, i%13)
		if i%17 == 0 {
			txt += " alpha beta gamma"
		}
		fresh.Add(DocID(i), txt)
	}
	for i := nDocs; i < nDocs+40; i++ {
		txt := fmt.Sprintf("alpha gamma common delta_%d", i%5)
		lay.Add(DocID(i), txt)
		fresh.Add(DocID(i), txt)
	}
	lay.Freeze()
	fresh.Seal()

	return baseIdx, sr, lay, fresh
}

func assertTinScoredBitExact(t *testing.T, label string, got, want []Scored) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: len=%d, want %d\ngot:  %v\nwant: %v", label, len(got), len(want), got, want)
	}
	for i := range want {
		if got[i].Doc != want[i].Doc || math.Float64bits(got[i].Score) != math.Float64bits(want[i].Score) {
			t.Fatalf("%s[%d]: got %+v (bits 0x%x), want %+v (bits 0x%x)",
				label, i, got[i], math.Float64bits(got[i].Score), want[i], math.Float64bits(want[i].Score))
		}
	}
}

func TestTINFilterSetPushdownBitExactParity(t *testing.T) {
	const (
		nBase = 600
		total = nBase + 40
		topK  = 12
	)
	baseIdx, sr, lay, fresh := buildFilterTestCorpus(t, nBase)

	queries := []string{
		"common",
		"alpha",
		"alpha OR beta OR gamma",
		"alpha AND beta",
		`"alpha beta"`,
		"common AND NOT delta",
		"(alpha OR delta) AND common",
	}

	fsEmpty := filterset.New(total)

	fsNarrow := filterset.New(total)
	for ord := uint32(5); ord < total; ord += 40 {
		fsNarrow.Set(ord)
	}

	fsTail := filterset.New(total)
	fsTail.SetRange(520, total)

	fsHalf := filterset.New(total)
	for ord := uint32(0); ord < total; ord += 2 {
		fsHalf.Set(ord)
	}

	filters := []struct {
		name string
		fs   *filterset.FilterSet
	}{
		{name: "Empty", fs: fsEmpty},
		{name: "Narrow", fs: fsNarrow},
		{name: "TailOnly", fs: fsTail},
		{name: "Half", fs: fsHalf},
	}

	var sc SealedReadScratch
	for _, qStr := range queries {
		qBase, err := baseIdx.ParseTINQL(qStr)
		if err != nil {
			t.Fatalf("base ParseTINQL(%q): %v", qStr, err)
		}
		qLay, err := lay.ParseTINQL(qStr)
		if err != nil {
			t.Fatalf("layered ParseTINQL(%q): %v", qStr, err)
		}
		qFresh, err := fresh.ParseTINQL(qStr)
		if err != nil {
			t.Fatalf("fresh ParseTINQL(%q): %v", qStr, err)
		}

		// Reference full unfiltered rankings for base and layered/fresh.
		fullBase := baseIdx.Score(qBase, 0, nil)
		fullFresh := fresh.Score(qFresh, 0, nil)

		for _, fc := range filters {
			// Compute post-filtered reference for base and fresh.
			var wantBase []Scored
			for _, h := range fullBase {
				if fc.fs.HasUint64(uint64(h.Doc)) {
					wantBase = append(wantBase, h)
					if len(wantBase) >= topK {
						break
					}
				}
			}
			var wantFresh []Scored
			for _, h := range fullFresh {
				if fc.fs.HasUint64(uint64(h.Doc)) {
					wantFresh = append(wantFresh, h)
					if len(wantFresh) >= topK {
						break
					}
				}
			}

			gotBaseIdx := baseIdx.ScoreFiltered(qBase, topK, fc.fs, nil)
			gotSR, statsSR, err := sr.ScoreFiltered(qBase, topK, fc.fs, &sc, nil)
			if err != nil {
				t.Fatalf("%s/%s SealedReader.ScoreFiltered: %v", qStr, fc.name, err)
			}
			assertTinScoredBitExact(t, qStr+"/"+fc.name+"/baseIdx", gotBaseIdx, wantBase)
			assertTinScoredBitExact(t, qStr+"/"+fc.name+"/sealedReader", gotSR, wantBase)

			// Verify TailOnly on single-term "common" actually skipped leading blocks before ReadAt.
			if qStr == "common" && fc.name == "TailOnly" && statsSR.BlocksSkipped == 0 {
				t.Fatalf("expected TailOnly single-term query to skip leading blocks, got stats=%+v", statsSR)
			}

			gotFreshIdx := fresh.ScoreFiltered(qFresh, topK, fc.fs, nil)
			gotLay, _, err := lay.ScoreFiltered(qLay, topK, fc.fs, &sc, nil)
			if err != nil {
				t.Fatalf("%s/%s Layered.ScoreFiltered: %v", qStr, fc.name, err)
			}
			assertTinScoredBitExact(t, qStr+"/"+fc.name+"/freshIdx", gotFreshIdx, wantFresh)
			assertTinScoredBitExact(t, qStr+"/"+fc.name+"/layered", gotLay, wantFresh)
		}
	}

	// Verify ParseNaturalQuery on SealedReader and Layered matches Index.
	qNatIdx := baseIdx.ParseNaturalQuery("alpha, beta! gamma?")
	qNatSR := sr.ParseNaturalQuery("alpha, beta! gamma?")
	qNatLay := lay.ParseNaturalQuery("alpha, beta! gamma?")
	if len(qNatIdx.Kids) != 3 || len(qNatSR.Kids) != 3 || len(qNatLay.Kids) != 3 {
		t.Fatalf("ParseNaturalQuery kid counts = (%d, %d, %d), want (3, 3, 3)",
			len(qNatIdx.Kids), len(qNatSR.Kids), len(qNatLay.Kids))
	}
}

type mapOrdinalResolver struct {
	m map[uint64]uint32
}

func (r *mapOrdinalResolver) ResolveOrdinal(docID uint64) (uint32, bool) {
	ord, ok := r.m[docID]
	return ord, ok
}

func TestTINFilterSetRandomizedDifferential(t *testing.T) {
	const (
		nBase = 520
		total = nBase + 40
		topK  = 12
	)

	// 1. Identity DocIDs across Index (open + sealed), SealedReader, and Layered (with delta + tombstones).
	baseIdx, sr, lay, fresh := buildFilterTestCorpus(t, nBase)

	// Also build an unsealed (open) Index copy to cover open posting loops.
	vocab := []string{"alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta"}
	openIdx := NewIndex()
	for i := 0; i < nBase; i++ {
		w1 := vocab[i%len(vocab)]
		w2 := vocab[(i*3+1)%len(vocab)]
		w3 := vocab[(i*7+2)%len(vocab)]
		txt := fmt.Sprintf("%s %s %s common common_%d", w1, w2, w3, i%13)
		if i%17 == 0 {
			txt += " alpha beta gamma"
		}
		openIdx.Add(DocID(i), txt)
	}

	queries := []struct {
		name string
		src  string
	}{
		{"term", "common"},
		{"and", "alpha AND beta"},
		{"or", "alpha OR beta OR gamma OR delta"},
		{"phrase", `"alpha beta"`},
		{"generic_andnot", "(alpha OR beta) AND NOT gamma"},
		{"generic_nested", "(alpha AND delta) OR (beta AND theta)"},
	}

	rng := rand.New(rand.NewSource(90909))
	maxOrds := []uint32{nBase - 100, total, total + 150}
	densities := []struct {
		name string
		kind int
	}{
		{"empty", 0},
		{"single", 1},
		{"sparse2pct", 2},
		{"half50pct", 3},
		{"full100pct", 4},
	}

	var sc SealedReadScratch
	for _, maxOrd := range maxOrds {
		for _, dens := range densities {
			fs := filterset.New(maxOrd)
			switch dens.kind {
			case 0:
			case 1:
				fs.Set(uint32(rng.Intn(int(maxOrd))))
			case 2:
				for ord := uint32(0); ord < maxOrd; ord++ {
					if rng.Intn(50) == 0 {
						fs.Set(ord)
					}
				}
			case 3:
				for ord := uint32(0); ord < maxOrd; ord++ {
					if rng.Intn(2) == 0 {
						fs.Set(ord)
					}
				}
			case 4:
				fs.SetAll()
			}

			for _, qs := range queries {
				qBase, err := baseIdx.ParseTINQL(qs.src)
				if err != nil {
					t.Fatalf("parse base %s: %v", qs.name, err)
				}
				qFresh, err := fresh.ParseTINQL(qs.src)
				if err != nil {
					t.Fatalf("parse fresh %s: %v", qs.name, err)
				}

				// Ground truth on baseIdx: unfiltered-then-post-filtered.
				baseAll := baseIdx.Score(qBase, 0, nil)
				wantBase := make([]Scored, 0, topK)
				for _, hit := range baseAll {
					if fs.HasUint64(uint64(hit.Doc)) {
						wantBase = append(wantBase, hit)
						if len(wantBase) == topK {
							break
						}
					}
				}
				gotOpen := openIdx.ScoreFiltered(qBase, topK, fs, nil)
				assertTinScoredBitExact(t, fmt.Sprintf("open_%s_max%d_%s", qs.name, maxOrd, dens.name), gotOpen, wantBase)

				gotSealedIdx := baseIdx.ScoreFiltered(qBase, topK, fs, nil)
				assertTinScoredBitExact(t, fmt.Sprintf("sealedIdx_%s_max%d_%s", qs.name, maxOrd, dens.name), gotSealedIdx, wantBase)

				gotSR, _, err := sr.ScoreFiltered(qBase, topK, fs, &sc, nil)
				if err != nil {
					t.Fatalf("sr %s: %v", qs.name, err)
				}
				assertTinScoredBitExact(t, fmt.Sprintf("sr_%s_max%d_%s", qs.name, maxOrd, dens.name), gotSR, wantBase)

				// Ground truth on Layered (with tombstones + delta + updates).
				freshAll := fresh.Score(qFresh, 0, nil)
				wantLay := make([]Scored, 0, topK)
				for _, hit := range freshAll {
					if fs.HasUint64(uint64(hit.Doc)) {
						wantLay = append(wantLay, hit)
						if len(wantLay) == topK {
							break
						}
					}
				}
				gotLay, _, err := lay.ScoreFiltered(qFresh, topK, fs, &sc, nil)
				if err != nil {
					t.Fatalf("layered %s: %v", qs.name, err)
				}
				assertTinScoredBitExact(t, fmt.Sprintf("layered_%s_max%d_%s", qs.name, maxOrd, dens.name), gotLay, wantLay)
			}
		}
	}

	// 2. Non-identity OrdinalResolver with sparse 64-bit DocIDs (non-zero upper 32-bit keys!).
	const highBase uint64 = uint64(1) << 33
	sparseIdx := NewIndex()
	idToOrd := make(map[uint64]uint32, 340)
	for i := 0; i < 320; i++ {
		docID := highBase + uint64(1000+7*i)
		idToOrd[docID] = uint32(i)
		w1 := vocab[i%len(vocab)]
		w2 := vocab[(i*3+1)%len(vocab)]
		txt := fmt.Sprintf("%s %s common token_%d", w1, w2, i%11)
		if i%9 == 0 {
			txt += " alpha beta"
		}
		sparseIdx.Add(DocID(docID), txt)
	}
	sparseIdx.Seal()

	var buf bytes.Buffer
	if _, err := WriteSealedStream(sparseIdx, &buf); err != nil {
		t.Fatal(err)
	}
	sparseSR, err := OpenSealedAt(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	dead := &Tombstones{}
	sparseLay := NewLayered(sparseSR).Derive(dead)
	sparseFresh := NewIndex()
	for i := 0; i < 320; i++ {
		docID := highBase + uint64(1000+7*i)
		if i%19 == 0 {
			TombstoneLayers(dead, []*Layered{sparseLay}, DocID(docID))
			delete(idToOrd, docID)
			continue
		}
		w1 := vocab[i%len(vocab)]
		w2 := vocab[(i*3+1)%len(vocab)]
		txt := fmt.Sprintf("%s %s common token_%d", w1, w2, i%11)
		if i%9 == 0 {
			txt += " alpha beta"
		}
		sparseFresh.Add(DocID(docID), txt)
	}
	// Add delta docs with high 64-bit IDs.
	for i := 320; i < 340; i++ {
		docID := highBase + uint64(5000+i*13)
		idToOrd[docID] = uint32(i)
		txt := fmt.Sprintf("alpha beta common delta_%d", i%5)
		sparseLay.Add(DocID(docID), txt)
		sparseFresh.Add(DocID(docID), txt)
	}
	sparseLay.Freeze()
	sparseFresh.Seal()
	res := &mapOrdinalResolver{m: idToOrd}

	for _, maxOrd := range []uint32{200, 340, 450} {
		for _, dens := range densities {
			fs := filterset.New(maxOrd)
			switch dens.kind {
			case 0:
			case 1:
				fs.Set(uint32(rng.Intn(int(maxOrd))))
			case 2:
				for ord := uint32(0); ord < maxOrd; ord++ {
					if rng.Intn(20) == 0 {
						fs.Set(ord)
					}
				}
			case 3:
				for ord := uint32(0); ord < maxOrd; ord++ {
					if rng.Intn(2) == 0 {
						fs.Set(ord)
					}
				}
			case 4:
				fs.SetAll()
			}

			for _, qs := range queries {
				qSparse, err := sparseFresh.ParseTINQL(qs.src)
				if err != nil {
					t.Fatal(err)
				}
				all := sparseFresh.Score(qSparse, 0, nil)
				want := make([]Scored, 0, topK)
				for _, hit := range all {
					if ord, ok := res.ResolveOrdinal(uint64(hit.Doc)); ok && fs.Has(ord) {
						want = append(want, hit)
						if len(want) == topK {
							break
						}
					}
				}
				gotIdx := sparseFresh.ScoreFilteredWithResolver(qSparse, topK, fs, res, nil)
				assertTinScoredBitExact(t, fmt.Sprintf("nonid_idx_%s_max%d_%s", qs.name, maxOrd, dens.name), gotIdx, want)

				gotLay, _, err := sparseLay.ScoreFilteredWithResolver(qSparse, topK, fs, res, &sc, nil)
				if err != nil {
					t.Fatal(err)
				}
				assertTinScoredBitExact(t, fmt.Sprintf("nonid_lay_%s_max%d_%s", qs.name, maxOrd, dens.name), gotLay, want)
			}
		}
	}
}

func TestTINFilterSetSinglePresentTermORAndWANDPivotSkip(t *testing.T) {
	// P1-4 & P1-5:
	//  1. OR queries where only ONE term has postings (remaining terms absent)
	//     must strictly enforce FilterSet and OrdinalResolver across all backends.
	//  2. Multi-term OR WAND with staggered posting lists where filter-skipping
	//     advances a prefix of cursors past later cursors must restore sorted
	//     (doc ASC, kidIdx ASC) order before continuing and produce bit-exact
	//     BM25 sums (sensitive to kid summation order on boosted multi-term hits).
	const (
		nDocs = 480
		topK  = 15
	)

	openIdx := NewIndex()
	sealedIdx := NewIndex()
	for i := 0; i < nDocs; i++ {
		var parts []byte
		// Staggered modular frequencies so cursors start and leap out of order.
		if i%3 == 0 {
			parts = append(parts, "t0 "...)
			if i%9 == 0 {
				parts = append(parts, "t0 "...)
			}
		}
		if i%5 == 1 {
			parts = append(parts, "t1 "...)
		}
		if i%7 == 2 || i%15 == 0 {
			parts = append(parts, "t2 "...)
		}
		if i%11 == 3 || i%15 == 0 {
			parts = append(parts, "t3 "...)
		}
		parts = append(parts, "common"...)
		txt := string(parts)
		openIdx.Add(DocID(i), txt)
		sealedIdx.Add(DocID(i), txt)
	}
	sealedIdx.Seal()

	var buf bytes.Buffer
	if _, err := WriteSealedStream(sealedIdx, &buf); err != nil {
		t.Fatal(err)
	}
	sr, err := OpenSealedAt(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	dead := &Tombstones{}
	lay := NewLayered(sr).Derive(dead)
	fresh := NewIndex()
	for i := 0; i < nDocs; i++ {
		if i%29 == 0 {
			TombstoneLayers(dead, []*Layered{lay}, DocID(i))
			continue
		}
		var parts []byte
		if i%3 == 0 {
			parts = append(parts, "t0 "...)
			if i%9 == 0 {
				parts = append(parts, "t0 "...)
			}
		}
		if i%5 == 1 {
			parts = append(parts, "t1 "...)
		}
		if i%7 == 2 || i%15 == 0 {
			parts = append(parts, "t2 "...)
		}
		if i%11 == 3 || i%15 == 0 {
			parts = append(parts, "t3 "...)
		}
		parts = append(parts, "common"...)
		fresh.Add(DocID(i), string(parts))
	}
	lay.Freeze()
	fresh.Seal()

	// Build queries:
	//  - Single present term in an OR (rest nonexistent),
	//  - Boosted 4-term OR exercising filter-skip cursor reordering & kidIdx tie order.
	qSingleOR1, err := sealedIdx.ParseTINQL("t0 OR nonexistent_alpha OR nonexistent_beta")
	if err != nil {
		t.Fatal(err)
	}
	qSingleOR2, err := sealedIdx.ParseTINQL("nonexistent_alpha OR common")
	if err != nil {
		t.Fatal(err)
	}
	qMultiStagger, err := sealedIdx.ParseTINQL("t0^1.3 OR t1^2.7 OR t2^0.6 OR t3^3.1")
	if err != nil {
		t.Fatal(err)
	}

	// Sparse filter with wide gaps to force repeated multi-cursor NextSet leaps
	// that invert cursor order before the top-of-loop insertion sort runs.
	fs := filterset.New(nDocs)
	for _, ord := range []uint32{15, 30, 45, 90, 135, 195, 255, 300, 345, 390, 420, 450, 465, 471, 477} {
		fs.Set(ord)
	}
	// Also construct an explicit non-identity OrdinalResolver reversing live IDs.
	revMap := make(map[uint64]uint32, nDocs)
	for i := 0; i < nDocs; i++ {
		revMap[uint64(i)] = uint32(nDocs - 1 - i)
	}
	revRes := &mapOrdinalResolver{m: revMap}

	var sc SealedReadScratch
	for _, q := range []Query{qSingleOR1, qSingleOR2, qMultiStagger} {
		// Identity mode check (res == nil) on openIdx, sealedIdx, sr.
		allBase := sealedIdx.Score(q, 0, nil)
		var wantBase []Scored
		for _, h := range allBase {
			if fs.HasUint64(uint64(h.Doc)) {
				wantBase = append(wantBase, h)
				if len(wantBase) == topK {
					break
				}
			}
		}
		assertTinScoredBitExact(t, "open_identity", openIdx.ScoreFiltered(q, topK, fs, nil), wantBase)
		assertTinScoredBitExact(t, "sealed_identity", sealedIdx.ScoreFiltered(q, topK, fs, nil), wantBase)
		gotSR, _, err := sr.ScoreFiltered(q, topK, fs, &sc, nil)
		if err != nil {
			t.Fatal(err)
		}
		assertTinScoredBitExact(t, "sr_identity", gotSR, wantBase)

		// Layered identity mode check.
		allFresh := fresh.Score(q, 0, nil)
		var wantLay []Scored
		for _, h := range allFresh {
			if fs.HasUint64(uint64(h.Doc)) {
				wantLay = append(wantLay, h)
				if len(wantLay) == topK {
					break
				}
			}
		}
		gotLay, _, err := lay.ScoreFiltered(q, topK, fs, &sc, nil)
		if err != nil {
			t.Fatal(err)
		}
		assertTinScoredBitExact(t, "layered_identity", gotLay, wantLay)

		// Non-identity resolver mode check (forces pivot+1 advance without NextSet leapfrog).
		var wantRev []Scored
		for _, h := range allBase {
			if ord, ok := revRes.ResolveOrdinal(uint64(h.Doc)); ok && fs.Has(ord) {
				wantRev = append(wantRev, h)
				if len(wantRev) == topK {
					break
				}
			}
		}
		assertTinScoredBitExact(t, "sealed_nonid", sealedIdx.ScoreFilteredWithResolver(q, topK, fs, revRes, nil), wantRev)
		gotSRRev, _, err := sr.ScoreFilteredWithResolver(q, topK, fs, revRes, &sc, nil)
		if err != nil {
			t.Fatal(err)
		}
		assertTinScoredBitExact(t, "sr_nonid", gotSRRev, wantRev)
	}
}
