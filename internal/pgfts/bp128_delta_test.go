package pgfts

import (
	"fmt"
	"math"
	"slices"
	"testing"
)

func mustParseTSQuery(t *testing.T, s string) *TSQuery {
	t.Helper()
	var q TSQuery
	if err := ParseTSQueryInto(&q, s); err != nil {
		t.Fatalf("ParseTSQueryInto(%q): %v", s, err)
	}
	return &q
}

func makeDeltaTestDoc(docNum int) string {
	switch docNum % 7 {
	case 0:
		return fmt.Sprintf("alpha beta gamma delta common item%d", docNum)
	case 1:
		return fmt.Sprintf("alpha alpha beta common item%d", docNum)
	case 2:
		return fmt.Sprintf("gamma epsilon common item%d", docNum)
	case 3:
		return fmt.Sprintf("zeta beta epsilon common item%d", docNum)
	case 4:
		return fmt.Sprintf("alpha zeta omega common item%d", docNum)
	case 5:
		return fmt.Sprintf("theta beta beta common item%d", docNum)
	default:
		return fmt.Sprintf("common unique%d", docNum)
	}
}

func TestBP128DeltaExactParityAndMerge(t *testing.T) {
	const baseCount = 400
	liveDocs := make(map[uint32]string, baseCount+150)
	baseBuilder := NewBP128Builder(ConfigSimple)
	for i := range baseCount {
		text := makeDeltaTestDoc(i)
		id := baseBuilder.AddDocBytes([]byte(text))
		liveDocs[id] = text
	}
	base := baseBuilder.Build()
	delta := NewBP128DeltaOverlay(base.NumDocs())

	// Tombstone base docs (including an idempotent double-kill).
	for _, killID := range []uint32{0, 1, 7, 14, 15, 63, 64, 127, 128, 255, 399} {
		if !delta.Kill(killID, base.DocLen(killID)) {
			t.Fatalf("expected Kill(%d) to return true", killID)
		}
		delete(liveDocs, killID)
	}
	if delta.Kill(14, base.DocLen(14)) {
		t.Fatalf("expected duplicate Kill(14) to return false")
	}

	// Insert new delta docs (including delta-only terms "novelterm", "solo1", "ephemeral").
	var tsv TSVector
	addDelta := func(text string) uint32 {
		ToTSVectorBytesInto(&tsv, ConfigSimple, []byte(text))
		id := delta.AddTSVector(&tsv)
		liveDocs[id] = text
		return id
	}
	for i := range 80 {
		addDelta(makeDeltaTestDoc(1000+i) + " novelterm")
	}
	soloID := addDelta("solo1 novelterm alpha")
	ephemID := addDelta("ephemeral onlyterm gamma")
	// Kill a delta doc and completely extinguish "ephemeral" and "onlyterm".
	if !delta.Kill(ephemID, 0) {
		t.Fatalf("expected Kill(%d) on delta doc to return true", ephemID)
	}
	delete(liveDocs, ephemID)
	// Update (kill + re-insert) another delta doc.
	if !delta.Kill(soloID, 0) {
		t.Fatalf("expected Kill(%d) on soloID to return true", soloID)
	}
	delete(liveDocs, soloID)
	addDelta("solo2 novelterm alpha beta")
	// Add a doc with empty tsvector.
	ToTSVectorBytesInto(&tsv, ConfigSimple, []byte(""))
	emptyID := delta.AddTSVector(&tsv)
	liveDocs[emptyID] = ""

	// Build ground-truth fresh index containing only live docs.
	// Track live docIDs in ascending order so scores & relative order compare 1:1.
	liveIDs := make([]uint32, 0, len(liveDocs))
	for id := range liveDocs {
		liveIDs = append(liveIDs, id)
	}
	slices.Sort(liveIDs)
	refBuilder := NewBP128Builder(ConfigSimple)
	for _, id := range liveIDs {
		refBuilder.AddDocBytes([]byte(liveDocs[id]))
	}
	ref := refBuilder.Build()

	queries := []string{
		"alpha",
		"beta",
		"common",
		"novelterm",
		"ephemeral",
		"solo1",
		"solo2",
		"missing",
		"alpha & beta",
		"alpha & novelterm",
		"alpha | novelterm",
		"alpha & !beta",
		"common & !novelterm",
		"novelterm & !beta",
		"(alpha | gamma) & !epsilon",
		"unique5 | solo2",
		"unique5 & solo2",
		"alpha & !missing",
		"(!alpha & beta) | alpha",
		"(!novelterm & gamma) | (novelterm & alpha)",
	}

	var sc, refSc BP128Scratch
	for _, qs := range queries {
		q := mustParseTSQuery(t, qs)

		gotCount, handled, err := CountExactWithDeltaInto(base, delta, q, &sc)
		if err != nil || !handled {
			t.Fatalf("query %q: CountExactWithDeltaInto err=%v handled=%v", qs, err, handled)
		}
		refCount, rHandled, rErr := ref.CountExactInto(q, &refSc, nil)
		if rErr != nil || !rHandled {
			t.Fatalf("query %q: ref CountExactInto err=%v handled=%v", qs, rErr, rHandled)
		}
		if gotCount != refCount {
			t.Fatalf("query %q: count got %d want %d", qs, gotCount, refCount)
		}

		// Compare top-K BM25 scores and mapped original docIDs.
		const k = 10
		gotHits, gH, gErr := SearchBM25ExactWithDeltaInto(base, delta, q, k, nil, &sc)
		if gErr != nil || !gH {
			t.Fatalf("query %q: SearchBM25ExactWithDeltaInto err=%v handled=%v", qs, gErr, gH)
		}
		refHits, rhH, rhErr := ref.SearchBM25ExactInto(q, k, nil, &refSc)
		if rhErr != nil || !rhH {
			t.Fatalf("query %q: ref SearchBM25ExactInto err=%v handled=%v", qs, rhErr, rhH)
		}
		if len(gotHits) != len(refHits) {
			t.Fatalf("query %q: hit len got %d want %d", qs, len(gotHits), len(refHits))
		}
		for i := range gotHits {
			wantID := liveIDs[refHits[i].DocID]
			if gotHits[i].DocID != wantID {
				t.Fatalf("query %q hit[%d]: docID got %d want %d (gotSc=%g wantSc=%g)",
					qs, i, gotHits[i].DocID, wantID, gotHits[i].Score, refHits[i].Score)
			}
			diff := math.Abs(float64(gotHits[i].Score - refHits[i].Score))
			if diff > 1e-5 {
				t.Fatalf("query %q hit[%d]: score got %g want %g (diff=%g)",
					qs, i, gotHits[i].Score, refHits[i].Score, diff)
			}
		}
	}

	// Verify pure negation declines cleanly for fallback.
	negQ := mustParseTSQuery(t, "!alpha")
	if _, handled, err := CountExactWithDeltaInto(base, delta, negQ, &sc); err != nil || handled {
		t.Fatalf("pure negation Count: got handled=%v err=%v, want false/nil", handled, err)
	}
	if _, handled, err := SearchBM25ExactWithDeltaInto(base, delta, negQ, 5, nil, &sc); err != nil || handled {
		t.Fatalf("pure negation BM25: got handled=%v err=%v, want false/nil", handled, err)
	}

	// Verify MergeBP128Delta + PGB1 round-trip preserves exact counts.
	merged := MergeBP128Delta(base, delta)
	raw := merged.MarshalAppend(nil)
	roundTrip, err := UnmarshalBP128Index(raw)
	if err != nil {
		t.Fatalf("UnmarshalBP128Index(merged): %v", err)
	}
	for _, qs := range queries {
		q := mustParseTSQuery(t, qs)
		gotCount, handled, err := roundTrip.CountExactInto(q, &sc, nil)
		if err != nil || !handled {
			t.Fatalf("merged %q: err=%v handled=%v", qs, err, handled)
		}
		refCount, _, _ := ref.CountExactInto(q, &refSc, nil)
		if gotCount != refCount {
			t.Fatalf("merged %q: count got %d want %d", qs, gotCount, refCount)
		}
	}
}

func TestBP128DeltaEmptyBaseAndOverflowMerge(t *testing.T) {
	base := NewBP128Builder(ConfigSimple).Build()
	delta := NewBP128DeltaOverlay(0)
	var tsv TSVector
	total := DefaultBP128DeltaMaxDocs + 200
	live := 0
	for i := range total {
		ToTSVectorBytesInto(&tsv, ConfigSimple, []byte(makeDeltaTestDoc(i)))
		id := delta.AddTSVector(&tsv)
		live++
		if i%25 == 0 {
			delta.Kill(id, 0)
			live--
		}
		if delta.ShouldMerge(DefaultBP128DeltaMaxDocs) {
			base = MergeBP128Delta(base, delta)
			delta.Reset(base.NumDocs())
		}
	}
	var sc BP128Scratch
	q := mustParseTSQuery(t, "common")
	cnt, handled, err := CountExactWithDeltaInto(base, delta, q, &sc)
	if err != nil || !handled {
		t.Fatalf("CountExactWithDeltaInto: err=%v handled=%v", err, handled)
	}
	if cnt != int64(live) {
		t.Fatalf("live count got %d want %d", cnt, live)
	}
}

func TestBP128DeltaZeroAllocsWarm(t *testing.T) {
	baseBuilder := NewBP128Builder(ConfigSimple)
	for i := range 2000 {
		baseBuilder.AddDocBytes([]byte(makeDeltaTestDoc(i)))
	}
	base := baseBuilder.Build()

	var tsv TSVector
	makeDelta := func(killBase bool) *BP128DeltaOverlay {
		d := NewBP128DeltaOverlay(base.NumDocs())
		if killBase {
			for i := 0; i < 40; i++ {
				id := uint32(i * 37)
				d.Kill(id, base.DocLen(id))
			}
		}
		for i := range 64 {
			ToTSVectorBytesInto(&tsv, ConfigSimple, []byte(makeDeltaTestDoc(5000+i)+" deltaonly"))
			d.AddTSVector(&tsv)
		}
		return d
	}

	queries := []string{"alpha", "alpha & beta", "alpha | deltaonly", "common & !epsilon"}
	for _, killBase := range []bool{false, true} {
		delta := makeDelta(killBase)
		var sc BP128Scratch
		hits := make([]BM25Hit, 0, 16)
		for _, qs := range queries {
			q := mustParseTSQuery(t, qs)
			// Warm up scratch slices.
			for range 5 {
				if _, h, err := CountExactWithDeltaInto(base, delta, q, &sc); err != nil || !h {
					t.Fatalf("warmup count %q kill=%v: err=%v h=%v", qs, killBase, err, h)
				}
				var h bool
				var err error
				hits, h, err = SearchBM25ExactWithDeltaInto(base, delta, q, 16, hits[:0], &sc)
				if err != nil || !h {
					t.Fatalf("warmup bm25 %q kill=%v: err=%v h=%v", qs, killBase, err, h)
				}
			}
			cAllocs := testing.AllocsPerRun(50, func() {
				if _, _, err := CountExactWithDeltaInto(base, delta, q, &sc); err != nil {
					t.Fatal(err)
				}
			})
			if cAllocs != 0 {
				t.Fatalf("CountExactWithDeltaInto %q kill=%v: got %.2f allocs/run, want 0.00", qs, killBase, cAllocs)
			}
			bAllocs := testing.AllocsPerRun(50, func() {
				var err error
				hits, _, err = SearchBM25ExactWithDeltaInto(base, delta, q, 16, hits[:0], &sc)
				if err != nil {
					t.Fatal(err)
				}
			})
			if bAllocs != 0 {
				t.Fatalf("SearchBM25ExactWithDeltaInto %q kill=%v: got %.2f allocs/run, want 0.00", qs, killBase, bAllocs)
			}
		}
	}
}

func TestBP128DeltaLaterBlockTopKRegression(t *testing.T) {
	// Place low-scoring tf=1 base docs in early blocks and high-scoring tf=5
	// short base docs in later blocks with an active delta overlay (tombstone +
	// insert) so liveAvgLen differs from base.avgDocLen.
	builder := NewBP128Builder(ConfigSimple)
	const baseDocs = 1024
	for d := range baseDocs {
		switch d {
		case 700:
			builder.AddDocBytes([]byte("alpha alpha alpha alpha alpha"))
		case 850:
			builder.AddDocBytes([]byte("alpha alpha alpha beta beta"))
		case 950:
			builder.AddDocBytes([]byte("alpha alpha alpha alpha gamma"))
		default:
			if d%3 == 0 {
				builder.AddDocBytes([]byte("alpha beta pad1 pad2 pad3 pad4 pad5 pad6 pad7 pad8"))
			} else {
				builder.AddDocBytes([]byte("alpha gamma pad1 pad2 pad3 pad4 pad5 pad6 pad7 pad8 pad9 pad10"))
			}
		}
	}
	base := builder.Build()
	delta := NewBP128DeltaOverlay(base.NumDocs())
	delta.Kill(5, base.DocLen(5))
	delta.Kill(12, base.DocLen(12))
	var tsv TSVector
	ToTSVectorBytesInto(&tsv, ConfigSimple, []byte("alpha deltaextra pad1 pad2 pad3 pad4 pad5"))
	delta.AddTSVector(&tsv)

	var sc BP128Scratch
	for _, qs := range []string{"alpha", "alpha | beta", "alpha & gamma", "alpha & !beta"} {
		q := mustParseTSQuery(t, qs)
		exhaustive, handled, err := SearchBM25ExactWithDeltaInto(base, delta, q, baseDocs+delta.DeltaDocs(), nil, &sc)
		if err != nil || !handled {
			t.Fatalf("exhaustive %q: handled=%v err=%v", qs, handled, err)
		}
		for _, k := range []int{1, 2, 5} {
			got, gHandled, gErr := SearchBM25ExactWithDeltaInto(base, delta, q, k, nil, &sc)
			if gErr != nil || !gHandled {
				t.Fatalf("query %q k=%d: handled=%v err=%v", qs, k, gHandled, gErr)
			}
			want := exhaustive
			if len(want) > k {
				want = want[:k]
			}
			if len(got) != len(want) {
				t.Fatalf("query %q k=%d: len got=%d want=%d", qs, k, len(got), len(want))
			}
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("query %q k=%d hit[%d]: got=%+v want=%+v", qs, k, i, got[i], want[i])
				}
			}
		}
		hits := make([]BM25Hit, 0, 5)
		for range 5 {
			hits, _, err = SearchBM25ExactWithDeltaInto(base, delta, q, 5, hits[:0], &sc)
			if err != nil {
				t.Fatal(err)
			}
		}
		allocs := testing.AllocsPerRun(50, func() {
			var err error
			hits, _, err = SearchBM25ExactWithDeltaInto(base, delta, q, 5, hits[:0], &sc)
			if err != nil {
				t.Fatal(err)
			}
		})
		if allocs != 0 {
			t.Fatalf("query %q: got %.2f allocs/run, want 0.00", qs, allocs)
		}
	}
}

func assertBMWStrictlyConservative(t *testing.T, label string, idx *BP128Index, bmw *BP128BMWIndex) {
	t.Helper()
	if idx.NumTerms() == 0 || len(idx.blockMeta) == 0 {
		return
	}
	if bmw == nil || bmw.idx != idx {
		t.Fatalf("%s: expected non-nil BMW bound to idx", label)
	}
	var docs [bp128BlockDocs]uint32
	var tfs [bp128BlockDocs]uint32
	for ti := range idx.NumTerms() {
		bs := int(idx.termBlockOffs[ti])
		be := int(idx.termBlockOffs[ti+1])
		idf := bm25IDF(idx.numDocs, int(idx.termDF[ti]))
		termBound := bmw.TermMaxScore(ti)
		var prev uint32
		hasPrev := false
		for bi := bs; bi < be; bi++ {
			blk := idx.blockMeta[bi]
			cnt := int(blk.count)
			docBytes := bp128PackedBytes(cnt, blk.docBits)
			tfBytes := bp128PackedBytes(cnt, blk.tfBits)
			rawDocs := idx.postings[blk.dataOff : blk.dataOff+uint32(docBytes)]
			rawTFs := idx.postings[blk.dataOff+uint32(docBytes) : blk.dataOff+uint32(docBytes+tfBytes)]
			if cnt == bp128BlockDocs {
				bp128Unpack128Impl(rawDocs, blk.docBits, &docs)
				bp128Unpack128Impl(rawTFs, blk.tfBits, &tfs)
			} else {
				bp128UnpackBlockScalar(rawDocs, cnt, blk.docBits, docs[:cnt])
				bp128UnpackBlockScalar(rawTFs, cnt, blk.tfBits, tfs[:cnt])
			}
			bBound := bmw.BlockMaxScore(ti, bi)
			if bBound > termBound {
				t.Fatalf("%s: ti=%d bi=%d blockBound=%g > termBound=%g", label, ti, bi, bBound, termBound)
			}
			for i := range cnt {
				if hasPrev {
					prev = prev + docs[i] + 1
				} else {
					prev = docs[i]
					hasPrev = true
				}
				sc := bm25Score(idf, tfs[i]+1, idx.docLens[prev], idx.avgDocLen)
				if sc > bBound {
					t.Fatalf("%s: ti=%d bi=%d doc=%d score=%g > blockBound=%g (q=%d)",
						label, ti, bi, prev, sc, bBound, bmw.blockMaxQ[bi])
				}
				if sc > termBound {
					t.Fatalf("%s: ti=%d bi=%d doc=%d score=%g > termBound=%g",
						label, ti, bi, prev, sc, termBound)
				}
			}
		}
	}
}

func TestBP128DeltaReuseBMWStrictlyConservativeAndParity(t *testing.T) {
	base := NewBP128Builder(ConfigSimple).Build()
	var bmw *BP128BMWIndex
	var msc BP128MergeScratch
	delta := NewBP128DeltaOverlay(0)
	liveDocs := make(map[uint32]string)
	var tsv TSVector

	// Multi-wave insert + delete + update + oscillating doc lengths across >4,000 docs.
	docSeq := 0
	for wave := range 6 {
		// Alternate short and long waves so avgDocLen oscillates up and down.
		pad := ""
		if wave%2 == 1 {
			pad = " p1 p2 p3 p4 p5 p6 p7 p8 p9 p10 p11 p12 p13 p14 p15"
		}
		for i := range 700 {
			text := makeDeltaTestDoc(docSeq) + pad
			if wave == 2 && i < 20 {
				text = "wave2only common"
			}
			ToTSVectorBytesInto(&tsv, ConfigSimple, []byte(text))
			id := delta.AddTSVector(&tsv)
			liveDocs[id] = text
			docSeq++
		}
		if wave >= 1 {
			// Kill a mix of base docs and delta docs.
			for kill := uint32(wave * 17); kill < uint32(docSeq); kill += 97 {
				if _, ok := liveDocs[kill]; !ok {
					continue
				}
				if delta.Kill(kill, base.DocLen(kill)) {
					delete(liveDocs, kill)
				}
			}
		}
		// Extinguish "wave2only" on wave 4.
		if wave == 4 {
			for id, txt := range liveDocs {
				if txt == "wave2only common" {
					if delta.Kill(id, base.DocLen(id)) {
						delete(liveDocs, id)
					}
				}
			}
		}
		// Add a delta-only term whose doc is immediately killed (termLiveDF == 0).
		ToTSVectorBytesInto(&tsv, ConfigSimple, []byte("ghostterm alpha"))
		ghostID := delta.AddTSVector(&tsv)
		delta.Kill(ghostID, 0)

		base, bmw = MergeBP128DeltaReuse(base, delta, bmw, &msc)
		delta.Reset(base.NumDocs())
		assertBMWStrictlyConservative(t, fmt.Sprintf("wave=%d", wave), base, bmw)
	}

	// Build ground-truth reference index over live docs.
	liveIDs := make([]uint32, 0, len(liveDocs))
	for id := range liveDocs {
		liveIDs = append(liveIDs, id)
	}
	slices.Sort(liveIDs)
	refBuilder := NewBP128Builder(ConfigSimple)
	for _, id := range liveIDs {
		refBuilder.AddDocBytes([]byte(liveDocs[id]))
	}
	ref := refBuilder.Build()

	queries := []string{"alpha", "beta", "common", "alpha & beta", "alpha | gamma", "wave2only", "ghostterm"}
	var sc, refSc BP128Scratch
	var bmwSc BP128BMWScratch
	for _, qs := range queries {
		q := mustParseTSQuery(t, qs)
		gotCount, handled, err := base.CountExactInto(q, &sc, nil)
		if err != nil || !handled {
			t.Fatalf("count %q: handled=%v err=%v", qs, handled, err)
		}
		refCount, _, _ := ref.CountExactInto(q, &refSc, nil)
		if gotCount != refCount {
			t.Fatalf("count %q: got %d want %d", qs, gotCount, refCount)
		}
		gotBMW, bHandled, bErr := bmw.SearchTSQueryBMWInto(q, 15, nil, &bmwSc)
		if bErr != nil || !bHandled {
			t.Fatalf("bmw %q: handled=%v err=%v", qs, bHandled, bErr)
		}
		refHits, _, _ := base.SearchBM25ExactInto(q, base.NumDocs(), nil, &sc)
		if len(refHits) > 15 {
			refHits = refHits[:15]
		}
		if len(gotBMW) != len(refHits) {
			t.Fatalf("bmw %q len: got %d want %d", qs, len(gotBMW), len(refHits))
		}
		for i := range refHits {
			if gotBMW[i].DocID != refHits[i].DocID || math.Float32bits(gotBMW[i].Score) != math.Float32bits(refHits[i].Score) {
				t.Fatalf("bmw %q hit[%d]: got=%+v want=%+v", qs, i, gotBMW[i], refHits[i])
			}
		}
	}

	// CompactPostings + PGB1 round-trip must preserve exact counts and scores.
	msc.CompactPostings(base)
	if base.HasDeadPostingBytes() {
		t.Fatalf("expected zero dead posting bytes after CompactPostings")
	}
	raw := base.MarshalAppend(nil)
	rt, err := UnmarshalBP128Index(raw)
	if err != nil {
		t.Fatalf("UnmarshalBP128Index: %v", err)
	}
	for _, qs := range queries {
		q := mustParseTSQuery(t, qs)
		gotCount, _, _ := rt.CountExactInto(q, &sc, nil)
		refCount, _, _ := ref.CountExactInto(q, &refSc, nil)
		if gotCount != refCount {
			t.Fatalf("roundtrip count %q: got %d want %d", qs, gotCount, refCount)
		}
	}
}

func TestBP128DeltaReuseDeadBaseBlockBoundaries(t *testing.T) {
	// Create a multi-block term "span" across 350 docs (blocks: 128, 128, 94)
	// plus "onlyfirst" in block 0 (completely killed) and "onlyb0" with block 0 killed.
	builder := NewBP128Builder(ConfigSimple)
	liveDocs := make(map[uint32]string)
	for i := range 350 {
		txt := fmt.Sprintf("span u%d", i)
		if i < 10 {
			txt += " onlyfirst"
		}
		if i >= 120 && i < 260 {
			txt += " midband"
		}
		builder.AddDocBytes([]byte(txt))
		liveDocs[uint32(i)] = txt
	}
	base := builder.Build()
	bmw := BuildBP128BMW(base)
	var msc BP128MergeScratch
	delta := NewBP128DeltaOverlay(base.NumDocs())

	// Kill all "onlyfirst" docs (0..9), middle block doc 150, and a doc in block 2 (300).
	for _, k := range []uint32{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 150, 300} {
		delta.Kill(k, base.DocLen(k))
		delete(liveDocs, k)
	}
	var tsv TSVector
	ToTSVectorBytesInto(&tsv, ConfigSimple, []byte("span fresh"))
	id := delta.AddTSVector(&tsv)
	liveDocs[id] = "span fresh"

	base, bmw = MergeBP128DeltaReuse(base, delta, bmw, &msc)
	assertBMWStrictlyConservative(t, "boundaries", base, bmw)

	var sc BP128Scratch
	for _, tc := range []struct {
		q    string
		want int64
	}{
		{"span", int64(len(liveDocs))},
		{"onlyfirst", 0},
		{"midband", 139},
		{"fresh", 1},
		{"span & midband", 139},
		{"span & fresh", 1},
	} {
		got, handled, err := base.CountExactInto(mustParseTSQuery(t, tc.q), &sc, nil)
		if err != nil || !handled || got != tc.want {
			t.Fatalf("query %q: got=%d handled=%v err=%v want=%d", tc.q, got, handled, err, tc.want)
		}
	}
}

func TestBP128DeltaNonReuseLeavesBaseImmutable(t *testing.T) {
	builder := NewBP128Builder(ConfigSimple)
	for i := range 300 {
		builder.AddDocBytes([]byte(makeDeltaTestDoc(i)))
	}
	base := builder.Build()
	beforeRaw := base.MarshalAppend(nil)

	delta := NewBP128DeltaOverlay(base.NumDocs())
	delta.Kill(5, base.DocLen(5))
	delta.Kill(128, base.DocLen(128))
	var tsv TSVector
	ToTSVectorBytesInto(&tsv, ConfigSimple, []byte("alpha newword"))
	delta.AddTSVector(&tsv)

	merged := MergeBP128Delta(base, delta)
	afterRaw := base.MarshalAppend(nil)
	if !slices.Equal(beforeRaw, afterRaw) {
		t.Fatalf("MergeBP128Delta mutated base index")
	}
	var sc BP128Scratch
	if got, _, _ := merged.CountExactInto(mustParseTSQuery(t, "newword"), &sc, nil); got != 1 {
		t.Fatalf("merged newword count=%d want 1", got)
	}
	if got, _, _ := base.CountExactInto(mustParseTSQuery(t, "newword"), &sc, nil); got != 0 {
		t.Fatalf("base newword count=%d want 0", got)
	}
}

func TestBP128DeltaFullBlockWithDeletedDeltaDoc(t *testing.T) {
	b := NewBP128Builder(ConfigSimple)
	for range bp128BlockDocs {
		b.AddDocBytes([]byte("alpha"))
	}
	delta := NewBP128DeltaOverlay(bp128BlockDocs)
	var v TSVector
	dead := delta.AddTSVector(ToTSVectorInto(&v, ConfigSimple, "alpha"))
	live := delta.AddTSVector(ToTSVectorInto(&v, ConfigSimple, "alpha alpha"))
	delta.Kill(dead, 0)

	// The entire base block can be copied. Its new tail must still be
	// read from this term's delta list, skipping the deleted document.
	q := mustParseTSQuery(t, "alpha")
	for _, reuse := range []bool{false, true} {
		base := b.Build()
		var merged *BP128Index
		if reuse {
			var bmw *BP128BMWIndex
			merged, bmw = MergeBP128DeltaReuse(base, delta, BuildBP128BMW(base), &BP128MergeScratch{})
			assertBMWStrictlyConservative(t, "full block", merged, bmw)
		} else {
			merged = MergeBP128Delta(base, delta)
		}
		hits, err := merged.SearchBM25Into(q, bp128BlockDocs+2, nil, nil)
		if err != nil || len(hits) != bp128BlockDocs+1 || hits[0].DocID != live {
			t.Fatalf("reuse=%v got %d hits, err=%v, want %d with doc %d first", reuse, len(hits), err, bp128BlockDocs+1, live)
		}
	}
}

func BenchmarkBP128DeltaMerge(b *testing.B) {
	ftsDocs := []string{
		"distributed consensus raft linearizable transaction log replication quorum leader",
		"columnar compression bitpacking simd neon avx2 zero allocation cache line",
		"hybrid vector search rabitq quantization bm25 roaring bitmap filter topk",
		"postgres wire protocol prepared statement streaming cursor execution batch",
		"secondary index postings delta encoding prefix dictionary lookup btree",
		"full text ranking inverted list block max wand topk fusion scoring",
		"sparse lexical retrieval learned weights inverted posting list query",
		"memory pool slab allocator pointer free garbage collection pause latency",
	}
	for _, tc := range []struct {
		name     string
		docs     int
		highCard bool
	}{
		{"pgcompare_12k", 12000, false},
		{"pgcompare_50k", 50000, false},
		{"highcard_50k", 50000, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			for b.Loop() {
				base := NewBP128Builder(ConfigSimple).Build()
				var bmw *BP128BMWIndex
				var msc BP128MergeScratch
				delta := NewBP128DeltaOverlay(0)
				var tsv TSVector
				for i := range tc.docs {
					var text string
					if tc.highCard {
						text = fmt.Sprintf("%s u%d t%d", ftsDocs[i%len(ftsDocs)], i, i%500)
					} else {
						text = fmt.Sprintf("%s doc%d", ftsDocs[i%len(ftsDocs)], i%53)
					}
					ToTSVectorBytesInto(&tsv, ConfigSimple, []byte(text))
					delta.AddTSVector(&tsv)
					if delta.ShouldMerge(DefaultBP128DeltaMaxDocs) {
						base, bmw = MergeBP128DeltaReuse(base, delta, bmw, &msc)
						delta.Reset(base.NumDocs())
					}
				}
			}
		})
	}
}
