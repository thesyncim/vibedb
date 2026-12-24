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
