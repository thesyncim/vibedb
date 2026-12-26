package pgfts

import (
	"fmt"
	"math"
	"math/rand"
	"testing"
)

func TestBP128DeltaReuseFromNilScratchNoAliasCorruption(t *testing.T) {
	var sc BP128MergeScratch
	var tsv TSVector
	d1 := NewBP128DeltaOverlay(0)
	terms := []string{"alpha", "beta", "gamma", "delta", "omega", "needle"}
	for i := range 260 {
		txt := fmt.Sprintf("%s %s doc%d", terms[i%len(terms)], terms[(i*3)%len(terms)], i)
		ToTSVectorBytesInto(&tsv, ConfigSimple, []byte(txt))
		d1.AddTSVector(&tsv)
	}
	base, bmw := MergeBP128DeltaReuse(nil, d1, nil, &sc)
	if base == nil || bmw == nil {
		t.Fatal("expected non-nil base and bmw")
	}

	// Second merge appends new postings and kills doc 0..50, creating deadPostingBytes.
	d2 := NewBP128DeltaOverlay(base.NumDocs())
	for i := range 50 {
		d2.Kill(uint32(i), base.DocLen(uint32(i)))
	}
	for i := range 40 {
		txt := fmt.Sprintf("alpha needle extra%d", i)
		ToTSVectorBytesInto(&tsv, ConfigSimple, []byte(txt))
		d2.AddTSVector(&tsv)
	}
	base, bmw = MergeBP128DeltaReuse(base, d2, bmw, &sc)
	if !base.HasDeadPostingBytes() {
		t.Fatal("expected dead posting bytes after killing base docs in reuse merge")
	}

	q := mustParseTSQuery(t, "alpha & needle")
	var beforeSc BP128Scratch
	wantCount, ok, err := base.CountExactInto(q, &beforeSc, nil)
	if err != nil || !ok {
		t.Fatalf("CountExactInto before compact: ok=%v err=%v", ok, err)
	}
	wantHits, ok, err := base.SearchBM25ExactInto(q, 20, nil, &beforeSc)
	if err != nil || !ok {
		t.Fatalf("SearchBM25ExactInto before compact: ok=%v err=%v", ok, err)
	}

	// Previously, sc.postings still aliased base.postings and CompactPostings
	// overwrote live blocks in place.
	sc.CompactPostings(base)
	if base.HasDeadPostingBytes() {
		t.Fatal("expected zero dead posting bytes after CompactPostings")
	}

	gotCount, ok, err := base.CountExactInto(q, &beforeSc, nil)
	if err != nil || !ok || gotCount != wantCount {
		t.Fatalf("CountExactInto after compact: got=%d want=%d ok=%v err=%v", gotCount, wantCount, ok, err)
	}
	var bmwSc BP128BMWScratch
	gotHits, ok, err := bmw.SearchTSQueryBMWInto(q, 20, nil, &bmwSc)
	if err != nil || !ok {
		t.Fatalf("BMW after compact: ok=%v err=%v", ok, err)
	}
	if len(gotHits) != len(wantHits) {
		t.Fatalf("BMW hits len after compact: got=%d want=%d", len(gotHits), len(wantHits))
	}
	for i := range wantHits {
		if gotHits[i].DocID != wantHits[i].DocID || math.Float32bits(gotHits[i].Score) != math.Float32bits(wantHits[i].Score) {
			t.Fatalf("hit[%d] mismatch after compact: got=%+v want=%+v", i, gotHits[i], wantHits[i])
		}
	}
}

func TestBP128CompactPostingsSelfAliasSafe(t *testing.T) {
	b := NewBP128Builder(ConfigSimple)
	for i := range 200 {
		b.AddDocBytes([]byte(fmt.Sprintf("common t%d", i%10)))
	}
	base := b.Build()
	d := NewBP128DeltaOverlay(base.NumDocs())
	for i := range 100 {
		d.Kill(uint32(i), base.DocLen(uint32(i)))
	}
	var sc BP128MergeScratch
	base, _ = MergeBP128DeltaReuse(base, d, nil, &sc)
	if !base.HasDeadPostingBytes() {
		t.Fatal("expected dead posting bytes")
	}

	q := mustParseTSQuery(t, "common & t5")
	var qs BP128Scratch
	want, _, _ := base.CountExactInto(q, &qs, nil)

	// Explicitly pass a subslice aliasing base.postings.
	_ = base.CompactPostings(base.postings[:0])
	got, ok, err := base.CountExactInto(q, &qs, nil)
	if err != nil || !ok || got != want {
		t.Fatalf("self-aliased CompactPostings corrupted index: got=%d want=%d ok=%v err=%v", got, want, ok, err)
	}
}

func TestBP128DeltaDeleteUpdateMergeBMWExactVsBruteForce(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	vocab := []string{"alpha", "beta", "gamma", "delta", "epsilon", "zeta"}
	live := make(map[uint32]string)
	b := NewBP128Builder(ConfigSimple)
	for i := range 320 {
		n := 2 + rng.Intn(6)
		txt := ""
		for j := range n {
			if j > 0 {
				txt += " "
			}
			txt += vocab[rng.Intn(len(vocab))]
		}
		b.AddDocBytes([]byte(txt))
		live[uint32(i)] = txt
	}
	base := b.Build()
	bmw := BuildBP128BMW(base)
	var msc BP128MergeScratch
	var tsv TSVector

	queries := []string{"alpha", "alpha | beta", "alpha & gamma", "beta & !delta"}
	for wave := range 5 {
		d := NewBP128DeltaOverlay(base.NumDocs())
		var victims []uint32
		for docID := range live {
			if rng.Intn(100) < 15 {
				victims = append(victims, docID)
			}
		}
		for _, id := range victims {
			d.Kill(id, base.DocLen(id))
			delete(live, id)
		}
		for range 30 + wave*5 {
			n := 2
			if wave%2 == 1 {
				n = 12 + rng.Intn(8)
			}
			txt := ""
			for j := range n {
				if j > 0 {
					txt += " "
				}
				txt += vocab[rng.Intn(len(vocab))]
			}
			ToTSVectorBytesInto(&tsv, ConfigSimple, []byte(txt))
			id := d.AddTSVector(&tsv)
			live[id] = txt
		}

		// Verify live delta query exactness before merge.
		var qSc BP128Scratch
		for _, qs := range queries {
			q := mustParseTSQuery(t, qs)
			if _, ok, err := CountExactWithDeltaInto(base, d, q, &qSc); err != nil || !ok {
				t.Fatalf("wave %d delta count %q: ok=%v err=%v", wave, qs, ok, err)
			}
		}

		base, bmw = MergeBP128DeltaReuse(base, d, bmw, &msc)
		if wave == 2 || wave == 4 {
			msc.CompactPostings(base)
		}

		// Rebuild brute-force reference with identical docIDs (empty string for dead slots).
		refB := NewBP128Builder(ConfigSimple)
		for id := uint32(0); id < uint32(base.NumDocs()); id++ {
			refB.AddDocBytes([]byte(live[id]))
		}
		ref := refB.Build()
		var refSc BP128Scratch
		var bmwSc BP128BMWScratch
		for _, qs := range queries {
			q := mustParseTSQuery(t, qs)
			gc, gok, gerr := base.CountExactInto(q, &qSc, nil)
			rc, rok, rerr := ref.CountExactInto(q, &refSc, nil)
			if gerr != nil || rerr != nil || !gok || !rok || gc != rc {
				t.Fatalf("wave %d count %q: got=%d(%v,%v) want=%d(%v,%v)", wave, qs, gc, gok, gerr, rc, rok, rerr)
			}
			if qs != "beta & !delta" {
				gh, gok, gerr := bmw.SearchTSQueryBMWInto(q, 12, nil, &bmwSc)
				rh, rok, rerr := base.SearchBM25ExactInto(q, 12, nil, &qSc)
				if gerr != nil || rerr != nil || !gok || !rok || len(gh) != len(rh) {
					t.Fatalf("wave %d bmw %q: got len=%d(%v,%v) want len=%d(%v,%v)", wave, qs, len(gh), gok, gerr, len(rh), rok, rerr)
				}
				for i := range rh {
					if gh[i].DocID != rh[i].DocID || math.Float32bits(gh[i].Score) != math.Float32bits(rh[i].Score) {
						t.Fatalf("wave %d bmw %q hit[%d]: got=%+v want=%+v", wave, qs, i, gh[i], rh[i])
					}
				}
			}
		}
	}
}
