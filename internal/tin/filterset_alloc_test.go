//go:build !race

package tin

import (
	"runtime"
	"runtime/debug"
	"testing"

	"github.com/thesyncim/vibedb/internal/filterset"
)

func assertTinZeroAllocsExact(t *testing.T, name string, runs int, fn func()) {
	t.Helper()
	if allocs := testing.AllocsPerRun(runs, fn); allocs != 0 {
		t.Fatalf("%s allocated %v allocs/op, want 0", name, allocs)
	}
	prev := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prev)
	prevGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(prevGC)
	fn()
	var lastDelta uint64
	for range 3 {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		for range runs {
			fn()
		}
		runtime.ReadMemStats(&after)
		lastDelta = after.Mallocs - before.Mallocs
		if lastDelta == 0 {
			return
		}
		runtime.Gosched()
	}
	t.Fatalf("%s caused %d total mallocs across %d runs, want 0", name, lastDelta, runs)
}

func TestTINFilterSetZeroAlloc(t *testing.T) {
	const (
		nBase = 600
		total = nBase + 40
		topK  = 10
	)
	baseIdx, sr, lay, _ := buildFilterTestCorpus(t, nBase)

	fs := filterset.New(total)
	for ord := uint32(1); ord < total; ord += 7 {
		fs.Set(ord)
	}

	qTerm, err := lay.ParseTINQL("common")
	if err != nil {
		t.Fatal(err)
	}
	qOr, err := lay.ParseTINQL("alpha OR beta OR gamma")
	if err != nil {
		t.Fatal(err)
	}
	qAnd, err := lay.ParseTINQL("alpha AND beta")
	if err != nil {
		t.Fatal(err)
	}

	var sc SealedReadScratch
	out := make([]Scored, 0, topK)

	// Warm up Index, SealedReader, and Layered scratch buffers.
	for _, q := range []Query{qTerm, qOr, qAnd} {
		_, _ = baseIdx.ScoreFilteredInto(q, topK, fs, nil, &sc, out[:0])
		_, _ = sr.ScoreFilteredInto(q, topK, fs, nil, &sc, out[:0])
		_, _ = lay.ScoreFilteredInto(q, topK, fs, nil, &sc, out[:0])
	}

	assertTinZeroAllocsExact(t, "Index.ScoreFilteredInto_Term", 100, func() {
		res, err := baseIdx.ScoreFilteredInto(qTerm, topK, fs, nil, &sc, out[:0])
		if err != nil || len(res) == 0 {
			panic("index term failed")
		}
	})
	assertTinZeroAllocsExact(t, "Index.ScoreFilteredInto_Or", 100, func() {
		res, err := baseIdx.ScoreFilteredInto(qOr, topK, fs, nil, &sc, out[:0])
		if err != nil || len(res) == 0 {
			panic("index or failed")
		}
	})
	assertTinZeroAllocsExact(t, "Index.ScoreFilteredInto_And", 100, func() {
		res, err := baseIdx.ScoreFilteredInto(qAnd, topK, fs, nil, &sc, out[:0])
		if err != nil || len(res) == 0 {
			panic("index and failed")
		}
	})
	assertTinZeroAllocsExact(t, "SealedReader.ScoreFilteredInto_Or", 100, func() {
		res, err := sr.ScoreFilteredInto(qOr, topK, fs, nil, &sc, out[:0])
		if err != nil || len(res) == 0 {
			panic("sr or failed")
		}
	})
	assertTinZeroAllocsExact(t, "Layered.ScoreFilteredInto_Term", 100, func() {
		res, err := lay.ScoreFilteredInto(qTerm, topK, fs, nil, &sc, out[:0])
		if err != nil || len(res) == 0 {
			panic("layered term failed")
		}
	})
	assertTinZeroAllocsExact(t, "Layered.ScoreFilteredInto_Or", 100, func() {
		res, err := lay.ScoreFilteredInto(qOr, topK, fs, nil, &sc, out[:0])
		if err != nil || len(res) == 0 {
			panic("layered or failed")
		}
	})
	assertTinZeroAllocsExact(t, "Layered.ScoreFilteredInto_And", 100, func() {
		res, err := lay.ScoreFilteredInto(qAnd, topK, fs, nil, &sc, out[:0])
		if err != nil || len(res) == 0 {
			panic("layered and failed")
		}
	})

	// Non-identity OrdinalResolver must also run with 0 allocs/op on warm scratch.
	res := &identityTestResolver{limit: total}
	for _, q := range []Query{qTerm, qOr, qAnd} {
		_, _ = baseIdx.ScoreFilteredInto(q, topK, fs, res, &sc, out[:0])
		_, _ = sr.ScoreFilteredInto(q, topK, fs, res, &sc, out[:0])
		_, _ = lay.ScoreFilteredInto(q, topK, fs, res, &sc, out[:0])
	}
	assertTinZeroAllocsExact(t, "Index.ScoreFilteredInto_Resolver_Or", 100, func() {
		got, err := baseIdx.ScoreFilteredInto(qOr, topK, fs, res, &sc, out[:0])
		if err != nil || len(got) == 0 {
			panic("index resolver or failed")
		}
	})
	assertTinZeroAllocsExact(t, "Layered.ScoreFilteredInto_Resolver_Or", 100, func() {
		got, err := lay.ScoreFilteredInto(qOr, topK, fs, res, &sc, out[:0])
		if err != nil || len(got) == 0 {
			panic("layered resolver or failed")
		}
	})
}

type identityTestResolver struct {
	limit uint32
}

func (r *identityTestResolver) ResolveOrdinal(docID uint64) (uint32, bool) {
	if docID >= uint64(r.limit) {
		return 0, false
	}
	return uint32(docID), true
}
