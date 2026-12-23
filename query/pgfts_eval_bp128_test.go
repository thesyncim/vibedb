package query

import (
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/pgfts"
)

func TestPGFTSBP128SessionParityFallbackAndZeroAllocs(t *testing.T) {
	docs := []string{
		"quantum lattice storage engine durable raft consensus",
		"quantum quantum search posting bitmap compression",
		"columnar execution engine vector simd query",
		"lattice cryptography durable snapshot checkpoint",
		"raft consensus quantum storage durability",
	}
	builder := pgfts.NewBP128Builder(pgfts.ConfigEnglish)
	for _, d := range docs {
		builder.AddDocBytes([]byte(d))
	}
	idx := builder.Build()

	var sess PGFTSBP128Session
	hits := make([]pgfts.BM25Hit, 0, 5)

	// Nil index fails closed.
	if _, handled, err := sess.SearchPlainTopKInto(nil, pgfts.ConfigEnglish, "quantum", 5, hits); err != nil || handled {
		t.Fatalf("nil index: handled=%v err=%v", handled, err)
	}

	// Plain query matches direct BP128Index output.
	got, handled, err := sess.SearchPlainTopKInto(idx, pgfts.ConfigEnglish, "quantum lattice", 5, hits)
	if err != nil || !handled || len(got) == 0 {
		t.Fatalf("plain query: handled=%v len=%d err=%v", handled, len(got), err)
	}
	var q pgfts.TSQuery
	pgfts.PlainToTSQueryInto(&q, pgfts.ConfigEnglish, "quantum lattice")
	var sc pgfts.BP128Scratch
	want, _, err := idx.SearchBM25ExactInto(&q, 5, nil, &sc)
	if err != nil || len(got) != len(want) {
		t.Fatalf("len got=%d want=%d err=%v", len(got), len(want), err)
	}
	for i := range want {
		if got[i].DocID != want[i].DocID || math.Abs(float64(got[i].Score-want[i].Score)) > 1e-6 {
			t.Fatalf("rank %d got %+v want %+v", i, got[i], want[i])
		}
	}

	// Boolean tsquery.
	got, handled, err = sess.SearchTSQueryTopKInto(idx, "'quantum' & !'raft'", 5, got[:0])
	if err != nil || !handled || len(got) != 1 || got[0].DocID != 1 {
		t.Fatalf("boolean tsquery: got=%v handled=%v err=%v", got, handled, err)
	}

	// Phrase tsquery fails closed.
	if _, handled, err := sess.SearchTSQueryTopKInto(idx, "'quantum' <-> 'lattice'", 5, got[:0]); err != nil || handled {
		t.Fatalf("phrase fallback: handled=%v err=%v", handled, err)
	}

	// Warm zero-alloc gate.
	hits = make([]pgfts.BM25Hit, 0, 5)
	run := func() {
		var ok bool
		var e error
		hits, ok, e = sess.SearchTSQueryTopKInto(idx, "'quantum' & !'raft'", 5, hits)
		if e != nil || !ok {
			t.Fatalf("warm session failed: ok=%v err=%v", ok, e)
		}
	}
	for range 4 {
		run()
	}
	if allocs := testing.AllocsPerRun(50, run); allocs != 0 {
		t.Fatalf("PGFTSBP128Session warm allocs=%v, want 0", allocs)
	}
}
