package tin

import (
	"bytes"
	"fmt"
	"math/rand"
	"slices"
	"sort"
	"sync"
	"testing"
)

// vocabTerm returns a distinct lowercase term for n. Consecutive n scatter
// across the spelling order, so a table that only appended would be far from
// ordered.
func vocabTerm(n int) string {
	return fmt.Sprintf("t%07dx", (n*7919)%9999991)
}

func (ix *Index) vocabOrdered() bool {
	return slices.IsSortedFunc(ix.spellIdx, func(a, b spellEntry) int {
		return bytes.Compare(
			ix.spellArena[a.off:a.off+a.length],
			ix.spellArena[b.off:b.off+b.length],
		)
	})
}

// TestVocabularyOrdersOnceForABatchOfNewTerms pins the write path's cost
// shape: learning a term appends it, and the order is paid for by the first
// reader, once for every term learned since the last one.
func TestVocabularyOrdersOnceForABatchOfNewTerms(t *testing.T) {
	const terms = 2000
	ix := NewIndex()
	for n := range terms {
		ix.Add(DocID(n+1), vocabTerm(n))
	}
	if ix.spellTail != terms || len(ix.spellIdx) != terms {
		t.Fatalf("tail=%d table=%d after %d new terms without a reader",
			ix.spellTail, len(ix.spellIdx), terms)
	}
	if _, err := ix.ParseTINQL(`t0000000x TO t9999999x`); err != nil {
		t.Fatal(err)
	}
	if ix.spellTail != 0 || !ix.vocabOrdered() {
		t.Fatalf("tail=%d ordered=%v after a reader", ix.spellTail, ix.vocabOrdered())
	}
	// Known terms learn nothing, so they leave the table ordered.
	ix.Add(DocID(terms+1), vocabTerm(3)+" "+vocabTerm(5))
	if ix.spellTail != 0 {
		t.Fatalf("tail=%d after a document of known terms", ix.spellTail)
	}
}

// TestVocabularyOrderIsIndependentOfWhenReadersRan builds the same documents
// with readers interleaved at random points and with none until the end. The
// ordered table, and so the snapshot bytes, must not depend on when the
// order was established.
func TestVocabularyOrderIsIndependentOfWhenReadersRan(t *testing.T) {
	const docs = 1500
	rng := rand.New(rand.NewSource(11))
	text := make([]string, docs)
	for d := range text {
		var b bytes.Buffer
		for range 1 + rng.Intn(6) {
			b.WriteString(vocabTerm(rng.Intn(4000)))
			b.WriteByte(' ')
		}
		text[d] = b.String()
	}

	quiet := NewIndex()
	for d, s := range text {
		quiet.Add(DocID(d+1), s)
	}
	want, err := quiet.MarshalSnapshot()
	if err != nil {
		t.Fatal(err)
	}

	for _, seed := range []int64{1, 2, 3} {
		rng := rand.New(rand.NewSource(seed))
		ix := NewIndex()
		for d, s := range text {
			ix.Add(DocID(d+1), s)
			read := true
			switch rng.Intn(9) {
			case 0:
				if _, err := ix.ParseTINQL(`t1*`); err != nil {
					t.Fatal(err)
				}
			case 1:
				if _, err := ix.MarshalSnapshot(); err != nil {
					t.Fatal(err)
				}
			case 2:
				_ = ix.Clone()
			default:
				read = false
			}
			if read && (ix.spellTail != 0 || !ix.vocabOrdered()) {
				t.Fatalf("seed %d: a reader left the table unordered", seed)
			}
		}
		got, err := ix.MarshalSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("seed %d: snapshot differs from the build with no interleaved readers", seed)
		}
		if !ix.vocabOrdered() || ix.spellTail != 0 {
			t.Fatalf("seed %d: table unordered after the snapshot", seed)
		}
	}

	restored, err := UnmarshalSnapshot(want)
	if err != nil {
		t.Fatal(err)
	}
	if restored.spellTail != 0 || !restored.vocabOrdered() {
		t.Fatal("restored table is not ordered")
	}
	if clone := quiet.Clone(); clone.spellTail != 0 || !clone.vocabOrdered() ||
		len(clone.spellIdx) != len(quiet.spellIdx) {
		t.Fatal("clone's table is not the ordered table")
	}
}

// TestVocabularyRangeExpansionSeesTermsLearnedSinceTheLastOrdering checks the
// one expander that binary-searches the table against a model, across
// rounds that each learn terms landing before, inside and after the range.
func TestVocabularyRangeExpansionSeesTermsLearnedSinceTheLastOrdering(t *testing.T) {
	rng := rand.New(rand.NewSource(5))
	ix := NewIndex()
	known := map[string]bool{}
	next := DocID(1)
	for round := range 40 {
		for range 1 + rng.Intn(60) {
			term := vocabTerm(rng.Intn(3000))
			known[term] = true
			ix.Add(next, term)
			next++
		}
		lo, hi := vocabTerm(rng.Intn(3000)), vocabTerm(rng.Intn(3000))
		if lo > hi {
			lo, hi = hi, lo
		}
		var want []uint64
		for term := range known {
			if term >= lo && term <= hi {
				hash, _ := FoldTerm(term)
				want = append(want, hash)
			}
		}
		ix.rlockVocab()
		got := ix.expandRange(&lo, &hi)
		ordered := ix.vocabOrdered()
		ix.mu.RUnlock()
		if !ordered {
			t.Fatalf("round %d: table unordered under the reader's lock", round)
		}
		slices.Sort(want)
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Fatalf("round %d: range %q..%q expanded to %d terms, want %d",
				round, lo, hi, len(got), len(want))
		}
	}
}

// TestVocabularyMergeKeepsEveryTerm exercises the merge's three shapes: a
// tail entirely after the ordered prefix, entirely before it, and interleaved.
func TestVocabularyMergeKeepsEveryTerm(t *testing.T) {
	for name, order := range map[string][2][]string{
		"after":       {{"b", "c", "d"}, {"x", "y", "z"}},
		"before":      {{"x", "y", "z"}, {"b", "c", "d"}},
		"interleaved": {{"b", "m", "y"}, {"a", "c", "n", "x", "z"}},
		"single":      {{"m"}, {"a"}},
	} {
		ix := NewIndex()
		id := DocID(1)
		var all []string
		for _, batch := range order {
			for _, term := range batch {
				ix.Add(id, term)
				id++
				all = append(all, term)
			}
			ix.rlockVocab()
			ix.mu.RUnlock()
		}
		sort.Strings(all)
		var got []string
		for _, e := range ix.spellIdx {
			got = append(got, string(ix.spellArena[e.off:e.off+e.length]))
		}
		if !slices.Equal(got, all) {
			t.Fatalf("%s: table %q, want %q", name, got, all)
		}
		for _, e := range ix.spellIdx {
			if span, _ := ix.dict.Get(e.hash); span.off != e.off || span.length != e.length {
				t.Fatalf("%s: table entry and dictionary disagree for %q",
					name, ix.spellArena[e.off:e.off+e.length])
			}
		}
	}
}

// TestVocabularyOrderingUnderConcurrentReaders runs parsers against a writer
// that keeps learning terms. Under the race detector it checks that the
// in-place ordering only ever runs under the exclusive lock.
func TestVocabularyOrderingUnderConcurrentReaders(t *testing.T) {
	ix := NewIndex()
	const writes = 3000
	var readers sync.WaitGroup
	stop := make(chan struct{})
	for range 4 {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := ix.ParseTINQL(`t0000000x TO t5000000x`); err != nil {
					t.Error(err)
					return
				}
				if _, err := ix.ParseTINQL(`t12*`); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	for n := range writes {
		ix.Add(DocID(n+1), vocabTerm(n))
	}
	close(stop)
	readers.Wait()
	lo, hi := "t0000000x", "t9999999x"
	ix.rlockVocab()
	got := len(ix.expandRange(&lo, &hi))
	ix.mu.RUnlock()
	if got != writes {
		t.Fatalf("range over the whole vocabulary expanded to %d terms, want %d", got, writes)
	}
}

// BenchmarkVocabularyBuild measures learning distinct terms with no reader
// in between, the shape of an index build, at two vocabulary sizes. Work per
// new term that is proportional to the vocabulary already learned shows up
// as an ns/term ratio near the ratio of the two sizes.
func BenchmarkVocabularyBuild(b *testing.B) {
	for _, terms := range []int{50_000, 400_000} {
		b.Run(fmt.Sprintf("terms=%d", terms), func(b *testing.B) {
			texts := make([][]byte, terms)
			for n := range texts {
				texts[n] = []byte(vocabTerm(n))
			}
			b.ReportAllocs()
			for b.Loop() {
				ix := NewIndex()
				for n, text := range texts {
					ix.AddBytes(DocID(n+1), text)
				}
				ix.Seal()
				if ix.spellTail != 0 {
					b.Fatal("sealed index left its vocabulary unordered")
				}
			}
			b.ReportMetric(
				float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(terms),
				"ns/term",
			)
		})
	}
}
