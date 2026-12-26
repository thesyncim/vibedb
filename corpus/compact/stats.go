package compact

import (
	"fmt"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/corpus/delta"
	"github.com/thesyncim/vibedb/corpus/lexstats"
	"github.com/thesyncim/vibedb/internal/bytemap"
)

// baseStats adapts a BaseReader to the exact base statistics and hooks that
// lexstats needs for zero-double-count reconciliation against a delta stack.
func baseStats(base BaseReader) lexstats.BaseCorpusStats {
	st := lexstats.BaseCorpusStats{
		BaseGen:     base.Gen(),
		DocCount:    uint64(base.DocCount()),
		TotalDocLen: base.TotalTokens(),
		DocLenFn: func(ord uint32) (uint32, bool) {
			_, tokens, err := base.DocMeta(ord)
			return tokens, err == nil
		},
		ResolveExternalID: base.LookupExternalID,
		BaseDocTermsFn: func(ord uint32, fn func(term string) bool) {
			doc, err := base.Doc(ord)
			if err != nil {
				return
			}
			for _, tf := range doc.Terms {
				if !fn(tf.Term) {
					return
				}
			}
		},
	}
	base.ForEachTerm(func(term string, df uint64) bool {
		st.Terms = append(st.Terms, lexstats.BaseTermStats{Term: term, DF: df})
		return true
	})
	return st
}

// reconciledStats returns the exact lexical statistics of a view as computed
// by lexstats from the base statistics and the delta stack.
func reconciledStats(v View) (*lexstats.Builder, error) {
	stack := v.Stack
	if stack == nil {
		empty, err := delta.OpenStackBytes(nil, delta.WithExpectedBaseGen(v.Base.Gen()))
		if err != nil {
			return nil, err
		}
		defer func() { _ = empty.Close() }()
		stack = empty
	}
	return lexstats.Reconcile(baseStats(v.Base), stack)
}

// lexCounts is a direct recount of lexical statistics from materialized docs.
type lexCounts struct {
	docs        uint64
	totalTokens uint64
	df          bytemap.Table[uint64]
}

func countLexical(docs []Doc) (lexCounts, error) {
	c := lexCounts{docs: uint64(len(docs))}
	for i := range docs {
		total, carry := bits.Add64(c.totalTokens, uint64(docs[i].TokenCount), 0)
		if carry != 0 {
			return c, fmt.Errorf("%w: total token count overflows", ErrInvalidBase)
		}
		c.totalTokens = total
		for _, tf := range docs[i].Terms {
			if p, ok := c.df.GetPtrString(tf.Term); ok {
				*p++
			} else {
				c.df.PutString(tf.Term, 1)
			}
		}
	}
	return c, nil
}

// pureBaseStats builds the VLXS0001 image of a freshly compacted base.
func pureBaseStats(baseGen uint64, c lexCounts) ([]byte, lexstats.Summary, error) {
	b, err := lexstats.NewBuilder(lexstats.BuilderConfig{
		BaseGen:         baseGen,
		LiveDocCount:    c.docs,
		LiveTotalDocLen: c.totalTokens,
	})
	if err != nil {
		return nil, lexstats.Summary{}, err
	}
	nTerms := c.df.Len()
	if nTerms == 0 {
		return b.BuildBytes()
	}
	type termDF struct {
		term string
		df   uint64
	}
	items := make([]termDF, 0, nTerms)
	c.df.Iterate(func(term []byte, df uint64) bool {
		items = append(items, termDF{term: string(term), df: df})
		return true
	})
	slices.SortFunc(items, func(a, b termDF) int {
		if a.term < b.term {
			return -1
		}
		if a.term > b.term {
			return 1
		}
		return 0
	})
	b.Reserve(len(items))
	for _, it := range items {
		if err := b.AddTerm(it.term, it.df); err != nil {
			return nil, lexstats.Summary{}, err
		}
	}
	return b.BuildBytes()
}
