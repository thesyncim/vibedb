package pgfts

import (
	"bytes"
	"slices"
)

// BP128GlobalParams supplies exact cluster-wide statistics for distributed
// Okapi BM25 scoring across multiple shard BP128Index instances.
// Callers may supply either sorted parallel Terms/TermDFs slices (zero-alloc,
// closure-free) or a TermDF callback.
type BP128GlobalParams struct {
	TotalDocs uint64
	AvgDocLen float64
	Terms     [][]byte
	TermDFs   []uint64
	TermDF    func(term []byte) uint64
}

func (g *BP128GlobalParams) lookupDF(term []byte) uint64 {
	if g.TermDF != nil {
		return g.TermDF(term)
	}
	if len(g.Terms) > 0 && len(g.Terms) == len(g.TermDFs) {
		lo, hi := 0, len(g.Terms)
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			c := bytes.Compare(term, g.Terms[mid])
			if c > 0 {
				lo = mid + 1
			} else if c < 0 {
				hi = mid
			} else {
				return g.TermDFs[mid]
			}
		}
		return 0
	}
	return 0
}

// BP128ShardStats captures one shard's exact Phase-1 statistics for a query so
// a coordinator can merge cluster-wide DocCount, AvgDocLen, and per-term DF.
type BP128ShardStats struct {
	DocCount    uint64
	TotalDocLen uint64
	Terms       [][]byte
	TermDFs     []uint64
}

// BP128Scratch holds reusable query state so SearchBM25Into,
// SearchBM25ExactInto, and SearchBM25GlobalInto execute with 0 B/op, 0 allocs/op warm.
type BP128Scratch struct {
	cursors       []bp128Cursor
	terms         []int
	nodeTerm      []int // maps TSQuery node index -> cursor index (-1 if none)
	deltaCursors  []bp128DeltaCursor
	deltaNodeTerm []int
}

// SupportsExactBP128Query accepts unweighted boolean queries without
// prefix or phrase operators. A caller may still need a full scan for NOT.
func SupportsExactBP128Query(q *TSQuery) bool {
	if q.Empty() {
		return false
	}
	return supportsExactBP128Node(q, q.Root)
}

func supportsExactBP128Node(q *TSQuery, nodeIdx int32) bool {
	if nodeIdx < 0 || int(nodeIdx) >= len(q.Nodes) {
		return false
	}
	n := q.Nodes[nodeIdx]
	switch n.Op {
	case OpLexeme:
		return !n.Prefix && n.WeightMask == 0
	case OpNot:
		return supportsExactBP128Node(q, n.Left)
	case OpAnd, OpOr:
		return supportsExactBP128Node(q, n.Left) &&
			supportsExactBP128Node(q, n.Right)
	default:
		// OpPhrase or unknown ops fall back cleanly.
		return false
	}
}

// pureBP128Node recognizes a single lexeme or a tree of just one
// boolean operator, as required by the specialized AND and OR loops.
func pureBP128Node(q *TSQuery, nodeIdx int32, op QueryOp) bool {
	if nodeIdx < 0 || int(nodeIdx) >= len(q.Nodes) {
		return false
	}
	n := q.Nodes[nodeIdx]
	if n.Op == OpLexeme {
		return !n.Prefix && n.WeightMask == 0
	}
	return n.Op == op && pureBP128Node(q, n.Left, op) && pureBP128Node(q, n.Right, op)
}

// ShardStatsInto populates dst with idx's exact Phase-1 document count, total
// document length, and per-term document frequencies for every distinct lexeme
// in q. Returns ok=false when q is unsupported for exact BP128 scoring.
func (idx *BP128Index) ShardStatsInto(q *TSQuery, dst *BP128ShardStats) bool {
	if idx == nil || dst == nil || !SupportsExactBP128Query(q) {
		return false
	}
	dst.DocCount = uint64(idx.numDocs)
	dst.TotalDocLen = idx.totalDocLen
	dst.Terms = collectQueryTermsSlice(q, q.Root, dst.Terms[:0])
	slices.SortFunc(dst.Terms, bytes.Compare)
	u := 0
	for _, term := range dst.Terms {
		if u == 0 || !bytes.Equal(dst.Terms[u-1], term) {
			dst.Terms[u] = term
			u++
		}
	}
	dst.Terms = dst.Terms[:u]
	if cap(dst.TermDFs) < u {
		dst.TermDFs = make([]uint64, u)
	} else {
		dst.TermDFs = dst.TermDFs[:u]
	}
	for i, term := range dst.Terms {
		if ti := idx.findTerm(term); ti >= 0 {
			dst.TermDFs[i] = uint64(idx.termDF[ti])
		} else {
			dst.TermDFs[i] = 0
		}
	}
	return true
}

func collectQueryTermsSlice(q *TSQuery, nodeIdx int32, out [][]byte) [][]byte {
	n := q.Nodes[nodeIdx]
	switch n.Op {
	case OpLexeme:
		return append(out, q.Arena[n.LexOff:n.LexOff+n.LexLen])
	case OpNot:
		return collectQueryTermsSlice(q, n.Left, out)
	case OpAnd, OpOr:
		out = collectQueryTermsSlice(q, n.Left, out)
		return collectQueryTermsSlice(q, n.Right, out)
	default:
		return out
	}
}

func bp128HasMatchableDoc(q *TSQuery, nodeIdx int32, nodeTerm []int) bool {
	n := q.Nodes[nodeIdx]
	switch n.Op {
	case OpLexeme:
		return nodeTerm[nodeIdx] >= 0
	case OpNot:
		return true
	case OpAnd:
		return bp128HasMatchableDoc(q, n.Left, nodeTerm) && bp128HasMatchableDoc(q, n.Right, nodeTerm)
	case OpOr:
		return bp128HasMatchableDoc(q, n.Left, nodeTerm) || bp128HasMatchableDoc(q, n.Right, nodeTerm)
	default:
		return false
	}
}

func bp128RequiresPositiveMatch(q *TSQuery, nodeIdx int32, negated bool) bool {
	n := q.Nodes[nodeIdx]
	switch n.Op {
	case OpLexeme:
		return !negated
	case OpNot:
		return bp128RequiresPositiveMatch(q, n.Left, !negated)
	case OpAnd:
		if negated {
			return bp128RequiresPositiveMatch(q, n.Left, true) && bp128RequiresPositiveMatch(q, n.Right, true)
		}
		return bp128RequiresPositiveMatch(q, n.Left, false) || bp128RequiresPositiveMatch(q, n.Right, false)
	case OpOr:
		if negated {
			return bp128RequiresPositiveMatch(q, n.Left, true) || bp128RequiresPositiveMatch(q, n.Right, true)
		}
		return bp128RequiresPositiveMatch(q, n.Left, false) && bp128RequiresPositiveMatch(q, n.Right, false)
	default:
		return false
	}
}

func evalBP128Node(q *TSQuery, nodeIdx int32, nodeTerm []int, cursors []bp128Cursor, docID uint32) bool {
	n := q.Nodes[nodeIdx]
	switch n.Op {
	case OpLexeme:
		ci := nodeTerm[nodeIdx]
		if ci < 0 {
			return false
		}
		c := &cursors[ci]
		return !c.exhausted && c.curDoc == docID
	case OpNot:
		return !evalBP128Node(q, n.Left, nodeTerm, cursors, docID)
	case OpAnd:
		return evalBP128Node(q, n.Left, nodeTerm, cursors, docID) &&
			evalBP128Node(q, n.Right, nodeTerm, cursors, docID)
	case OpOr:
		return evalBP128Node(q, n.Left, nodeTerm, cursors, docID) ||
			evalBP128Node(q, n.Right, nodeTerm, cursors, docID)
	default:
		return false
	}
}

func collectBM25Terms(idx *BP128Index, q *TSQuery, nodeIdx int32, out *[]int) {
	n := q.Nodes[nodeIdx]
	switch n.Op {
	case OpLexeme:
		lex := q.Arena[n.LexOff : n.LexOff+n.LexLen]
		if !n.Prefix {
			if ti := idx.findTerm(lex); ti >= 0 {
				*out = append(*out, ti)
			}
			return
		}
		// Prefix scan over sorted term dictionary.
		lo, hi := 0, len(idx.termDF)
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if bytes.Compare(idx.termBytes(mid), lex) < 0 {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		for ti := lo; ti < len(idx.termDF); ti++ {
			if !bytes.HasPrefix(idx.termBytes(ti), lex) {
				break
			}
			*out = append(*out, ti)
		}
	case OpNot:
		return
	case OpAnd, OpOr, OpPhrase:
		collectBM25Terms(idx, q, n.Left, out)
		collectBM25Terms(idx, q, n.Right, out)
	}
}

// compactTermIDs keeps one cursor per distinct term in a sorted run.
func compactTermIDs(ids []int) []int {
	n := 0
	for _, id := range ids {
		if n == 0 || ids[n-1] != id {
			ids[n] = id
			n++
		}
	}
	return ids[:n]
}
