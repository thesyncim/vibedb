package query

import "github.com/thesyncim/vibedb/internal/pgfts"

// PGFTSBP128Session caches a parsed TSQuery alongside reusable BP128 scratch
// buffers so repeated BM25 top-K queries against a pgfts.BP128Index execute
// with 0 B/op, 0 allocs/op warm and keep statementScalar's pinned layout intact.
type PGFTSBP128Session struct {
	tsq     pgfts.TSQuery
	scratch pgfts.BP128Scratch
	hits    []pgfts.BM25Hit
	lastRaw string
	lastCfg pgfts.Config
	valid   bool
}

// SearchPlainTopKInto parses text with plainto_tsquery semantics (cached across
// repeated calls) and executes exact boolean BM25 top-K search over idx.
// Returns handled=false when idx is nil or the query requires fallback
// (phrases, prefixes, or weight filters).
func (s *PGFTSBP128Session) SearchPlainTopKInto(
	idx *pgfts.BP128Index,
	cfg pgfts.Config,
	text string,
	k int,
	dst []pgfts.BM25Hit,
) ([]pgfts.BM25Hit, bool, error) {
	if s == nil || idx == nil {
		return dst[:0], false, nil
	}
	if !s.valid || s.lastCfg != cfg || s.lastRaw != text {
		pgfts.PlainToTSQueryInto(&s.tsq, cfg, text)
		s.lastCfg = cfg
		s.lastRaw = text
		s.valid = true
	}
	return idx.SearchBM25ExactInto(&s.tsq, k, dst, &s.scratch)
}

// SearchTSQueryTopKInto executes an exact boolean BM25 top-K search for an
// already-parsed tsquery expression string, caching the parsed AST across warm
// calls and failing closed (handled=false) on unsupported query shapes.
func (s *PGFTSBP128Session) SearchTSQueryTopKInto(
	idx *pgfts.BP128Index,
	tsqueryExpr string,
	k int,
	dst []pgfts.BM25Hit,
) ([]pgfts.BM25Hit, bool, error) {
	if s == nil || idx == nil {
		return dst[:0], false, nil
	}
	if !s.valid || s.lastCfg != idx.Config() || s.lastRaw != tsqueryExpr {
		if err := pgfts.ParseTSQueryInto(&s.tsq, tsqueryExpr); err != nil {
			s.valid = false
			return dst[:0], false, err
		}
		s.lastCfg = idx.Config()
		s.lastRaw = tsqueryExpr
		s.valid = true
	}
	return idx.SearchBM25ExactInto(&s.tsq, k, dst, &s.scratch)
}

// SearchGlobalTopKInto executes exact cluster-wide BM25 top-K search using
// caller-supplied global corpus statistics (0 B/op, 0 allocs/op warm).
func (s *PGFTSBP128Session) SearchGlobalTopKInto(
	idx *pgfts.BP128Index,
	q *pgfts.TSQuery,
	k int,
	global *pgfts.BP128GlobalParams,
	dst []pgfts.BM25Hit,
) ([]pgfts.BM25Hit, bool, error) {
	if s == nil || idx == nil {
		return dst[:0], false, nil
	}
	return idx.SearchBM25GlobalInto(q, k, global, dst, &s.scratch)
}
