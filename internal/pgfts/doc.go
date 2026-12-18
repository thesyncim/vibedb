// Package pgfts implements PostgreSQL-style text search and translates
// queries for the internal/tin index.
//
// Build a [TSVector] from a document and a [TSQuery] from search terms.
// The SQL surface includes to_tsvector, to_tsquery, plainto_tsquery,
// phraseto_tsquery, websearch_to_tsquery, setweight, concatenation (||),
// matching (@@), ts_rank, ts_rank_cd and ts_headline.
//
// [CompileToTINQLInto] writes a query for an index using the corresponding
// TIN analyzer. Check its exact result. If false, the index can return
// extra candidates. Recheck them with [Match], for example when the query
// restricts weights. Portuguese analysis shares tin's accent folding,
// stemmer and stopword table so stems and positions agree.
//
// [Match], [Rank] and [RankCD] read their inputs and can run concurrently
// on immutable values. Reuse caller-owned scratch and reserve enough
// output capacity to avoid heap allocations on warmed paths. The package
// uses pure Go, supports 32-bit builds and imports no unsafe code.
package pgfts
