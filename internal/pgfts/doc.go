// Package pgfts implements PostgreSQL-compatible full-text search (tsvector,
// tsquery, to_tsvector, to_tsquery, plainto_tsquery, phraseto_tsquery,
// websearch_to_tsquery, setweight, ||, @@, ts_rank, ts_rank_cd, ts_headline)
// and a zero-allocation compiler bridge into VibeDB's SIMD Block-Max WAND
// internal/tin full-text engine.
//
// Design invariants:
//   - Pure Go with zero "unsafe" imports (passes internal/unsafeaudit).
//   - 32-bit clean (compiles cleanly for GOARCH=386).
//   - Zero heap allocations (0 B/op, 0 allocs/op) on all warm hot paths via
//     caller-owned scratch-backed TSVector and TSQuery pools and stack-local
//     evaluation buffers (Match, Rank, RankCD are read-only and goroutine-safe).
//   - Portuguese analysis delegates directly to internal/tin's zero-allocation
//     Portuguese unaccent + RSLP/Snowball legal stemmer and stopword table,
//     guaranteeing exact stem and position parity with tin.Index.
package pgfts
