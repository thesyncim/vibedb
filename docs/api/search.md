# Full-text search

[Documentation](../README.md) / [API guides](README.md) · [Stability](../status.md)

A **tin index** provides BM25-ranked TINQL full-text search over one JSON
string path across three interfaces:

| Interface | Declare | Search |
| --- | --- | --- |
| Native Go | `Collection.CreateTinIndex(name, path)` | `Collection.TinSearch(path, tinql, topK)` |
| Typed query | Declare via native API | `query.Match(path, tinql)` |
| SQL / pgwire | `CREATE INDEX name ON tbl(path) USING tin` | `path ==> 'tinql'` and `SCORE()` |

Postings are maintained incrementally across generations and persisted in a
CRC32C-checksummed `.tin` sidecar for zero-scan reopen. Once a durable
collection has an on-disk base, mutations layer over it instead of loading it
into memory (see [layered builds](#layered-builds)).

## Search from Go

```go
articles := db.Collection("articles")
_, _ = articles.Put("a1", []byte(`{"title":"Vintage watches","body":"Collecting vintage watches at auction"}`))
_, _ = articles.Put("a2", []byte(`{"title":"Café guide","body":"The best CAFÉS for watching the harbour"}`))
_ = articles.CreateTinIndex("articles_body", "/body")

// Ranked BM25 top-K search
hits, err := articles.TinSearch("/body", `vintage AND watch*`, 10)

// Filter inside a typed query (Latin-1 folding matches "cafes" -> "CAFÉS")
q := query.Select(query.Path("title")).
	Where(query.Match("body", "cafes")).
	OrderBy("title", query.Asc)
res, err := articles.Run(q)
defer res.Release()
```

- `CreateTinIndex(name, path)` takes one RFC 6901 JSON Pointer and materializes
  a lazy collection (`store.ErrIndexExists` on duplicate; `UNIQUE` unsupported).
  On `Memory`, postings build immediately; on `Durable`/`Buffered`, the
  declaration publishes and postings build on first search (may split wide
  primary leaves to 256-slot geometry).
- `TinSearch(path, tinql, topK)` requires the exact declared path spelling
  (`/body`), returns at most `topK` hits by descending BM25 score (`topK <= 0`
  returns empty; missing index returns `store.ErrIndexNotFound`). Tie order
  depends on profile (lexical key on disk, slot order on `Memory`).

## Search from SQL

```sql
CREATE TABLE docs (id STRING PRIMARY KEY, body STRING);
INSERT INTO docs (id, body) VALUES
    ('d1', 'Luxury vintage watches'),
    ('d2', 'Luxury goods and café culture');
CREATE INDEX docs_body_tin ON docs(body) USING tin;

SELECT id, SCORE() FROM docs
WHERE body ==> 'luxury'
ORDER BY SCORE() DESC
LIMIT 10;
```

- `path ==> 'tinql'` accepts a `?` parameter; non-string, null, and missing
  values never match (and are excluded under `NOT`).
- `SCORE()` returns the row's BM25 score (or `0` on non-match) and works in
  `SELECT`, `ORDER BY`, `WHERE`, and `JOIN` pushdown queries alongside
  Block-Max WAND Top-K pushdown (`query/tin_topk.go`). It requires **exactly
  one** top-level `==>` predicate per ranked table and is unsupported with
  `GROUP BY`, aggregates, subqueries, or set operations.
- A durable catalog holds up to 64 tin declarations; declarations survive
  reopen and `TRUNCATE`, and are removed by `DROP INDEX`.

## Text analysis and TINQL

- **Tokenizer:** Maximal runs of letters, digits, and `_` (`wi-fi` → 2 tokens).
  ASCII lowercased; Latin-1 accented letters fold to ASCII (`é` → `e`,
  `ß` → `s`); other Unicode lowercased via `unicode.ToLower`. No stemming,
  stop words, or synonyms. Terms hash via 64-bit FNV-1a.
- **TINQL:** Follows PlanetScale's TIN query language. Keywords are **UPPER
  CASE** only (`and` is a search term).

| Form | Examples |
| --- | --- |
| Terms & boolean | `luxury goods`, `a AND b`, `a OR b`, `a AND NOT b`, `(a OR b) c` |
| Phrases & slop | `"fuji apple"`, `"fuji apple"~1`, `"xy [a b] z"` |
| Wildcards, fuzzy, regex, ranges | `brew*`, `apple~1`, `apple~0:1`, `(MATCHES hop.*s)`, `aardvark TO cat` |
| Counting | `AT LEAST 2 OF [a b c]`, `AT LEAST 50% OF [a b c d]`, `ALL OF [a b]` |
| Proximity & order | `a NEAR/3 b`, `a THEN/0 b`, `(a OR b) WITHIN 4`, `a BEFORE b` |
| Spans | `(security NEAR/10 threat) ENCLOSES critical`, `apple ENCLOSED BY (apple NEAR/1 fuji)` |
| Positions | `apple IN WORDS 1 TO 3`, `apple IN FIRST 5 WORDS`, `a IN LAST 25 %` |
| Boosts & spelling | `CONTAINS beer~1`, `"alpha beta"^1.5` (boosts in `[0, 10000]`) |

Expansions (`*`, `~`, `MATCHES`, `TO`) resolve against the searched
generation's vocabulary. Fuzzy `word~N` anchors on `word` being present in the
vocabulary (byte-wise Levenshtein; `word~P:N` sets shared prefix `P`, default
1). Wildcards/`MATCHES` use Go RE2 across the vocabulary bounded by
`MaxPatternExpansionTerms` (4,096 terms) to prevent unbounded expansion.
`internal/tin` also provides UTF-8/accent-preserving `Highlight` /
`ExtractSnippets` and weighted `MultiFieldIndex` BM25F search.

## Ranking and execution

```mermaid
flowchart LR
    Gen[Pinned generation] --> Cache{Cached or .tin sidecar?}
    Cache -- hit --> Diff[Incremental chunk/leaf diff]
    Cache -- miss --> Scan[Full generation scan]
    Diff --> Parse[Parse TINQL vs vocabulary]
    Scan --> Parse
    Parse --> Eval[Candidate restriction / top-K + BM25]
```

- **BM25:** `k1 = 1.2`, `b = 0.75`, smoothed IDF
  `ln(1 + (N - df + 0.5) / (df + 0.5))` from the searched generation's own
  stats. Scores are relative within one generation. A boolean node's score is
  the left fold of its matching children's scores in query order times the
  node boost, so heap, sealed, top-K, WAND, segmented, and distributed paths
  and SIMD and scalar builds return identical bits for any document ID
  assignment (`TestScoreCanonicalNested`, `TestScoreCanonicalPermutedDocIDs`,
  [SIMD](../simd.md#full-text-fold-and-bm25-kernels)).
- **Incremental builds & `.tin` sidecar:** Up to 4 generations are cached per
  collection. Newer generations diff changed chunks (`Memory`) or primary
  leaves (`Durable`/`Buffered`), falling back to a full scan on >50% change,
  overflow rows, or schema changes. Durable collections persist sealed postings
  in a CRC32C-checksummed `.tin` sidecar (failing closed to a full scan on
  corruption). A sidecar is written off the query
  path by one background saver, only for a generation the store's physical
  root already covers, and never for a generation that changed no indexed
  leaf; `Close` drains it. In lanes that root at checkpoints (`Buffered`, and
  `Durable` between checkpoints) the sidecar therefore lands at the next
  checkpoint or at `Close`, and a crash before then rebuilds by scan on
  reopen.
- **Optimizations & distributed FTS:** SIMD AVX2/NEON BM25 and postings decode
  and Block-Max WAND pruning apply to single-node search, and warm
  `SealedReader` scoring with a reused scratch buffer allocates nothing
  (`TestSealedSourceWarmZeroAlloc`); in-memory snapshots with ≥32,768 docs and
  `GOMAXPROCS >= 2` search up to 8 segments in parallel, and lone `==>` with
  `ORDER BY SCORE() DESC LIMIT k` reads ranked top-K directly. Across RF3
  shards, `gateway` and `shardservice` execute distributed `==>` and `SCORE()`
  with exact global BM25 statistics (`gateway/distributed_fts.go`,
  `shardservice/fts.go`, `internal/tin/distributed.go`).
- **Transactions:** `==>` / `query.Match` is **refused** on any collection or
  table with staged writes in an active transaction (commit/rollback first),
  and on `FromSegment` / `FromValidatedRaw` sources.

## Layered builds

A durable generation derived after a write keeps its postings on disk. Per
index it holds the sealed on-disk base, a tombstone bitset over base
ordinals (copy-on-write, shared by every index of the collection), and an
in-memory delta with only the rows of rewritten primary leaves; an updated
row is tombstoned in the base and re-indexed in the delta under the same
ordinal. Document count, token total, and every document frequency are
exact integer identities over the two layers, so scores, matches, and
top-K are bit-identical to a fresh build (checked against fresh builds after
every randomized mutation by `TestLayeredRandomizedParity` and
`TestDurableTinLayeredRandomizedParity`). Pruned top-K kernels drop dead
documents before any heap push (`TestLayeredDeadSkippedBeforePush`).

- **Folding the delta back:** Each durable save writes the sidecar as a
  streaming merge of base minus dead plus delta under a dense ordinal
  remap, then installs it as the new base. Independently of durability, a
  background compaction runs when delta plus dead rows exceed
  max(4096, base documents / 8), or when a heap build holds more than 4096
  rows, writing a process-private `.tin.compact-*` base that is never
  trusted across a restart; a save still waiting for its generation's
  durable root adopts that base instead of the delta it replaced. Bases
  rank by the generation they hold, so a save finishing after a
  compaction of a newer generation does not displace it
  (`TestTinBaseOrderFollowsGenerationNotInstallOrder`). Past 4x the
  trigger a derivation falls back to a full scan, and later generations
  derive from that scan's build instead of retrying the same base
  (`TestTinLayeredDeclineNotRetriedOverSameBase`). After k consecutive
  failed compactions, the next attempt waits until a build holds 2^k times
  the last failed attempt's rows; a success or a save install resets the
  count (`TestTinCompactionFailureBacksOff`,
  `TestTinCompactRetryRowsDoublesPerFailure`).
  `Stats.TinCompactions` and `Stats.TinCompactionErrors` count outcomes.
- **Reopen behind an unsaved write:** The older sidecar becomes the base and
  only changed leaves are re-read into the delta; nothing is hydrated
  (`TestDurableTinLayeredReopenNoFullScan`). The first current snapshot to
  query loads it, whether or not a snapshot older than a later write
  queried first (`TestDurableTinLayeredStaleSnapshotFirstKeepsSidecarBase`).
- **Measured residency:** `BenchmarkTinLayeredResidentHeap`
  (`store/durable`, `-benchtime=1x`, reopened collection, one query per
  single-row write) retained 1.2 MB of tin heap after 1 write and 4.6 MB
  after 1,000 writes on 4,000 documents, and 24 MB after 1 write and 55 MB
  after 1,000 writes on 100,000 documents (Apple M4 Max, darwin/arm64; the
  100,000-document figure varies with how far compaction lags the writes).

## Vector, hybrid, PostgreSQL FTS, trigram, and range engines

Alongside `.tin`, VibeDB provides zero-allocation SIMD index engines wired into
SQL execution and persisted in crash-safe sidecars:

| Engine | Package & sidecar | Capabilities |
| --- | --- | --- |
| Dense HNSW vector search | `internal/hnsw` (`.vhnsw`) | Zero-alloc SIMD AVX2/NEON HNSW with `F32`, 8-bit `SQ8`, and 4-bit `SQ4` quantization plus zero-alloc distributed multi-shard scatter-gather (`DistributedIndex`, qualified across 8+ shards); `CREATE INDEX ... USING hnsw` and rebuilds extract vectors and link the graph on `GOMAXPROCS` workers (`ParallelBuilder`: per-node striped locks, serial level assignment, same `.vhnsw` format; searches wait for each bulk batch) |
| BGE-M3 sparse lexical search | `internal/sparsevec` (`.vspv`) | Zero-alloc SIMD `SPARSEVEC` inverted index with Block-Max WAND top-K pruning |
| ColBERT late-interaction reranking | `internal/colbert` (`.vcolb`) | Zero-alloc SIMD `MaxSim` multi-vector token reranking |
| 4-signal hybrid retrieval | `internal/hybrid` | Composes Dense HNSW + Sparse BGE-M3 + BM25 `tin` + ColBERT `MaxSim` via Reciprocal Rank Fusion (`RRF`) or weighted linear blending in reusable scratch buffers |
| PostgreSQL FTS bridge | `internal/pgfts` (`.vfts`) | Zero-alloc `to_tsvector`, `to_tsquery` / `plainto_tsquery` / `phraseto_tsquery` / `websearch_to_tsquery`, `ts_rank` / `ts_rank_cd`, `@@`, `setweight`, `strip`, and `tsvector_to_array`, bridged to `tin` with `simple`, `english`, and Portuguese (`internal/tin/portuguese.go`) analyzers |
| Trigram fuzzy search | `internal/trgm` (`.vtrgm`) | Zero-alloc SIMD `pg_trgm` engine with BP128-compressed postings accelerating `ILIKE`, `%`, `<->`, `similarity()`, and `word_similarity()` |
| Bi-temporal range & exclusion | `internal/rangeidx` (`.vrng`) | Zero-alloc SIMD `DATERANGE` interval index enforcing non-overlapping `EXCLUDE USING gist` constraints with PostgreSQL SQLSTATE `23P01` |

## Limitations

- **Write amplification and metadata copies:** A reopened durable collection
  serves every operator from disk-backed postings for `TinSearch` and SQL
  `==>`/`SCORE()`, before and after writes; a corrupt block fails the query
  closed. Each durable save rewrites the whole sidecar (a streaming merge of
  base minus dead plus delta, not a delta file), compaction rewrites the whole
  base, and every derived generation copies the key, slot, and
  key-to-ordinal tables (O(documents) each) and the per-bucket key map
  (O(leaves)) (`TestTinDerivationCopiesOrdinalTables`). Each derivation also copies its parent's delta index
  (documents, document lengths, posting directory, dictionary; sealed
  posting lists are shared) and its df memo (one entry per term a query
  over the parent resolved) (`TestLayeredDeriveCopiesDeltaAndMemo`): 98 KB
  for a 953-document delta and 243 KB for a 3,293-document delta
  (`BenchmarkLayeredDerive`, Apple M4 Max). A full scan (first build
  without a sidecar, a leaf diff past 50%, or a query on a snapshot older
  than a later write) is heap-resident until compaction or a save folds it;
  a snapshot keeps the build it first resolved until it closes, so an
  older snapshot scans once however many generations follow
  (`TestDurableTinStaleSnapshotBuildSurvivesNewerGenerations`). The
  explicit `TinIndex`/`TinIndexForPath` APIs still materialize a heap
  `*tin.Index`.
- **Compaction memory:** One compaction of a 100,000-document layered build
  reached a sampled peak of 44,428,400 / 55,651,296 / 57,812,432 bytes of Go
  heap above its starting `HeapAlloc` for deltas of 3,356 / 11,786 / 50,188
  rows, identical within 640 bytes across three runs (`go test
  ./store/durable -run '^$' -bench '^BenchmarkTinCompactionPeakHeap$'
  -benchtime=1x -count=3`, Apple M4 Max, darwin/arm64, Go 1.27.0). The
  benchmark samples `HeapAlloc` every 200 µs and only reports; no test
  asserts a bound. Its allocations are per-document tables (live document
  lengths, the remapped key, slot, and key-to-ordinal tables), the term
  directory, and one term's postings at a time, so they grow with the
  corpus and vocabulary; derivation caps
  the delta.
- **Superseded base files:** A sidecar or scratch base that a newer base
  replaced stays open, and an unlinked scratch base keeps its disk space,
  while any build reading it is held: by the collection's cache (up to four
  generations), by a snapshot that resolved it (until `Snapshot.Close`), or
  by a pending save or compaction. The release of the last holder closes
  the file (`TestTinReplacedBaseClosesAtLastRelease`,
  `TestTinPendingSlotsHoldTheirBase`).
- **Handle lifetime:** A durable `TinBuild` (`Snapshot.TinBuildForPath`)
  is valid until its snapshot closes; after that `Ready` reports false,
  `AppendCandidateMasks` declines to the full scan, and every other call
  (and `TinBuildForPath` itself) returns `ErrClosed`
  (`TestTinReplacedBaseClosesAtLastRelease`). A `Close` that races a
  running call closes nothing under it: each call holds the snapshot's pin
  with one atomic increment and decrement, without a lock or an allocation
  (`TestTinConcurrentSearchCompactionAndSnapshotClose`,
  `TestTinBuildHandleWarmZeroAlloc`).
  A `*tin.Index` from `TinIndex`/`TinIndexForPath` lives in the Go heap
  and reads no base file, so it stays usable after the snapshot closes.
- **Single path per `.tin` index:** Each SQL `USING tin` index covers one
  string path; weighted multi-field BM25F is available via `internal/tin`
  `MultiFieldIndex`.
- **Analyzers:** `tin` supports the default Latin-1 folding analyzer and the
  Portuguese legal analyzer (`internal/tin/portuguese.go`); `internal/pgfts`
  adds `simple`, `english`, and `portuguese` `regconfig` bridging. Faceted
  counts are not implemented.
- **Distributed search qualification:** distributed `==>`/`SCORE()` is
  covered by `gateway` and `shardservice` tests, not by a Linux multi-process
  chaos gate.

## Source map

- Analyzer, TINQL, BM25, Portuguese: [internal/tin/tin.go](../../internal/tin/tin.go), [parse.go](../../internal/tin/parse.go), [bm25.go](../../internal/tin/bm25.go), [portuguese.go](../../internal/tin/portuguese.go)
- Heap & durable index builds: [store/store_index_tin.go](../../store/store_index_tin.go), [store/durable/store_file_tin.go](../../store/durable/store_file_tin.go), [store/durable/store_file_tin_compact.go](../../store/durable/store_file_tin_compact.go)
- Layered view and streaming merge: [internal/tin/layered.go](../../internal/tin/layered.go), [layered_write.go](../../internal/tin/layered_write.go), [tombstones.go](../../internal/tin/tombstones.go)
- Vector, sparse, ColBERT, hybrid, PG FTS, trigram & range: [internal/hnsw/index.go](../../internal/hnsw/index.go), [internal/hnsw/distributed.go](../../internal/hnsw/distributed.go), [internal/sparsevec/wand.go](../../internal/sparsevec/wand.go), [internal/colbert/index.go](../../internal/colbert/index.go), [internal/hybrid/engine.go](../../internal/hybrid/engine.go), [internal/pgfts/config.go](../../internal/pgfts/config.go), [internal/trgm/index.go](../../internal/trgm/index.go), [internal/rangeidx/partitioned_index.go](../../internal/rangeidx/partitioned_index.go)
- Query binding & scoring: [query/match.go](../../query/match.go), [query/tin_topk.go](../../query/tin_topk.go), [query/score.go](../../query/score.go)
- Tests: [internal/tin/parse_parity_test.go](../../internal/tin/parse_parity_test.go), [sql/driver/tin_fulltext_test.go](../../sql/driver/tin_fulltext_test.go), [vibedb_tin_test.go](../../vibedb_tin_test.go)
