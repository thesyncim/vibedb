# Full-text search

[Documentation](../README.md) / [API guides](README.md) · [Stability](../status.md)

A `tin` index covers a single string column. The `==>` operator evaluates a TINQL expression against that index, and `SCORE()` returns the document's BM25 relevance score with higher values ranking first.

Full-text SQL queries work in memory sessions, file sessions, and through the cluster's PostgreSQL endpoint. Spelling similarity, vector search, and PostgreSQL text operators are handled by [separate index engines](#vector-hybrid-postgresql-fts-trigram-and-range-engines).

## Search from SQL

Execute each statement below sequentially in the same session to create and query a `tin` index over `docs(body)`:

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

In unaligned mode, `psql` returns both matching rows ordered by descending BM25 score; because both contain `luxury`, the shorter document ranks first:

```text
"d1"|0.20309236706162034
"d2"|0.16540512368936092
```

| Expression | Matching IDs | Match condition |
| --- | --- | --- |
| `'vintage'` | d1 | Only d1 contains the term. |
| `'cafe'` | d2 | The analyzer folds the accent in `café`. |
| `'luxury AND NOT goods'` | d1 | The term `goods` excludes d2. |
| `'"luxury goods"'` | d2 | Both terms occur consecutively in the specified order. |
| `'lux*'` | d1, d2 | A term starts with `lux`. |
| `'luxory~1'` | none | The required base term `luxory` is absent from the vocabulary. |

Standard SQL predicates may narrow the match set—for example, `WHERE body ==> 'luxury' AND id > 'd1'` returns `d2`. Missing paths, `null`, and non-string values never match, even under `NOT`, and an empty TINQL expression returns zero rows without error.

Each ranked table requires exactly one top-level `==>` predicate. `SCORE()` may appear in projections, filters, and sort expressions (returning `0` for non-matches) and supports eligible joins, but grouping, aggregates, subqueries, and set operations are not supported in ranked queries.

Durable tables accept up to 64 text index declarations, which persist across `TRUNCATE` and catalog reopens. Run `DROP INDEX docs_body_tin` to remove the example index.

### Search errors

| Message | Cause |
| --- | --- |
| `query: ==> over /body requires a tin index over that path (CREATE INDEX ... USING tin)` | The column has no `tin` index, or it was dropped. |
| `query: ==> over /body: invalid TINQL query: tinql at byte 10: expected a query term` | `'luxury AND'` lacks a right operand. The byte offset points into the expression. |
| `query: ==> over /body: invalid TINQL query: tinql at byte 7: unclosed phrase` | `'"luxury'` lacks a closing double quote. |
| `sql: ... SCORE() requires a ==> full-text predicate in the statement` | `SCORE()` appears without a search. |
| `sql: ... SCORE() needs exactly one ==> predicate in the statement` | A ranked query has two searches. Put both conditions in one expression. |
| `sql: ... USING tin indexes one text path; compound full-text indexes are not supported` | The index names two columns. |

## Search from Go

Bind the entire TINQL expression as a single string parameter. The fragment below queries the `docs` table above using a `vibedb.DB` named `db` and a `context.Context` named `ctx`, printing `d1`; close the cursor before reusing it.

```go
var rows vibedb.Cursor
const q = "SELECT id FROM docs WHERE body ==> ? ORDER BY SCORE() DESC LIMIT 10"
if err := db.QueryInto(ctx, q, []any{"vintage"}, &rows); err != nil {
    return err
}
for rows.Next() {
    id, _ := rows.Cell(0).Text()
    fmt.Println(id)
}
return rows.Close()
```

Run `go run ./examples/search` from the repository root. The [example](../../examples/search/main.go) indexes four rows in `stations.guide`, executes six TINQL queries, modifies one row with `UPDATE`, and reruns the first query to demonstrate how increasing document frequency lowers BM25 scores for unchanged rows without a manual index refresh:

```text
lounge               -> Airport (0.71), Central (0.68)
cafes                -> Market (1.23)
market AND NOT ferry -> Market (0.71)
"luggage lockers"    -> Central (1.18)
ferr*                -> Harbor (1.18)
escalator            -> no match
Market opens a lounge with one UPDATE.
lounge               -> Airport (0.37), Market (0.35), Central (0.35)
```

## Search inside a cluster transaction

Inside an explicit `BEGIN` block, full-text search must reflect uncommitted writes. To do so, the gateway reads all transaction-visible rows from every participating shard and constructs temporary postings for the indexed column; even a primary-key filter requires the full corpus to compute `SCORE()`.

Because memory usage scales with the visible corpus and postings—and `LIMIT` bounds only the returned rows—prefer autocommit for large corpora so shards can query their persistent indexes directly. The searched column needs a `tin` index that has finished building; the gateway skips indexes that are not ready.

## Text analysis and TINQL

The default analyzer splits input into runs of letters, digits, and underscores (splitting `wi-fi` into two terms), lowercases ASCII characters, folds Latin-1 letters such as `é` to `e` and `ß` to `s`, and applies `unicode.ToLower` to all other runes. Terms are hashed with 64-bit FNV-1a. No stemming, stop-word removal, or synonym expansion is performed.

TINQL boolean operators are case-sensitive and must be uppercase: in `luxury and goods`, `and` is treated as a literal term, whereas `luxury AND goods` requires both terms.

| Form | Examples |
| --- | --- |
| Terms & boolean | `luxury goods`, `a AND b`, `a OR b`, `a AND NOT b`, `(a OR b) c` |
| Phrases & slop | `"fuji apple"`, `"fuji apple"~1`, `"xy [a b] z"` |
| Wildcards, fuzzy, regex, ranges | `brew*`, `l?xury`, `apple~1`, `apple~0:1`, `(MATCHES hop.*s)`, `aardvark TO cat` |
| Counting | `AT LEAST 2 OF [a b c]`, `AT LEAST 50% OF [a b c d]`, `ALL OF [a b]` |
| Proximity & order | `a NEAR/3 b`, `a THEN/0 b`, `(a OR b) WITHIN 4`, `a BEFORE b`, `b AFTER a` |
| Spans | `(security NEAR/10 threat) ENCLOSES critical`, `apple ENCLOSED BY (apple NEAR/1 fuji)`, `(a NEAR/1 b) OVERLAPPING (b NEAR/1 c)` |
| Positions | `apple IN WORDS 1 TO 3`, `apple IN FIRST 5 WORDS`, `a IN LAST 25%`, `a IN MIDDLE 50%` |
| Boosts & spelling | `CONTAINS beer~1`, `"alpha beta"^1.5` (boosts in `[0, 10000]`) |

Vocabulary-expanding constructs evaluate against the terms visible to the query:

- **Fuzzy matching.** `word~N` requires `word` itself to appear in the vocabulary and measures byte-wise Levenshtein edit distance. The default shared prefix is one byte; `word~P:N` requires `P` shared leading bytes.
- **Pattern matching.** `*` matches any sequence of characters, `?` matches a single character, and `MATCHES` uses Go's RE2 syntax. Each glob or regular expression may expand to at most 4,096 terms.
- **Percentages.** Do not put whitespace before `%`; expressions such as `a IN LAST 25 %` are rejected by the parser.

With the Go query builder, call `query.Match(path, tinql)` against an indexed source (bare segments and validated raw sources carry no index catalog). The internal `Highlight` and `ExtractSnippets` helpers preserve original UTF-8 spelling and accents.

## Ranking and execution

BM25 uses `k1 = 1.2` and `b = 0.75`, with inverse document frequency `ln(1 + (N - df + 0.5) / (df + 0.5))`, where `N` is the total document count and `df` is the number of documents containing the term. Scores are meaningful only within a single generation, because adding documents shifts the score of unchanged rows.

The scorer sums matching child scores in query order before applying a boolean node's boost, guaranteeing identical floating-point results across [SIMD and scalar kernels](../simd.md#full-text-fold-and-bm25-kernels), storage layouts, and shard distributions. In RF3 clusters, statistics are merged across shards prior to ranking; see the [gateway](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/distributed_fts.go) and [shard service](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/fts.go).

Single-predicate queries with `ORDER BY SCORE() DESC LIMIT k` can use Block-Max WAND top-k retrieval to skip posting blocks unable to beat the current score cutoff, with AVX2 and NEON accelerating decoding and scoring. On memory snapshots holding at least 32,768 documents with `GOMAXPROCS >= 2`, up to eight segments may be searched in parallel. The warm sealed reader reuses its working memory (`TestSealedSourceWarmZeroAlloc`).

### Embedded transactions

The embedded SQL driver reflects staged inserts and updates in full-text results and excludes staged deletes, as verified by the [transaction test](../../sql/driver/tin_fulltext_test.go) for prefix queries over newly inserted terms.

## Layered builds

Each table caches up to four index generations. After a write, the engine diffs changed chunks in memory or changed primary leaves on disk; a schema change, overflow rows, or a change fraction above 50% may trigger a full scan instead.

On disk, a layered `tin` index comprises three components:

1. A sealed base storing postings in a CRC32C-checksummed `.tin` file.
2. A shared copy-on-write bitmap masking replaced or deleted rows in the base.
3. An in-memory delta indexing rows from changed leaves, where replacements retain their original ordinals.

Scoring combines exact document counts, token totals, and document frequencies across both layers while skipping deleted rows prior to ranking. `TestLayeredRandomizedParity` and `TestDurableTinLayeredRandomizedParity` verify equivalence against fresh full builds.

### Persistence and recovery

A single background saver merges live base rows with the delta, renumbers ordinals, and rewrites the sidecar file, skipping generations that did not modify indexed leaves and waiting until the physical root covers the generation. In checkpointed stores, the sidecar may lag behind until a checkpoint or `Close`, which drains the saver.

Following a crash, the first current snapshot can load an older valid base and read only the modified leaves, falling back to a full table scan if no usable sidecar exists. Corruption detected while reading a posting block fails the query. Older snapshots retain their initial index build until closed.

### Compaction thresholds

A background compactor builds a private `.tin.compact-*` file whenever either threshold is crossed:

- Delta rows plus dead rows exceed `max(4096, base documents / 8)`.
- A heap build exceeds 4,096 rows.

A pending save may adopt that compacted file, whereas a restart ignores it and a late save cannot overwrite a newer generation. Beyond four times the threshold, the next build may rescan the table to produce a new base. After `k` consecutive compaction failures, retry waits until `2^k` times the last failed row count has accumulated; any successful compaction or save resets the counter. Monitor `Stats.TinCompactions` and `Stats.TinCompactionErrors`.

## Vector, hybrid, PostgreSQL FTS, trigram, and range engines

| Operation | Engine | Input |
| --- | --- | --- |
| Nearest neighbors | HNSW (`.vhnsw`) | Dense vectors stored as `F32`, `SQ8` or `SQ4` |
| Sparse retrieval | `SPARSEVEC` (`.vspv`) | Weighted terms |
| Rerank a shortlist | ColBERT (`.vcolb`) | Token vectors for MaxSim scoring |
| Combine rankings | Hybrid retrieval | Ranked lists for reciprocal rank fusion or weighted scores |
| PostgreSQL text operators | `pgfts` (`.vfts`) | `to_tsvector`, a text query and `@@` |
| Approximate spelling | `pg_trgm` (`.vtrgm`) | Text for similarity or pattern matching |
| Prevent overlapping dates | Range index (`.vrng`) | `DATERANGE` exclusion constraint |

See [vector search](vectors.md) for nearest-neighbor queries, or combine rankings with graph traversal using a [corpus snapshot](corpus.md).

## Limitations

SQL `tin` indexes cover a single string path; weighted multi-field BM25F is available only internally via `tin.MultiFieldIndex`. Built-in analyzers include the default Latin-1 folding analyzer and a Portuguese legal analyzer, while `internal/pgfts` provides `simple`, `english`, and `portuguese` configurations. Faceted counts are not supported. Distributed full-text search has gateway and shard test coverage, but has not yet been tested under Linux multi-process chaos faults.

### Releasing a snapshot

Close durable snapshots promptly. Superseded base files stay open as long as any cache entry, snapshot, save, or compaction still references them, and unlinked scratch files continue consuming disk space until their last reader closes.

`Snapshot.TinBuildForPath` borrows the snapshot and pins it for the duration of the call. After close, `Ready` returns `false`, `AppendCandidateMasks` requests a scan, and all other methods return `ErrClosed`. In contrast, `TinIndex` and `TinIndexForPath` materialize standalone heap indexes that remain usable after the snapshot closes.

### Estimating memory

Each new generation copies key and ordinal maps, the delta directory, document lengths, the dictionary, and cached term frequencies, while sharing immutable posting lists. A full scan can hold the entire index on the heap until a save or compaction rewrites the base.

Measure steady-state retained heap and peak compaction heap separately—the residency benchmark issues one query per single-row write, and the compaction benchmark samples heap allocation every 200 µs:

```sh
go test ./store/durable -run '^$' -bench '^BenchmarkTin(LayeredResidentHeap|CompactionPeakHeap)$' -benchtime=1x -count=3
```

## Source map

[Tokenizer](https://github.com/thesyncim/vibetin/blob/main/tin/tin.go) · [TINQL](https://github.com/thesyncim/vibetin/blob/main/tin/parse.go) ·
[BM25](https://github.com/thesyncim/vibetin/blob/main/tin/bm25.go) · [On-disk index](../../store/durable/store_file_tin.go) ·
[Compaction](../../store/durable/store_file_tin_compact.go) ·
[SQL tests](../../sql/driver/tin_fulltext_test.go)
