# Full-text search

[Documentation](../README.md) / [API guides](README.md) · [Stability](../status.md)

A `tin` index covers one string column. The `==>` operator evaluates a
TINQL expression against that index. `SCORE()` returns the BM25 relevance
score. Higher scores rank first.

The SQL interface supports memory sessions, file sessions and the
cluster's PostgreSQL endpoint. Spelling similarity, vector search and
PostgreSQL text operators use [separate indexes](#vector-hybrid-postgresql-fts-trigram-and-range-engines).

## Search from SQL

Run each statement separately in the same session. The index covers `body`.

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

`psql` returns two rows in unaligned mode.

```text
"d1"|0.20309236706162034
"d2"|0.16540512368936092
```

Both rows contain `luxury`. The shorter document ranks first.

| Expression | Matching IDs | Match condition |
| --- | --- | --- |
| `'vintage'` | d1 | Only d1 contains the term. |
| `'cafe'` | d2 | The analyzer folds the accent in `café`. |
| `'luxury AND NOT goods'` | d1 | The term `goods` excludes d2. |
| `'"luxury goods"'` | d2 | Both terms occur consecutively in the specified order. |
| `'lux*'` | d1, d2 | A term starts with `lux`. |
| `'luxory~1'` | none | The required base term `luxory` is absent from the vocabulary. |

Ordinary SQL predicates can restrict matches.
`WHERE body ==> 'luxury' AND id > 'd1'` returns d2. Missing paths,
nulls and non-strings never match, even under `NOT`. An empty expression
returns no matches and no error.

A ranked table requires exactly one top-level `==>` predicate.
`SCORE()` is valid in projections, filters and sort expressions.
It returns zero for a non-match. Ranking supports eligible joins.
Avoid grouping, aggregates, subqueries and set operations in ranked queries.

A durable table supports up to 64 text index declarations. The declarations
survive `TRUNCATE` and database reopens. Run `DROP INDEX docs_body_tin`
after the examples to remove the index.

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

Bind the entire expression as one string. This function body uses the
`docs` table above, a `vibedb.DB` named `db` and a `context.Context`
named `ctx`. It prints `d1`. Close the cursor before reusing it.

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

Run `go run ./examples/search` from the repository root.
The [example](../../examples/search/main.go) indexes four rows in
`stations.guide`. Each result line lists the expression and matching
names with their BM25 scores.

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

The index reflects the `UPDATE` without a manual refresh. The number
of matches rises from two to three. The higher document frequency
reduces both original scores.

## Search inside a cluster transaction

Inside `BEGIN`, search includes staged writes. The gateway reads all
transaction-visible rows from every participating shard. It builds
temporary postings for the searched column. Even a primary-key filter
requires the full corpus for `SCORE()`.

Memory use grows with the rows and postings. `LIMIT` bounds only the
output. Use autocommit for large corpora so shards can use persistent
indexes.

Create the index through a gateway that records the `tin` method.
Older catalog entries without a method are ambiguous. Recreate those
indexes before running transactional searches.

## Text analysis and TINQL

The analyzer splits input into runs of letters, digits and underscores.
It splits `wi-fi` into two terms. It lowercases ASCII, folds Latin-1
letters such as `é` to `e` and `ß` to `s`, and applies `unicode.ToLower`
elsewhere. Terms use 64-bit FNV-1a hashes. The analyzer performs no
stemming, stop-word removal or synonym expansion.

TINQL operators are uppercase. In `luxury and goods`, `and` is a search
term. The expression `luxury AND goods` requires both terms.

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

Patterns expand against the vocabulary visible to the query.

- **Fuzzy matching.** `word~N` requires `word` in the vocabulary.
  Distance counts byte-wise Levenshtein edits. The default shared prefix
  is one byte. Use `word~P:N` to require `P` shared bytes.
- **Pattern matching.** The glob `*` matches any run of characters.
  The glob `?` matches one character. `MATCHES` uses Go's RE2 syntax.
  Each glob or regular expression can expand to at most 4,096 terms.
- **Percentages.** A space before the percent sign is invalid.
  The parser rejects `a IN LAST 25 %`.

Use `query.Match(path, tinql)` with the Go query builder on a source
with a text index. Bare segments and validated raw sources lack this
index. The internal `Highlight` and `ExtractSnippets` helpers preserve
the original UTF-8 spelling and accents.

## Ranking and execution

BM25 uses `k1 = 1.2` and `b = 0.75`. The inverse document frequency is
`ln(1 + (N - df + 0.5) / (df + 0.5))`. `N` counts all documents.
`df` counts documents containing the term. Compare scores within one
generation. Adding documents can change the score of an unchanged row.

The scorer adds matching child scores in query order before applying a
boolean node's boost. This order keeps floating-point results consistent
across [SIMD and scalar kernels](../simd.md#full-text-fold-and-bm25-kernels),
storage layouts and shard layouts. RF3 combines statistics across shards
before ranking. See the [gateway](../../gateway/distributed_fts.go)
and [shard service](../../shardservice/fts.go).

A single match predicate with `ORDER BY SCORE() DESC LIMIT k` can use
top-k retrieval. Block-Max WAND skips blocks that cannot beat the
current cutoff. AVX2 and NEON accelerate decoding and scoring. With
at least 32,768 documents and `GOMAXPROCS >= 2`, a memory snapshot can
search up to eight segments in parallel. The warm sealed reader can
reuse its working memory (`TestSealedSourceWarmZeroAlloc`).

### Embedded transactions

The embedded SQL driver includes staged inserts and updates in full-text
results. It excludes staged deletes. The [transaction test](../../sql/driver/tin_fulltext_test.go)
checks prefix matches against newly inserted terms.

## Layered builds

Each table caches up to four generations. After a write, the index
compares chunks in memory or primary leaves on disk. A schema change,
overflow rows or a difference above 50% can force a full scan.

The durable index has three components.

1. The sealed base stores postings in a CRC32C-checked `.tin` file.
2. A shared copy-on-write bitmap hides replaced rows in the base.
3. An in-memory delta indexes rows from changed leaves. A replacement
   retains its original ordinal.

The scorer combines exact document counts, token totals and document
frequencies from both layers. It skips deleted rows before ranking.
`TestLayeredRandomizedParity` and `TestDurableTinLayeredRandomizedParity`
compare updated indexes with fresh builds.

### Persistence and recovery

A single background saver merges live base rows with the delta, renumbers
ordinals and rewrites the complete sidecar. It skips generations with
no changes to indexed leaves. It waits for the physical root to cover
the generation. In checkpointed stores the sidecar can lag until a
checkpoint or `Close`. Closing the store drains the saver.

After a crash, the first current snapshot can load an older valid base
and read only the changed leaves. If no usable sidecar exists, the engine
scans the table. Corruption detected while reading a postings block
fails the query. An older snapshot retains its first build until close.

### Compaction thresholds

The background compactor creates a private `.tin.compact-*` file when
either threshold is exceeded.

- Delta rows plus dead rows exceed `max(4096, base documents / 8)`.
- A heap build exceeds 4,096 rows.

A pending save can use the file. A restart ignores it. A late save
cannot displace a newer generation.

Beyond four times the threshold, the next build can scan the table
for a new base. After k consecutive compaction failures, retry requires
`2^k` times the last failed row count. A successful compaction or save
resets the count. Monitor `Stats.TinCompactions` and `Stats.TinCompactionErrors`.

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

See [vector search](vectors.md) for a nearest-neighbor query. Combine
rankings and graph traversal in a [corpus snapshot](corpus.md).

## Limitations

Each SQL text index covers one string path. Weighted multi-field BM25F
is internal to `tin.MultiFieldIndex`. Analyzers include the default
Latin-1 folding analyzer and a Portuguese legal analyzer.
`internal/pgfts` supports the `simple`, `english` and `portuguese`
configurations. Faceted counts are unavailable. Distributed search has
gateway and shard tests. It lacks a Linux multi-process chaos test.

### Releasing a snapshot

Close durable snapshots promptly. A superseded base remains open while
a cache entry, snapshot, save or compaction still needs it. An unlinked
scratch file consumes disk until its last reader releases it.

`Snapshot.TinBuildForPath` borrows the snapshot. An active call pins it
until the call finishes. After close, `Ready` returns false,
`AppendCandidateMasks` requests a scan and other calls return `ErrClosed`.
`TinIndex` and `TinIndexForPath` materialize a heap index that remains
usable after close.

### Estimating memory

Each generation copies key and ordinal mappings, the delta directory,
document lengths, dictionary and cached term frequencies. Posting lists
stay shared. A full scan can keep the index on the heap until save or
compaction. Both operations rewrite the whole base.

Measure retained heap after writes and peak heap during compaction
separately. The residency test runs one query per single-row write.
The compaction test samples heap use every 200 µs.

```sh
go test ./store/durable -run '^$' -bench '^BenchmarkTin(LayeredResidentHeap|CompactionPeakHeap)$' -benchtime=1x -count=3
```

## Source map

[Tokenizer](../../internal/tin/tin.go) · [TINQL](../../internal/tin/parse.go) ·
[BM25](../../internal/tin/bm25.go) · [On-disk index](../../store/durable/store_file_tin.go) ·
[Compaction](../../store/durable/store_file_tin_compact.go) ·
[SQL tests](../../sql/driver/tin_fulltext_test.go)
