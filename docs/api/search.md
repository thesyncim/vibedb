# Full-text search

[Documentation](../README.md) / [API guides](README.md) · [Stability](../status.md)

Use a `tin` index when you want to find words in a string column and
rank the matches. This guide searches two product descriptions. It
runs in a memory session, a file session or through the cluster's
PostgreSQL endpoint. For spelling similarity, vectors
or PostgreSQL text operators, [choose a different index](#vector-hybrid-postgresql-fts-trigram-and-range-engines).

For a complete program, run `go run ./examples/search` from the
repository root. [It](../../examples/search/main.go) ranks four station
guides, then shows a new match right after an `UPDATE`. Each line is a
search expression, then the matching stations with their scores.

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

The last line shows two things. The index followed the `UPDATE` with
nothing to refresh. And the scores for Airport and Central dropped,
because a word that more documents contain counts for less.

## Search inside a cluster transaction

A search inside `BEGIN` sees your staged writes. The gateway reads the
transaction's visible rows from every participating shard and builds
temporary postings for the searched column. Even a primary-key filter
needs the full corpus to compute `SCORE()`. Memory use grows with the
rows and postings, and `LIMIT` only bounds the output. Use autocommit
for large corpora so shards can use their persistent indexes.

Create the index with a gateway that records its `tin` method. Older
catalog entries with no method are ambiguous. Recreate those indexes
before using transactional search.

## Search from SQL

Run each statement separately. The index covers the `body` column.
The `==>` operator tests a search expression and `SCORE()` gives a
higher rank to stronger matches.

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

Through psql in unaligned mode the result is:

```text
"d1"|0.20309236706162034
"d2"|0.16540512368936092
```

Both rows contain “luxury”. The shorter description ranks first. Try
these replacements for the search expression to see what the index
considers a match.

| Expression | Matching IDs | Why |
| --- | --- | --- |
| `'vintage'` | d1 | Only the first description contains this word |
| `'cafe'` | d2 | The analyzer folds the accent in café |
| `'luxury AND NOT goods'` | d1 | The second description contains goods |
| `'"luxury goods"'` | d2 | The words occur together, in this order |
| `'lux*'` | d1, d2 | A prefix |
| `'luxory~1'` | none | Fuzzy matching starts from a word the index contains, and `luxory` is not one |

Combine the search with ordinary filters.
`WHERE body ==> 'luxury' AND id > 'd1'` returns d2.

Missing paths, nulls and non-strings stay outside the match set even
under `NOT`. A ranked table needs exactly one top-level `==>` predicate.
Use `SCORE()` in the projection, filter or sort. It returns zero for a
non-match. Ranking works with eligible joins. Avoid grouping, aggregates,
subqueries and set operations in the ranked query.

A durable table allows 64 text index declarations. Reopening the
database or running `TRUNCATE` preserves them. Run `DROP INDEX docs_body_tin`
to remove this index after the examples.

### When a search fails

| Message | Cause |
| --- | --- |
| `query: ==> over /body requires a tin index over that path (CREATE INDEX ... USING tin)` | The column has no `tin` index, or it was dropped. |
| `query: ==> over /body: invalid TINQL query: tinql at byte 10: expected a query term` | The expression is incomplete, here `'luxury AND'`. The byte offset points into the expression. |
| `query: ==> over /body: invalid TINQL query: tinql at byte 7: unclosed phrase` | A phrase is missing its closing quote, here `'"luxury'`. |
| `sql: ... SCORE() requires a ==> full-text predicate in the statement` | `SCORE()` appears without a search. |
| `sql: ... SCORE() needs exactly one ==> predicate in the statement` | A ranked query has two searches. Put both conditions in one expression. |
| `sql: ... USING tin indexes one text path; compound full-text indexes are not supported` | The index names two columns. |

An empty expression matches nothing and returns no error.

## Search from Go

With the table above, this function body prints `d1`. Pass `db` as
a `vibedb.DB` and `ctx` as a `context.Context`. Bind the entire search
expression as a string. Reuse the cursor only after you close it.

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

## Text analysis and TINQL

The analyzer splits the input into runs of letters, digits and
underscores. For example, `wi-fi` produces two terms. It lowercases ASCII,
folds Latin-1 letters such as `é` to `e` and `ß` to `s`, and applies
`unicode.ToLower` elsewhere. Terms use 64-bit FNV-1a hashes. There is
no stemming, stop-word removal or synonym expansion.

TINQL uses uppercase operators. In `luxury and goods`, the lowercase
word `and` is a search term. Use `luxury AND goods` to require both words.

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

Patterns expand against the vocabulary visible to the query. For
`word~N`, the vocabulary must contain `word` itself. Distance uses
byte-wise Levenshtein edits. Write `word~P:N` to change the required
shared prefix from one byte to `P`. Wildcards are globs: `*` matches any
run of characters and `?` matches one. `MATCHES` takes Go’s RE2 syntax.
Either can expand to at most 4,096 terms. Write a percentage with no
space before the sign. `a IN LAST 25 %` is a syntax error.

For a Go query builder use `query.Match(path, tinql)` on a source with
a text index. Internal helpers include `Highlight` and `ExtractSnippets`,
which retain the original UTF-8 spelling and accents.

## Ranking and execution

BM25 uses `k1 = 1.2`, `b = 0.75` and the inverse document frequency
`ln(1 + (N - df + 0.5) / (df + 0.5))`. Here `N` counts documents and
`df` counts documents containing a term. Compare scores within the same
generation. Adding documents can change the score of an unchanged row.

The scorer adds matching child scores in query order before applying a
boolean node’s boost. This keeps floating-point results consistent across
[SIMD and scalar kernels](../simd.md#full-text-fold-and-bm25-kernels),
storage layouts and shard layouts. RF3 combines statistics across shards
before ranking. See [the gateway](../../gateway/distributed_fts.go)
and [the shard service](../../shardservice/fts.go).

A single match with `ORDER BY SCORE() DESC LIMIT k` can go straight to
the best k documents. Block-Max WAND skips blocks that cannot beat the
current cutoff. AVX2 and NEON accelerate decoding and scoring. With
at least 32,768 documents and `GOMAXPROCS >= 2`, a memory snapshot can
search up to eight segments in parallel. The warm sealed reader can
reuse its working memory (`TestSealedSourceWarmZeroAlloc`).

### Search inside a transaction

The embedded SQL driver includes staged inserts and updates in full-text
results and suppresses staged deletes. The [transaction test](../../sql/driver/tin_fulltext_test.go)
checks prefix matches against newly inserted terms. Bare segments and
validated raw sources lack the index needed for `query.Match`.

## Layered builds

Each table caches up to four generations. When a row changes, the
index compares chunks in memory or primary leaves on disk. A schema
change, overflow rows or a difference above 50% can force a full scan.

On disk the index has three parts.

1. The sealed base holds postings in a CRC32C-checked `.tin` file.
2. A shared copy-on-write bitmap hides replaced rows in the base.
3. An in-memory delta indexes rows from changed leaves. A replacement
   keeps its original ordinal.

The scorer combines exact document counts, token totals and document
frequencies from both layers. It skips deleted rows before ranking.
`TestLayeredRandomizedParity` and `TestDurableTinLayeredRandomizedParity`
compare updated indexes with fresh builds.

### What survives a restart

One background saver merges live base rows with the delta, renumbers
ordinals and rewrites the complete sidecar. It skips generations with
no changed indexed leaves and waits until the physical root covers the
generation. Checkpointed stores can therefore lag until a checkpoint
or `Close`, which drains the saver.

After a crash, the first current snapshot can load an older valid base
and read just the changed leaves. Without a usable sidecar the engine
scans the table. Corruption detected while reading a postings block
fails the query. An older snapshot retains its first build until close.

### What compaction costs

The background compactor creates a private `.tin.compact-*` file when
delta rows plus dead rows exceed `max(4096, base documents / 8)`, or
when a heap build exceeds 4,096 rows. A restart ignores that file. A
pending save may use it. A late save cannot displace a newer generation.

Beyond four times the threshold, the next build can scan the table
and use that scan as its new base. After k consecutive compaction
failures, retry requires `2^k` times the last failed row count.
A successful compaction or save resets the count. Monitor
`Stats.TinCompactions` and `Stats.TinCompactionErrors`.

## Vector, hybrid, PostgreSQL FTS, trigram, and range engines

| Goal | Engine | What to provide |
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
is internal to `tin.MultiFieldIndex`. The available analyzers include the
default Latin-1 folding analyzer and a Portuguese legal analyzer.
`internal/pgfts` bridges the `simple`, `english` and `portuguese`
configurations. Faceted counts are unavailable. Distributed search has
gateway and shard tests but lacks a Linux multi-process chaos test.

### Releasing a snapshot

Close durable snapshots promptly. A superseded base remains open while
a cache entry, snapshot, save or compaction still needs it. Even an
unlinked scratch file consumes disk until its last reader releases it.

`Snapshot.TinBuildForPath` borrows the snapshot. An active call pins it
until that call finishes. After close, `Ready` returns false,
`AppendCandidateMasks` requests a scan and other calls return `ErrClosed`.
The explicit `TinIndex` and `TinIndexForPath` methods materialize a heap
index that remains usable after close.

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
