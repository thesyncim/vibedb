# Verify, salvage, and repack

[Documentation](../README.md) / [Operations](README.md) / Verification

Build `vibedb-verify` from the revision that wrote the files. Stop the
writer and [copy the database](embedded-backup.md). Verify the copy before
choosing a repair.

Use salvage when the primary is damaged and repack when a healthy file
needs less space. Both need a separate destination. For a running
collection see the online compaction API below. For an RF3 replica use
[node recovery](node-failure.md).

## Operations

| Command / API | Input | Purpose |
| --- | --- | --- |
| `vibedb-verify verify <file\|dir>` | Quiescent store file or DB dir | Structural graph, row count and exact-index posting check (file); for a dir, that check on every collection primary plus primary/journal/`txn.vtm` pairing and missing-collection detection |
| `vibedb-verify salvage <src> <dst>` | Damaged store file (read-only) | Rebuilds a fresh file from surviving self-describing primary leaves |
| `vibedb-verify repack <src> <dst>` | Cleanly closed store copy | Reclaims churn space and restores lexical locality (preserves schema, exact indexes, opaque & overflow values) |
| `(*durable.Collection).CompactOnline` | Open collection | Single-flight live compaction into same-file staging while reads continue |

> [!WARNING]
> `repack` opens its source **read/write** and may apply pending recovery
> rollback. Always copy the closed database first and run `repack` against the
> copy. `salvage` and `repack` require an absent `<dst>` path (they also create
> `<dst>.rjournal`).

## Usage

```sh
GOEXPERIMENT=simd go build -o ./bin/vibedb-verify ./cmd/vibedb-verify

./bin/vibedb-verify verify  ./copy/c-7573657273.vjc
./bin/vibedb-verify verify  ./copy/database-dir
./bin/vibedb-verify salvage ./broken.vjc ./salvaged.vjc
./bin/vibedb-verify repack  ./closed.vjc ./repacked.vjc
```

Every CLI command ends with `result ok` (exit 0) or `result fail findings=<n>`
(exit 1). `findings=` counts the findings listed; the file `summary` line and
each directory `member` line also print `unlisted=<n>`, the per-posting index
findings past the listing cap (see [Exact-index check](#exact-index-check)).
Always close writers before copying inputs (`Verify` does not take the writer
lock).

## Row count

When every primary page opens, file `verify` compares the rows it walked with
the document count the root records. `Len` and full scans read that count.

| Finding kind | Meaning |
| --- | --- |
| `document-count` | The primary graph holds a different number of rows than the root counts. Every page can be sound and the count still wrong, for example after a write that point lookup did not match to its existing row was counted as a new one. `RangeRawCurrent` on such a store also fails, because it checks the rows it visits against the same count. |

Stores written before point lookup found variable-width prefix-integer keys
(`@k-13` sorting before `@k-2` in one leaf) can carry this damage and, in an
indexed store, `index-posting-stale` findings. There is no repair or migration
path for such files; `verify` reports them.

## Space accounting

File `verify` walks every page the selected root reaches, overflow chains
included, and replays the durable free set (fenced extents included). It then
checks that every byte below the root's file end has exactly one owner: the
fixed layout prefix, a reachable page, the free set, a page of the free log,
or an online compaction the root still names. The compaction owns its manifest
slots and either all of its staging extents (target not installed) or its
retirement list's extents and the entries not yet retired (target installed,
or abandoned through a list). It reads the manifest the way open settles it: a
staging growth whose reservation root published, and a retirement batch whose
root the selected root has reached, count as open would count them. Every page
reference and free extent records its whole allocation, so a byte with no
owner is lost space and a byte with two is double ownership.

| Finding kind | Meaning |
| --- | --- |
| `leak` | A byte range nothing accounts for: space the store can neither reach nor reuse. The detail names the page header found at its start, if any. |
| `overlap` | A byte range with owners of two classes, for example a free extent or an unretired list entry over a reachable page. A later allocation or retirement would overwrite live data. |
| `migration` | The compaction manifest, its staging chain, or its retirement list named by the root does not authenticate. |
| `overflow` | An overflow page fails to open or does not match the reference that reached it. |

## Exact-index check

For a store with exact indexes, file `verify` also compares every physical
index with the primary rows at the selected root. For each row it computes
the term with the same code the writer uses (reading overflow values in
full). It then checks that the index has a posting for exactly that term at
the row's posting slot, and no other postings. The comparison uses logical
postings (term, bucket, slot), not encoded leaf bytes. Two files with
different leaf cuts but the same postings verify the same.

| Finding kind | Meaning |
| --- | --- |
| `index-posting-missing` | A row has a term but no posting. Lookups by that term miss the row. |
| `index-posting-stale` | A posting names a live row whose document has a different term, or no term. |
| `index-posting-dead-slot` | A posting names a slot that holds no row. Open refuses such a file. |
| `index-unique-duplicate` | Two live rows have the same non-NULL term in a `UNIQUE` index. |
| `index-findings-truncated` | One index has more per-posting findings than the 32 listed; the detail gives how many more, and `unlisted=` sums them over all indexes. |
| `index-digest-mismatch` | A bucket's postings disagree with its rows, but no single posting could be named. |

The summary line `index check=... row_terms=<n> postings=<n>` reports whether
the check ran and how many it compared. On a clean file the two counts are
equal. The check is skipped, with the reason printed, when the primary graph
itself has findings.

Limits:

- It proves the index matches the rows that are present. A row lost from the
  primary graph together with its posting cannot be detected.
- Full-text (tin) indexes and skip indexes are not checked.
- Each index lists at most 32 per-posting findings and counts the rest in
  `unlisted=`, so listed plus unlisted is every per-posting finding the walk
  names. Postings are named for every mismatched primary bucket, 64 buckets
  per extra pass over the index. Two rows of a `UNIQUE` index that share a
  term and both lack postings are named only when their buckets fall in the
  same pass.
- Cost: one extra decode of every row (including its overflow chain) per
  index, plus one pass over every index leaf. Memory grows with the number of
  primary leaves, not postings. Only mismatched buckets are read a second
  time.

## Important caveats

- **Directory `verify`:** Runs the full file check on every collection primary
  and prints one `member collection=... result=ok|fail` line per primary, with
  member findings as `finding member="<name>" kind=...`. It also checks
  `txn.vtm`/journal pairing and reports `missing_collection` when a journal
  names a collection whose primary is absent (a clean close leaves no orphan
  journal) and `missing_participant` when a decision names an absent store.
  Entries that are not primaries, journals, or `txn.vtm` are listed as
  `unknown entry=... type=...` without failing. The summary adds `members=`
  and `unknown=`. The embedded database keeps no separate collection list, so
  a collection whose primary and journal were both left out and that no
  decision names cannot be detected.
- **Partial `salvage`:** `salvage` skips overflow values (`overflow_skipped`),
  older duplicate leaves, indexes, and schemas. Require `overflow_skipped=0`
  for complete inline recovery.
- **Cutover:** Always verify `<dst>`, test-open with the exact build, and keep
  the original until application checks pass.
- **`CompactOnline`:** Explicit, single-flight Go API; continuous writes can
  cause retryable conflicts or starvation. After the install it retires the
  old generation from a list written before the install, in batches the
  pending retired-extent table (`MaxRetiredExtents`) can take. Every step
  records in the manifest only against a durable root, on every durability
  lane, and every outcome a failed step cannot know is sticky: the collection
  refuses writes until it is reopened, and open settles the manifest against
  the root it selects before anything allocates. A crash or failure covered by
  the crash matrices (each device commit, each manifest write lost, torn, or
  landed despite its error) therefore leaves a store that opens; the next
  `CompactOnline` finishes the retirement, and ordinary writes in between are
  safe, because retirement never reads the space it has already freed. If
  readers pin retired extents so long that the table cannot drain,
  `CompactOnline` returns `ErrRetiredExtentCapacity` and a later call resumes.
  Once the install root is durable it marks every later root, so the
  migration can only finish; one whose install never became durable is
  abandoned: in one root when its staging space fits the table, otherwise
  through a list of that space freed in batches.

## Source map

- [cmd/vibedb-verify/main.go](../../cmd/vibedb-verify/main.go) · [store/durable/store_file_verify.go](../../store/durable/store_file_verify.go)
- [store/durable/store_file_repack.go](../../store/durable/store_file_repack.go) · [store/durable/store_file_online_compact.go](../../store/durable/store_file_online_compact.go)
