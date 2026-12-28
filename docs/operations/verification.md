# Verify, salvage, and repack

[Documentation](../README.md) / [Operations](README.md) / Verification

Use `vibedb-verify` when a store file fails to open, when you need to confirm a backup copy is sound, or when a healthy store has accumulated excess churn space.

**Preserve the original before running any tool.** Stop the writer, [copy the complete database](embedded-backup.md), and build `vibedb-verify` from the revision that wrote the data. Because `verify` opens files read-only without acquiring a writer lock, it cannot detect concurrent modifications by a running writer. For live RF3 replicas, follow [node recovery](node-failure.md) instead.

1. Run `verify` against the closed copy and record the summary, findings, and exit status.
2. If the primary graph is damaged, use `salvage` for partial recovery; if a healthy file has grown disproportionately large, use `repack`.
3. Verify the output file and reconcile it against application records before replacing anything, because a structurally valid store can still be missing rows.

## Operations

| Command / API | Input | Purpose |
| --- | --- | --- |
| `vibedb-verify verify <file\|dir>` | Quiescent store file or DB dir | Structural graph, row count and exact-index posting check (file); for a dir, that check on every table primary plus primary/journal/`txn.vtm` pairing and missing-table detection |
| `vibedb-verify salvage <src> <dst>` | Damaged store file (read-only) | Rebuilds a fresh file from surviving self-describing primary leaves |
| `vibedb-verify repack <src> <dst>` | Cleanly closed store copy | Reclaims churn space and restores lexical locality (preserves schema, exact indexes, opaque & overflow values) |
| `vibedb-verify backup <repository-dir>` | Cluster [backup repository](backup-restore.md) | Offline check of the repository. Flags are in the [command reference](../reference/cli.md#vibedb-verify-and-kubernetes-helpers). |
| `vibedb-verify pitr <archive-dir\|uri>` | [Raft log archive](backup-restore.md#raft-log-archiving-and-wal-export) | Offline check of the archive. |
| `(*durable.Table).CompactOnline` | Open table | Single-flight live compaction into same-file staging while reads continue |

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
./bin/vibedb-verify verify  ./copy/app.vdb
./bin/vibedb-verify salvage ./broken.vjc ./salvaged.vjc
./bin/vibedb-verify repack  ./closed.vjc ./repacked.vjc
```

A sound table file with two indexes verifies like this:

```text
pages kind=page-catalog count=1
pages kind=primary-exact-catalog count=2
pages kind=primary-exact-leaf count=2
pages kind=primary-exact-pack count=2
pages kind=primary-exact-root count=1
pages kind=primary-leaf count=1
index check="checked" row_terms=6 postings=6
summary root_slot=1 generation=2 file_end=53248 documents=3 free_extents=2 findings=0 unlisted=0
result ok
```

`repack` and `salvage` each print one line of counts and `result ok`:

```text
repack documents=2 source_file_end=28672 output_file_end=20480
salvage leaves_scanned=2 buckets=1 documents=2 overflow_skipped=0 duplicate_skipped=0 output_file_end=20480
```

| Exit status | Last line | Meaning |
| --- | --- | --- |
| 0 | `result ok` | `verify` found nothing. `repack` or `salvage` wrote `<dst>`. |
| 1 | `result fail findings=<n>` | `verify` listed `<n>` findings above the summary, one `finding kind=... offset=... detail="..."` line each. |
| 1 | `error open="<path>": ...`, `error verify=...`, `error create="<dst>": ... file exists`, `error repack=...` or `error salvage=...` on standard error | The command could not read its input or write its output. There is no `result` line. |
| 2 | The usage text | The arguments are wrong. |

`findings=` reports the number of printed findings, while `unlisted=<n>` on the file `summary` line and each directory `member` line counts per-posting index findings beyond the listing cap (see [Exact-index check](#exact-index-check)).

Compare `documents=` (the row count under the selected root) against your expected count. A store that loses its newest root falls back to an older generation with fewer rows: if its recovery journal has already advanced past that older root, `verify` reports `journal_ahead` (see [Important caveats](#important-caveats)); otherwise the file verifies cleanly at the older generation.

## Row count

Whenever every primary page opens, file-mode `verify` compares the count of walked rows against the document count recorded in the root (which `Len` and full scans return).

| Finding kind | Meaning |
| --- | --- |
| `document-count` | The primary graph holds a different number of rows than the root counts. Every page can be sound and the count still wrong, for example after a write that point lookup did not match to its existing row was counted as a new one. `RangeRawCurrent` on such a store also fails, because it checks the rows it visits against the same count. |

Stores written before point lookup found variable-width prefix-integer keys
(`@k-13` sorting before `@k-2` in one leaf) can carry this damage and, in an
indexed store, `index-posting-stale` findings. There is no repair or migration
path for such files; `verify` reports them.

## Space accounting

Every byte below the selected root's file end must have exactly one owner. The verifier walks all reachable pages and overflow chains, replays the free set (including fenced extents), and accounts for the fixed prefix, free-log pages, and any in-progress compaction referenced by the root:

| Compaction state | Space still owned besides manifest slots |
| --- | --- |
| Building the target | All reserved staging extents |
| Target installed or abandoned through a list | Retirement list and all entries awaiting retirement |

The verifier applies the same durable root boundaries used on reopen when tallying staging reservations and retirement batches, checking the full allocation of every page and free extent:

| Finding kind | Meaning |
| --- | --- |
| `leak` | A byte range nothing accounts for: space the store can neither reach nor reuse. The detail names the page header found at its start, if any. |
| `overlap` | A byte range with owners of two classes, for example a free extent or an unretired list entry over a reachable page. A later allocation or retirement would overwrite live data. |
| `migration` | The compaction manifest, its staging chain, or its retirement list named by the root does not authenticate. |
| `overflow` | An overflow page fails to open or does not match the reference that reached it. |

Up to 16 `leak` and 16 `overlap` ranges are printed per walk, followed by a summary finding reporting the total count and byte size across all ranges. The tables here cover the findings operators encounter most frequently; the verifier also emits per-page-type findings such as `superblock`, `root`, `primary-leaf`, `tin-sidecar`, and `skip-summary`, each identifying the structure that failed to open or authenticate and explaining why in `detail`.

## Exact-index check

When verifying a store with exact indexes, file-mode `verify` also cross-checks every physical index against the primary rows at the selected root. For each row, it recomputes the term using the writer's encoding logic (reading overflow values in full) and asserts that the index contains a posting for that exact term at the row's posting slot, with no extraneous postings. Because the comparison checks logical postings `(term, bucket, slot)` rather than raw leaf bytes, two files with different leaf splits but identical postings verify identically.

| Finding kind | Meaning |
| --- | --- |
| `index-posting-missing` | A row has a term but no posting. Lookups by that term miss the row. |
| `index-posting-stale` | A posting names a live row whose document has a different term, or no term. |
| `index-posting-dead-slot` | A posting names a slot that holds no row. Open refuses such a file. |
| `index-unique-duplicate` | Two live rows have the same non-NULL term in a `UNIQUE` index. |
| `index-findings-truncated` | One index has more per-posting findings than the 32 listed; the detail gives how many more, and `unlisted=` sums them over all indexes. |
| `index-digest-mismatch` | A bucket's postings disagree with its rows, but no single posting could be named. |

When exact indexes are present, `index check="checked" row_terms=<n> postings=<n>` appears before the summary and reports how many entries were compared (equal counts on a clean file); stores without exact indexes omit this line. If the check could not run, the value reads `skipped: <reason>` (for example `skipped: primary graph findings` when the primary rows were unreadable). Directory mode reports the same value in each `member` line's `index_check=` field.

Limits:

- It proves the index matches the rows that are present. A row lost from the
  primary graph together with its posting cannot be detected.
- The posting comparison covers exact indexes only. Full-text (tin)
  sidecars and skip summaries are read and authenticated, and damage is
  reported as `tin-sidecar` or `skip-summary`, but their contents are not
  compared with the rows.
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

- **Directory `verify`:** Runs the full file check on every table primary
  and prints one `member table=... result=ok|fail` line per primary, with
  member findings as `finding member="<name>" kind=...`. It also checks
  `txn.vtm`/journal pairing and reports `missing_table` when a journal
  names a table whose primary is absent (a clean close leaves no orphan
  journal) and `missing_participant` when a decision names an absent store.
  Entries that are not primaries, journals, or `txn.vtm` are listed as
  `unknown entry=... type=...` without failing. The summary adds `members=`
  and `unknown=`. The embedded database keeps no separate table list, so
  a table whose primary and journal were both left out and that no
  decision names cannot be detected.
- **SQL catalog `verify`:** Passing a SQL catalog (`app.vdb`) or its
  `app.vdb.tables/` directory verifies every table the catalog names, with
  one `member table="<SQL name>"` line each. A cataloged table whose store
  is absent is reported as `missing_table`. A directory that holds no table
  store at all is refused with exit status 1 and `error verify=...: no
  table stores found`, so `result ok` always means at least one store was
  checked.
- **Store and journal pairing:** File, directory and catalog `verify` also
  check each store against its recovery journal (`<file>.rjournal`) the way
  open does. `journal_missing` means the selected root names a journal that
  is absent, `journal_identity` that the journal belongs to another store,
  and `journal_ahead` that the journal has moved past the root recovery
  selected. That happens when the newest superblock is damaged and recovery
  falls back to an older root: the pages verify, but open fails with
  `recovery journal is ahead of the store root`.
- **Partial `salvage`:** `salvage` skips overflow values (`overflow_skipped`),
  older duplicate leaves, indexes, and schemas. Require `overflow_skipped=0`
  for complete inline recovery.
- **Cutover:** Always verify `<dst>`, test-open with the exact build, and keep
  the original until application checks pass.

### Resume an online compaction

`CompactOnline` is invoked explicitly and runs single-flight; continuous foreground writes can introduce retryable conflicts or starve completion.

| Outcome | What to do |
| --- | --- |
| `ErrRetiredExtentCapacity` (`vibedb: Store retired extent capacity exhausted`) | Release long-lived readers that pin retired extents. Call again to resume. |
| A failed step leaves durability uncertain | The table refuses writes. Reopen so recovery can reconcile the manifest with the selected root before allocating space. |
| Installation committed before interruption | Call again to finish retiring the old generation. Ordinary writes between calls are safe because retirement never reads freed space. |
| Installation never became durable | Recovery abandons staging in one root when it fits, otherwise in batches through a retirement list. |

Compaction writes the retirement list before installing the target so that every subsequent root records a durable installation. Retirement progresses in batches bounded by `MaxRetiredExtents`, with each manifest step referencing a durable root along every durability path. Crash tests cover interrupted device commits as well as manifest writes that were lost, torn, or persisted despite returning an error.

## Source map

- [cmd/vibedb-verify/main.go](../../cmd/vibedb-verify/main.go) · [store/durable/store_file_verify.go](../../store/durable/store_file_verify.go)
- [store/durable/store_file_repack.go](../../store/durable/store_file_repack.go) · [store/durable/store_file_online_compact.go](../../store/durable/store_file_online_compact.go)
