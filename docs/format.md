# Development on-disk format

[Documentation](README.md) · [Stability](status.md)

Start with the files needed to reopen a collection. The primary stores
pages, the journal stores recent changes and the decision log ties
multi-collection commits together. A copy of the primary alone can omit
acknowledged writes.

This page describes the development Format 0 layout. Use the
[backup procedure](operations/embedded-backup.md) for a copy and the
[golden images](../internal/storeio/testdata/format0/README.md) to check a
codec change. See [corpus persistence](../corpus/persist.go) for the
separate search snapshot format.

## Recovery unit

| Component | Purpose | Backup rule |
| --- | --- | --- |
| Collection primary (`.vjc`) | Immutable pages + alternating roots | Keep with `.rjournal` |
| `.rjournal` | Redo/delta records & conditional prepares | Never separate from primary |
| `.tin` sidecar | CRC32C-checksummed sealed full-text postings (`vdbT` metadata, footer-indexed `tinF` streams) | Optional cache; rebuilt on mismatch; written only for physically durable generations |
| `.tin.compact-*` | Process-private compacted full-text base (`tinF` streams), unlinked once written (opened with delete sharing on Windows) | Never back up; never trusted; removed at open and at drop, and a scratch base the platform would not unlink while open also when its last reader releases it (including at `Close`) |
| `txn.vtm` | Cross-collection commit decision log | Keep with complete DB directory |
| Shared node log | Descriptor catalog, segmented Raft log, checkpoints | Preserve whole node dir + keys |
| Raft WAL family | AES-256-GCM authenticated consensus state | Preserve identity, keys, manifest |

Never copy live files; close writers or use a certified cut protocol. Physical
nodes use [NodeStore](../internal/raftstore/node_store.go) and
[seglog](../internal/raftstore/seglog/) (separate from the `.vjc` page layout).

## Page envelope and collection graph

Pages use a 64-byte header, body, and 8-byte CRC32C trailer (accidental
corruption detection, not adversarial authentication). Base allocation quantum
is 4 KiB; max extent defaults to 64 KiB (hard codec cap 64 MiB). Mutable
prefix:

| Offset | Region |
| ---: | --- |
| `0` / `4096` | Alternating root slots A / B |
| `8192` / `12288` | Undo capsules A / B |
| `16384+` | Immutable data extents |

The durable collection is copy-on-write (not LSM): alternating roots, state
root, lexical key router, class-6 `VCS1` compact primary leaves (supporting
arithmetic scalar sequences for ≥64 values), inline + raw linked overflow pages
(uncompressed), exact-index catalogs/term leaves/postings, and free/retired
extent metadata.

A compact primary leaf holds at most 4,096 rows in one extent of at most
64 KiB. A collection with an exact or full-text index, and a non-opaque member
of a checkpoint group with `OverlaySlotGeometry`, keeps 256-slot leaves of at
most 256 rows. A single-row write into a full leaf splits it at the
median row. A batch that overflows a leaf first publishes a
content-equivalent split into K ranges (K from the canonical span planner),
then the batch itself. The split follows a checkpoint of the rows already
acknowledged; a collection without an exact index skips that checkpoint when
the only pending rows are the leaf's own row overlay and folds them into the
split instead. If every new key sorts after the leaf's last row
(time-ordered ingest), the cuts are the planner's maximal prefixes, so full
leaves stay full. Otherwise the K−1 cuts sit at equal-weight quantiles of the
leaf and batch keys, provided each range is still one canonical span for both
the published and the post-batch rows, so both halves keep room to grow; the
256-slot geometry keeps maximal-prefix cuts. The cut choice changes no
on-disk grammar.

Root commit order: `data writes → data barrier → alternate root write → final sync`.
A root-write or final-sync failure is outcome-unknown; close and reopen.

## Online compaction manifest

`CompactOnline` writes its new generation into staging extents at the file
end. The state root's `MigrationManifestOffset` names two 4 KiB manifest
slots (`SGMIGR00`, 608-byte header, CRC32C trailer); the slot with the higher
sequence wins, so a torn slot falls back to the other. Each staging extent
starts with a `PageMigrationStagingChain` page (kind 18) that links back to
the previous one; unused tails are `PageMigrationPadding` pages (kind 19).
Every migration step makes the current root durable before it records
anything in the manifest, on every durability lane, and a manifest write is
synced before the root that depends on it; `Create` writes the manifest before
the root that publishes its locator. A growth records its reservation in the
manifest before the allocator root that publishes it; `Open` then finds the
selected root either at the reservation's base, and marks the migration
Abandoned (phase 5), or at its end, and writes the chain link, before anything
can allocate.

The install root sets the state root's `MigrationInstalledGeneration` to its
own generation; every later root carries it and the root that clears
`MigrationManifestOffset` clears it. `Open` turns a Ready manifest into
Published when the root carries the marker and into Abandoned when it does
not, so a migration whose target was installed can never be abandoned.

A migration whose target was never installed is abandoned: its staging
extents and manifest are freed by one root when they fit the pending
retired-extent table, and otherwise the manifest moves to Abandoned, the
extents are written as a retirement list of their own, and the batches below
free them.

Before the install, the build writes a retirement list into staging extents
of its own: `PageMigrationRetirementList` pages (kind 20), each holding up to
`(PageSize - 152) / 16` sorted, merged `(offset, length)` entries and a link
to the previous list page. The list names everything the install makes free:
the source primary graph with its overflow chains, the source exact index,
the source catalog when the target replaces it, the build's sort runs and
padding, and the chain pages of the target's staging extents. The manifest
records the list tail, page and entry counts, where the list's own extents
start, and a cursor `(list page, entry, ordinal)`. Each list page also
carries its sequence and the cumulative entry and byte counts through it; a
backward walk checks every link against them.

Retirement frees list entries only, in batches, newest page first. Before
each batch's root the manifest records an intent (root generation, cursor,
ordinal); after the root is durable the same writer hold moves the cursor
and clears the intent. `Open` resolves a leftover intent before journal
replay: a selected root at or past the intent's generation whose free set
holds every extent of the batch adopts it, an older root that holds none of
them discards it, and anything else fails the open. The root that frees the
list's own extents and the manifest also clears `MigrationManifestOffset`.

## Recovery journal

Journals bind store identity and durability lane with framed, checksummed
records (torn tails are logically ignored on scan). Header flags (offset 88 in
`.rjournal`, offset 64 in `txn.vtm`) encode allocation mode:

| Flags | Capacity contract |
| ---: | --- |
| `0` | Ordinary unsealed journal |
| `1` | Sealed capacity with strict private physical reservation |
| `3` | Sealed capacity with portable allocation (RF3 default) |

Bit 1 requires bit 0; build grammar digests include these flags, so mismatched
builds fail closed.

## Raft WAL and replicated hidden state

- **Raft WAL:** Preallocated 4 KiB-aligned AES-256-GCM records with digest
  chaining and alternating current slots; Ready batches are idempotent by
  `(node incarnation, Ready ID)`. Snapshots move as certified artifacts
  activated as a new WAL base, never Raft `MsgSnap`.
- **Hidden state:** Reserved key ranges store transaction control, route gates,
  request ledgers, backup, and execution pins; unknown hidden rows fail reopen.
  An execution-pin binding is 281 bytes: the 89-byte canonical request key
  (scope, principal, request ID, tenant digest, big-endian issuer epoch and
  sequence, issuer lane) followed by the request digest, catalog generation,
  manifest and authority digests, target count, contract digest, and
  ledger-home group. The pin command is 493 bytes and the pin record 681;
  an active record names its lease's holder session, the 32-byte session
  digest and little-endian epoch of the execution session whose command
  installed the lease (both zero for a ledger-borne Acquire). A pin record
  exists only while its pin is held: the ledger's ReleaseSchemaPin step
  (alone or inside PrepareReleaseComplete) deletes the record and its
  active-index row in the entry that releases the pin, so every stored
  record is active, and reopen and snapshot install refuse any other. An
  execution session that holds no pin has a lapse row:
  key `0x00 0x02`, big-endian lapse deadline (commit-clock nanoseconds),
  32-byte session digest; value its little-endian epoch. The state document
  counts lapse rows in its execution-session extension (header 672, the
  little-endian count at bytes 664-672, present only when the count is
  nonzero), and that count is part of the system-row total a snapshot is
  checked against; reopen and snapshot install also match each lapse row to
  its session header, and check that every held execution session (one with
  no lapse row) is named, digest and epoch, by exactly one pin record and
  that a pin record whose holder session exists at the epoch it names names
  a held one. Route-gate rows (prefix `0x20`) and the split-capture
  activation row are the system rows the state document does not count. A
  snapshot artifact's verifier tallies them wherever they sort (route-gate
  rows sort before the counted ledger and pin rows), checks after every
  chunk that the counted rows seen do not exceed the state's total, and
  requires the exact total (counted plus tallied) once the system collection
  ends and at the footer. A persisted resume cursor (448 fixed bytes) keeps
  the tally as a little-endian u64 at bytes 440-448. An authority binding (key
  `0x03`, identity digest) names the class an identity's session was opened
  under; it exists exactly while that session does, so the state document's
  binding and session counts are equal and reopen refuses a binding without
  its session. A session's route-gate results, kept beside its retry ring for
  the topology class that orders route gates, are deleted with it.
  Execution-pin commands and their sessions use only the execution-session
  class. Class values 3, 4 and 7 are retired codes: a command naming one is
  refused at decode, and the values are never assigned to another class, so
  no later meaning can alias an old command.
  A route gate is one exclusive drain per group, driven by BeginExclusive
  (route-gate operation 1), ReleaseExclusive (2) and CompactReleased (3)
  under topology authority. Its status, every transition outcome and its
  head row are 132 bytes each. The status and outcomes carry the group's
  count of active transaction controls (`HeldTransactions`, at byte 120:
  prepared participants and unretired coordinators, the state document's
  `ActiveTransactionCount`); the head row stores that field as zero and
  stores a drain held only by transactions as active, because the count is
  rebuilt from the transaction controls on every open. A drain is active once that count
  and the pin counters are zero; no command creates a pin. A route-gate
  result row is 232 bytes. Request-ledger rows use storage
  kinds head (1), plan page (2), pending wave (3), terminal (4), ACK (5),
  continuation (6), payload chunk (7), payload build (8), prepared terminal
  (9) and schema-pin release (10). A pending-wave record has a 224-byte
  header, a continuation record a 312-byte header and a head record an
  856-byte header; a wave carries no route-gate pin.
  The request ledger's open-request index (prefix `0x46`) holds one row per
  head that is not yet Terminal (Planning, Expired or Sealed; a head passes
  through Prepared only inside the one PrepareReleaseComplete entry): a
  122-byte key (prefix, 32-byte
  ledger home, 89-byte canonical request key) and a 1-byte constant value. It
  is written in the Create batch and deleted in the Complete or
  RetireExpiredPlanning batch, and counts
  123 bytes against the ledger's resident budget. A scan entry is 178
  bytes: request key, request digest, phase, then big-endian revision, next
  step ordinal, and planning-lease expiry index, then the 32-byte
  execution-pin binding digest. RetireExpiredPlanning (ledger operation 26,
  no payload, revision CAS from the head revision to revision plus two)
  requires a cleaned Expired head; it deletes the head and open-request rows
  and writes the request's ordinary 640-byte ACK record as a collected
  not-executed tombstone: GC phase complete, the head row's bytes reclaimed,
  terminal-result length zero, and result, ACK-token and release certificate
  digests all equal to SHA-256 over the domain
  `vibedb/request-ledger/not-executed\x00` and the SHA-256 of the key digest.
  StageSinglePayload (ledger operation 27, payload-build revision CAS from
  absent to 3) carries the 392-byte Staging build record at revision 1
  followed by its only chunk record. It applies as the commands it replaces
  (BeginPayloadBuild, StagePayloadChunk and SealPayload), in order and in one
  entry, and leaves the same records. CreateAcquireExecutionPin (ledger operation 29, head revision
  from absent to 1, as Create) carries a Sealed Create head followed by the
  493-byte execution-pin Acquire command; its subject is SHA-256 over the
  domain `vibedb/request-ledger/create-acquire-execution-pin\x00`, the
  terminal contract digest and the SHA-256 of the pin command. It applies
  Create and then the Acquire, which must name the proposing gateway as
  authority and controller and the ledger-home group; the pin record's
  authority digest is SHA-256 over `vibedb/execution-pin/ledger-acquire\x00`
  and the pin command, and its last command digest is the SHA-256 of the pin
  command. That pin record therefore differs from the one Create followed by
  a pin-session Acquire would leave in exactly eight fields, by design: its
  acquire, lease and last applied indexes are the one entry's index (the
  sequence has two entries), its acquire authority, current authority and
  last command digests are taken over the pin command (there is no session
  envelope to take them over), and it names no holder session. Its ledger records equal the sequence's. An
  Acquire it refuses writes nothing; over a head that already matches the
  Create, it answers as Create's exact duplicate and writes nothing. PrepareReleaseComplete
  (ledger operation 30, head revision CAS to revision plus three) carries a
  little-endian 4-byte length, the prepared terminal record and the
  schema-pin release proposal; its subject is SHA-256 over the domain
  `vibedb/request-ledger/prepare-release-complete\x00`, the prepared digest
  and the release record digest. It applies PrepareTerminal,
  ReleaseSchemaPin and Complete in order, Complete with the terminal record
  derived from the release proof the same entry installs; the release proof
  is kept in the schema-pin release row, and the pin record is deleted.
- **Golden fixtures:** `internal/storeio/testdata/format0` holds byte-exact
  current-grammar fixtures (test oracles only, not backward-compatibility
  guarantees).

## Source map

- Page & journal codecs: [internal/storeio/page.go](../internal/storeio/page.go), [recovery_journal.go](../internal/storeio/recovery_journal.go), [testdata/format0](../internal/storeio/testdata/format0)
- Durable & Raft storage: [store/durable/](../store/durable/), [internal/raftstore/](../internal/raftstore/), [internal/replicatedstate/](../internal/replicatedstate/)
