# Online index builds without a write drain

[Documentation](../README.md) / [Design](README.md) / Online index builds

Status: proposed. Nothing described here is implemented yet except the
components listed under [What exists today](#what-exists-today).

On an RF3 cluster today, `CREATE INDEX` and `CREATE UNIQUE INDEX` build a
shadow copy of the table, drain writes across every group holding that table,
and switch each group to the new image at an exact applied index. While the
drain is active, concurrent writers block; a writer waits at most 10 seconds
before its statement fails, and drains can exceed that bound.

This proposal removes both the drain and the image switch for index DDL by
following the asynchronous schema-change protocol from F1 (Rae et al., *Online,
Asynchronous Schema Change in F1*, VLDB 2013). Each index moves through six
states:

1. absent
2. delete-only
3. write-only
4. backfilled at a timestamp
5. validated (unique indexes only)
6. public

Each step publishes one replicated schema version, and execution-pin leases
guarantee that at most two adjacent versions are live simultaneously. Writers
never block on a schema change or fail because one is running.

## Why the drain exists

A group's replicated state machine validates every command against its
relation manifest—the set of relations, their validators, and their local
indexes (`replicatedstate.Machine.manifestDigest`). Because the manifest forms
part of the apply contract, modifying it currently requires a `RecordSchema`
transition carrying both a new contract and a new data image:

1. The shard builds a shadow copy of the table under the target schema
   (`BuildReplicatedSchemaDDLShadow`) and keeps it current via a change stream.
2. The gateway acquires the group's route gate exclusively, halting admission
   of new transactions (`routegate.Machine.Draining`).
3. Each replica finalizes the shadow at the applied index fenced by the drain
   (`FinishReplicatedSchemaCapture`), and the transition records that index
   (`SchemaTransition.SourceApplied`). Replicated state tracks the index of the
   last entry that could have altered rows or schema (`State.ContentApplied`),
   applying the transition only when `ContentApplied` is at or below
   `SourceApplied`. Elections, refused writes, and aborts may therefore follow
   the cut, whereas a write committed after it cannot. A refused transition
   mutates nothing on any replica
   (`TestSchemaChangeRefusesImageCutBeforeRelease`), and every subsequent replay
   remains refused (`TestRefusedSchemaChangeStaysRefused`). Entries are
   classified solely by kind and group fences—never by row contents—so all
   replicas record the same index (`TestContentAppliedDoesNotDependOnRows`).
4. The new runtime generation is installed and the drain is released.

Steps 2 through 4 constitute the write outage. Measurements from the strict
process test (`TestPostgreSQLDevOnlineIndexDDLWithConcurrentWriter`) on a
loaded three-node dev cluster show the resulting failures:

- Writers waiting past the 10-second pre-admission window return `40003`
  (outcome unknown, `context deadline exceeded`).
- Writes admitted immediately before the drain commit behind it and return
  `40001` with result code 11 (the drain's no vote).
- A second index on a table that already carries a global index fails the DDL
  itself with `schemainstall: request conflicts with durable state`, because
  coordinated writers continue appending abort and retire entries during the
  drain and advance the exact cut.
- Previously, an online DDL that timed out after sealing its job left its
  shadow retained, causing the next DDL on the same table to fail its shadow
  build with the same `request conflicts with durable state`. That bug is
  fixed: each build stores its cleanup token in the job, and a failed job
  retains its table's queue position until settled (`dbjob.RecoverOne`,
  `settleSealedShadow`), either discarding the shadow and releasing any drain
  it started or completing the change past its point of no return. The next
  DDL on the table settles it inline without waiting for a monitor tick, and
  all gate steps of an operation resume a single topology session per group so
  releasing a cancelled drain wait no longer collides with the session left
  open by acquire.

Fixing individual symptoms preserves the outage and shifts the failure mode;
eliminating the outage requires eliminating the drain.

## What exists today

Much of the F1 state machinery already exists for global indexes:

| Need | Existing piece |
| --- | --- |
| Index states in the catalog | `gateway.IndexLifecycle`: `IndexBuilding`, `IndexCatchingUp`, `IndexReady`, `IndexDraining`. Only `IndexReady` is planned for reads. |
| Writers maintain a non-public index | Writers plan global-index maintenance for an `IndexBuilding` descriptor. |
| Backfill safe against concurrent writers | `ExecuteReplicatedGlobalIndexBackfill` writes each entry with `PutAbsentOrEqual`, fenced by a digest check of the base row in the same command. The entry lands only if the row it was derived from is still current. |
| Unique validation | The backfill rejects a duplicate non-NULL key with `23505` and rolls the descriptor back. |
| Promotion to public | `BuildGlobalIndexLifecycleTransition` publishes `IndexReady` through a catalog CAS. |
| Bounded live versions | Execution pins pin the catalog generation a request was planned against. The rollout's `Drained` step proves that every pin of the old generation is released. |

The missing piece is step 1: adding a hidden global-index relation to each
base group's manifest—and adding local indexes such as `USING tin` or exact
indexes—still goes through the shadow image and write drain.

## Design

### 1. Metadata-only manifest transitions

Adding an empty relation or adding or removing a local index transforms no
existing rows and needs no data image. It becomes a new metadata-only
transition kind recorded in the Raft log like `RecordSchema`, carrying only the
from-manifest and to-manifest digests, the from and to schema generations, and
the relation or index definition being added or removed.

Every replica applies the transition deterministically at log index `N`:

- **Global index relation.** Opens the new relation empty under its validator.
- **Local index.** Registers the index in write-only state on the base table so
  subsequent writes maintain its entries while reads ignore it.

Without a shadow image, capture stream, exact cut, or runtime generation
switch, activation no longer drops waiters or produces in-doubt writes, and the
route gate is never taken.

### 2. Two admissible schema generations

Commands carry their schema generation in the fence, and today any command at
generation `v` is rejected as stale once a group reaches `v+1`. Across a
metadata-only step from `v` to `v+1`, the state machine admits both versions
and interprets commands planned at `v` using the F1 rule for that transition:

| Step (v → v+1) | Behavior of a command planned at `v`, applied after `N` |
| --- | --- |
| absent → delete-only | Applies normally; writes no index entries because none exist yet. |
| delete-only → write-only | Applies normally; the state machine also removes the old row's index entry on update or delete so no orphan survives. |
| write-only → backfilled | Applies normally; index maintenance is derived at apply time from the row images, so a `v` command maintains the index identically to a `v+1` command. |
| validated → public | Applies normally; only read planning changes. |

Deriving index maintenance inside the state machine from the stored
before-image and written after-image—rather than accepting precomputed index
entries from the planner—is what makes adjacent schema generations mutually
compatible. Commands two versions behind remain stale as today, and leases
prevent the live window from exceeding two generations.

### 3. Leases and the two-version invariant

Each schema step publishes a new catalog generation, and gateways execute
requests under an execution pin of the generation they read. The step
controller advances from `v+1` to `v+2` only after every group has applied the
`v → v+1` transition and the `Drained` proof confirms that no execution pin of
generation `v` remains live. This enforces F1's lease wait by proof rather
than wall-clock delay; any pin that outlives its lease is fenced at admission
just as it is today.

### 4. Backfill at a timestamp

Once every group reaches write-only state, the controller selects a backfill
timestamp `T` at or after the commit timestamp of every group's write-only
transition, ensuring that all subsequent writes maintain the index themselves.
The backfill scans the base relation at `T` (see [as-of reads](as-of-reads.md))
and writes each entry via the existing fenced primitive: `PutAbsentOrEqual` on
the index entry conditioned on the base row's digest still matching within the
same command. If a row is unchanged since `T`, the entry lands; if a concurrent
writer changed or deleted it, the fenced write fails harmlessly because that
writer already maintained or removed the entry. Running as ordinary
transactions, the backfill never blocks writers, and conflicts retry only the
backfill's own chunk.

### 5. Validate, then make public

Non-unique indexes transition directly to public after backfill completes.
Unique indexes run an additional validation phase: while the backfill rejects
duplicates it observes with `23505`, concurrent duplicate inserts during
write-only state are rejected at apply time by the unique validator, so writers
see constraint errors only for genuine duplicates. Validation then confirms per
group that the entry count equals the number of non-NULL-key rows at a read
timestamp after backfill and that every sampled entry resolves to its base row.
If validation fails, the controller steps the index backward to absent.

### 6. Dropping an index

Dropping an index traverses the states in reverse—public, write-only,
delete-only, absent. At absent, a metadata-only transition removes the relation
and storage is reclaimed in the background.

### 7. Steps that still need an image

`ALTER TABLE` operations that rewrite stored rows (such as type changes or
renames altering encoded keys) still require data transformation. In F1 these
are expressed by adding a new column write-only, backfilling at `T`, switching
reads, and dropping the old column; the shadow-and-drain path remains only for
transforms that cannot be structured that way, off the index path entirely.

## Comparison

| | F1 (2013) | CockroachDB | This design |
| --- | --- | --- | --- |
| Schema versions | Per-step schema, at most two live | Descriptor versions, at most two live | Catalog generations, at most two admissible per group |
| Invariant enforcement | Lease period, servers that cannot renew stop serving | Descriptor leases, `WaitForOneVersion` | Execution pins plus the `Drained` proof, and admission fencing of stale pins |
| Intermediate states | delete-only, write-only, then public | `DELETE_ONLY`, `WRITE_ONLY` (`DELETE_AND_WRITE_ONLY`), `BACKFILLING`, `MERGING`, then `PUBLIC` | delete-only, write-only, backfilled, validated, then public |
| Where index maintenance is decided | Writer, from its schema | SQL writer, from its descriptor version | State machine at apply, from row images |
| Backfill | MapReduce at a snapshot, writes that do not overwrite newer data | Since 22.2: MVCC-compliant. Backfill into the new index with `AddSSTable`, while a temporary index captures concurrent writes, then merge | As-of scan at T, writes fenced by base-row digest in the same command |
| Unique validation | Not in the paper's core protocol | Count query comparing the index with the table | Apply-time unique validator while write-only, then a count check per group |
| Writer impact | None | None. Writes are not blocked. | None. No drain is taken. |

CockroachDB introduced a temporary index plus merge because `AddSSTable`
writes at the backfill timestamp could shadow newer MVCC writes. Here, the
backfill writes through Raft as ordinary conditional commands fenced by the
base-row digest, achieving the same safety without a temporary index at the
trade-off of one Raft command per chunk rather than ingested SSTs. Computing
index maintenance at apply time rather than in the planner is the primary
departure from both systems, allowing adjacent-version commands to coexist
transparently.

## Rollout plan

1. **Metadata-only transition kind.** Add the record, apply rules, and replay
   rules in `internal/replicatedstate`, verified with machine-level determinism
   and reopen tests.
2. **Apply-time index maintenance and two-version admission.** Cover both local
   and global index relations, validated differentially against today's
   planner-derived maintenance.
3. **Gateway step controller.** Drive state transitions through the catalog
   with `Drained` proofs between steps, reusing existing backfill and promotion
   logic.
4. **Retire the shadow-image index path.** Require the process test to pass
   with zero writer errors across two DDLs on the same indexed table,
   `USING tin`, and unique and covering indexes.
5. **Extend to drops and row-rewriting `ALTER TABLE` steps.**

Steps 1 and 2 alter the replicated apply contract, so they ship under a new
contract version accompanied by replay tests over logs written by the previous
version.

## Source map

- [gateway/index_metadata.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/index_metadata.go) ·
  [gateway/global_index_lifecycle.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/global_index_lifecycle.go)
- [internal/gatewayruntime/pgwire_schema_ddl.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/gatewayruntime/pgwire_schema_ddl.go)
- [sql/driver/schema_ddl_shadow.go](https://github.com/thesyncim/vibedb-cluster/blob/main/clusterdriver/schema_ddl_shadow.go) ·
  [sql/driver/schema_ddl_target.go](https://github.com/thesyncim/vibedb-cluster/blob/main/clusterdriver/schema_ddl_target.go)
- [internal/routegate/machine.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/routegate/machine.go) ·
  [internal/replicatedstate/apply.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/apply.go)
