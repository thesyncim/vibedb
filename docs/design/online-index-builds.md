# Online index builds without a write drain

[Documentation](../README.md) / [Design](README.md) / Online index builds

Status: proposed. Nothing in this document is built yet except the parts
listed under [What exists today](#what-exists-today).

On an RF3 cluster today, `CREATE INDEX` and `CREATE UNIQUE INDEX` copy
the table into a shadow image. They then drain writes on every group of
the table and switch each group to the new image at one exact applied
index. While the drain holds, concurrent writers wait. A writer waits at
most 10 seconds before its statement fails, and the drain can last
longer than that.

This design removes the drain and the image switch for index DDL. It
follows the schema-change protocol of F1 (Rae et al., *Online,
Asynchronous Schema Change in F1*, VLDB 2013). Each index build moves
through these states:

1. absent
2. delete-only
3. write-only
4. backfilled at a timestamp
5. validated (unique indexes only)
6. public

Each step is one replicated schema version. Leases guarantee that at
most two versions are live at once. A writer never waits on a schema
change and never sees an error caused by one.

## Why the drain exists

A group's replicated state machine validates every command against its
relation manifest: the set of relations, their validators and their
local indexes (`replicatedstate.Machine.manifestDigest`). The manifest
is part of the apply contract. Changing it today is a schema transition
(`RecordSchema`) that carries a new contract and a new data image.

1. The shard builds a shadow copy of the table under the new schema
   (`BuildReplicatedSchemaDDLShadow`). A change stream keeps it current.
2. The gateway takes the group's route gate exclusively. That stops new
   transactions from being admitted (`routegate.Machine.Draining`).
3. Each replica finalises the shadow at the applied index the drain
   fenced (`FinishReplicatedSchemaCapture`), and the transition names that
   index (`SchemaTransition.SourceApplied`). Replicated state stores the
   index of the last entry that could have changed rows or schema
   (`State.ContentApplied`). The transition applies only if that index is
   at or below the one it names, so elections, refused writes and aborts
   may follow the cut, and a write that commits after it may not. A
   refused transition changes nothing on any replica
   (`TestSchemaChangeRefusesImageCutBeforeRelease`), and every later copy
   of it is refused too (`TestRefusedSchemaChangeStaysRefused`). Each entry is
   classified by its kind and the group's fences, never by the rows it
   found, so every replica records the same index
   (`TestContentAppliedDoesNotDependOnRows`).
4. The new runtime generation is installed and the drain is released.

Steps 2 to 4 are the write outage. Measurements from the strict process
test (`TestPostgreSQLDevOnlineIndexDDLWithConcurrentWriter`) on a loaded
three-node dev cluster:

- Writers whose wait outlasts the 10-second pre-admission window return
  `40003` (outcome unknown, `context deadline exceeded`).
- Writes admitted just before the drain applied commit behind it and
  return `40001` with result code 11, the drain's no vote.
- A second index on a table that already has a global index fails the
  DDL itself (`schemainstall: request conflicts with durable state`).
  - The writers' coordinated transactions keep appending abort and retire
    entries during the drain, so the exact cut moves.
- Under heavy load, an online DDL that timed out after sealing its job
  used to leave its shadow retained, and the next DDL on the same table
  failed its shadow build with the same `request conflicts with durable
  state`. Fixed: every build records its cleanup token in the job, and the
  failed job keeps its table's queue position until it is settled: the
  shadow is discarded and any drain the job began is released, or the
  change is completed when it is past its point of no return
  (`dbjob.RecoverOne`, `settleSealedShadow`). The next DDL on the table
  settles it inline, without waiting for a monitor tick. Every gate step
  of an operation resumes one topology session per group, so a release
  after a cancelled drain wait no longer collides with the session the
  acquire left open.

Patching any one of these keeps the outage and moves the failure
elsewhere. The drain has to go.

## What exists today

Most of the F1 machinery is already present for global indexes:

| Need | Existing piece |
| --- | --- |
| Index states in the catalog | `gateway.IndexLifecycle`: `IndexBuilding`, `IndexCatchingUp`, `IndexReady`, `IndexDraining`. Only `IndexReady` is planned for reads. |
| Writers maintain a non-public index | Writers plan global-index maintenance for an `IndexBuilding` descriptor. |
| Backfill safe against concurrent writers | `ExecuteReplicatedGlobalIndexBackfill` writes each entry with `PutAbsentOrEqual`, fenced by a digest check of the base row in the same command. The entry lands only if the row it was derived from is still current. |
| Unique validation | The backfill rejects a duplicate non-NULL key with `23505` and rolls the descriptor back. |
| Promotion to public | `BuildGlobalIndexLifecycleTransition` publishes `IndexReady` through a catalog CAS. |
| Bounded live versions | Execution pins pin the catalog generation a request was planned against. The rollout's `Drained` step proves that every pin of the old generation is released. |

What is missing is step 1 of a build. Adding the hidden index relation
to each base group's manifest still goes through the shadow image and
the drain. Local (`USING tin`, exact) indexes take the same path.

## Design

### 1. Metadata-only manifest transitions

A schema step that adds an empty relation, or adds or removes a local
index, does not transform any existing row. It needs no data image. It
becomes a new transition kind, recorded in the log like `RecordSchema`
but carrying only:

- the from-manifest and to-manifest digests
- the from and to schema generations
- the relation or index definition being added or removed

Every replica applies it deterministically at its log index N:

- **Global index relation.** It opens the new relation empty, under its
  validator.
- **Local index.** It registers the index in the write-only state on the
  base table. Entries are maintained for writes applied after N. Reads
  do not use the index yet.

There is no shadow, no capture stream, no exact cut and no runtime
generation switch. That removes the activation-time waiter loss that
produces in-doubt writes today. Because nothing has to stay fixed, the
route gate is not taken.

### 2. Two admissible schema generations

A command carries its schema generation in its fence. Today a command at
generation v is stale once the group is at v+1. For a metadata-only step
from v to v+1, the state machine admits both. It decides what a v
command means by the F1 rule for the step:

| Step (v → v+1) | A command planned at v, applied after N |
| --- | --- |
| absent → delete-only | Applies. It writes no index entries, and none exist yet. |
| delete-only → write-only | Applies. The state machine also removes the old row's index entry on update or delete, so no orphan survives. |
| write-only → backfilled | Applies. Index maintenance is derived at apply time from the row images. A command planned at v therefore maintains the index exactly like a command planned at v+1. |
| validated → public | Applies. Only read planning changes. |

The state machine derives index maintenance from the stored before-image
and the written after-image when it applies a write. It does not take
index entries from the planner. That is what makes a command planned
one version earlier safe. It is the property F1 gets from a writer
using either of two adjacent schemas.

A command two versions behind is stale, as today. The window never
widens past two because of leases (next section).

### 3. Leases and the two-version invariant

Each schema step publishes a catalog generation. A gateway plans
requests under an execution pin of the generation it read. The step
controller advances from v+1 to v+2 only after both:

1. Every group has applied the v → v+1 transition.
2. The `Drained` proof shows no execution pin of generation v is still
   live.

That is F1's rule: wait one lease period before the next step. Here it
is enforced by proof rather than by a timer. A pin that outlives its
lease is fenced at admission, as pins are today.

### 4. Backfill at a timestamp

Once every group is write-only, the controller picks a backfill
timestamp T. T must be at or after the commit timestamp of every group's
write-only transition. Every write committed after T maintains the index
itself.

The backfill scans the base relation as of T (`as-of` reads, see
[As-of reads](as-of-reads.md)). For each row it writes the entry with
the existing fenced primitive: `PutAbsentOrEqual` on the entry,
conditioned on the base row's digest still matching in the same
command.

- **Row unchanged since T.** The entry lands.
- **Row changed or deleted since T.** The fenced write fails. The
  writer that changed the row has already maintained the entry, or
  removed it.

The backfill runs as ordinary transactions. It never blocks writers. A
conflict with a concurrent writer retries only the backfill's own
chunk.

### 5. Validate, then make public

A non-unique index becomes public directly after the backfill.

A unique index is validated first. The backfill already refuses a
duplicate it observes (`23505`). Validation closes the remaining race: a
concurrent insert of a duplicate key while write-only is refused by the
unique validator at apply. Writers see a constraint error only for a
real duplicate, as they would after the index is public. Validation
then checks entries against rows for each group:

- the entry count equals the number of non-NULL-key rows at a read
  timestamp after the backfill
- every sampled entry resolves to its row

If validation fails, the controller runs the steps backwards to absent.

### 6. Dropping an index

Dropping runs the same states in reverse: public, write-only,
delete-only, absent. At absent, the relation is removed by a
metadata-only transition, and its storage is reclaimed in the
background.

### 7. Steps that still need an image

`ALTER TABLE` steps that rewrite stored rows (a type change, a rename
that changes encoded keys) still need a data transform. In F1 these are
backfills into a new column. The same structure applies: add the new
column write-only, backfill at T, switch reads, then drop the old
column. The shadow and drain path remains only for transforms that
cannot be expressed that way. It is not on the index path.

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

Compared with CockroachDB:

- CockroachDB moved to a temporary index plus merge because `AddSSTable`
  writes at the backfill timestamp could shadow newer writes in MVCC.
- Here the backfill writes through Raft as ordinary conditional
  commands. The base-row digest fence gives the same guarantee without a
  temporary index.
- The trade-off is backfill throughput: one Raft command per chunk
  rather than one ingested SST.

Deciding index maintenance at apply time, rather than in the writer, is
the main difference from both systems. It lets a group admit commands
planned one version apart without either planner knowing about the
other.

## Rollout plan

1. **Metadata-only transition kind.** Add the record and its apply and
   replay rules in `internal/replicatedstate`. Test with machine-level
   determinism and reopen tests.
2. **Apply-time index maintenance and two-version admission.** Cover
   local and global index relations. Add a differential test against
   the current planner-derived maintenance.
3. **Gateway step controller.** Drive the states through the catalog
   with the `Drained` proof between steps. Reuse the existing backfill
   and promotion code.
4. **Retire the index path through the shadow image.** The process test
   must pass with zero writer errors:
   - two DDLs on the same indexed table
   - `USING tin`
   - unique and covering indexes
5. **Extend to dropping indexes and to row-rewriting `ALTER TABLE`
   steps.**

Each step lands with its own tests. Steps 1 and 2 change the replicated
apply contract, so they ship with a new contract version and a replay
test over logs written by the previous version.

## Source map

- [gateway/index_metadata.go](../../gateway/index_metadata.go) ·
  [gateway/global_index_lifecycle.go](../../gateway/global_index_lifecycle.go)
- [internal/gatewayruntime/pgwire_schema_ddl.go](../../internal/gatewayruntime/pgwire_schema_ddl.go)
- [sql/driver/schema_ddl_shadow.go](../../sql/driver/schema_ddl_shadow.go) ·
  [sql/driver/schema_ddl_target.go](../../sql/driver/schema_ddl_target.go)
- [internal/routegate/machine.go](../../internal/routegate/machine.go) ·
  [internal/replicatedstate/apply.go](../../internal/replicatedstate/apply.go)
