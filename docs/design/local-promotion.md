# Promote a local database to a cluster

[Documentation](../README.md) / [Design](README.md) / Proposed local promotion

**Proposal.** Keep the application on the same SQL API and move an existing
database into a cluster with one explicit, resumable administrative job.
Today, [switching sessions](../../README.md#switch-between-memory-disk-and-a-cluster)
changes the connection. It does not move data. The current
[replicated store binder](../../sql/driver/replicated_store.go) provisions
fresh storage and rejects materialized local tables.

## Keep the normal write path unchanged

Choose the execution mode once when opening a session. An ordinary local
database needs no Raft log, migration journal, dual writes or extra fields
per row. A cluster still needs durable quorum agreement. Promotion pays
the cost of creating that agreement once for the initial database image.

The first version should be offline. Hold the exclusive catalog writer lock,
drain sessions and resolve outstanding transactions. Persist a source fence
that survives process death before taking the snapshot. All local writer
opens, including recovery and administrative tools, must honor it. Reject
older binaries through a format gate before relying on that fence.

## Start with one range per table

Keep primary-key order and existing physical boundaries. Give each table
one initial range when placement permits. Further splits can use the normal
cluster machinery. Do not select new boundaries just to balance the initial
copy.

| Source | Proposed work |
| --- | --- |
| Compatible durable table | Checkpoint once. Clone the immutable file on copy-on-write storage or stream verified extents into private staging. |
| In-memory table | Write one durable base image before acknowledging that a job can resume without the source process. |
| Different encoding, placement or index layout | Report the affected tables during preflight. Rebuild only those objects with a bounded streaming reader. |
| Unsupported catalog object | Fail preflight before fencing. Never silently omit constraints, graph data, sequences, jobs or views. |

Bind a manifest to the source catalog revision, schema, table identities,
root generations, extent checksums, sequence values and target placement.
Preserve embedded storage identifiers or explicitly translate them. Create
fresh cluster, range and log identities and sealed sidecars. Do not copy
an active journal into a voting replica or share a writable inode between
independent writers.

## Make ownership unambiguous

1. **Prepare.** Reserve a unique job and destination in the target catalog.
   Persist the source fence with the job identity. Keep all staged ranges
   inaccessible to clients.
2. **Seed.** Send bounded, checksummed chunks to each replica. Resume by
   manifest digest and chunk number. Verify the complete snapshot, index
   references and schema on each replica. Record the initial Raft snapshot
   index, term and membership consistently with the applied state.
3. **Decide.** Once every required group has a durable quorum for the same
   manifest, commit one catalog decision that activates the ranges. Lagging
   replicas must install the verified snapshot before serving.
4. **Settle.** Record the target identity at the source. Keep the old image
   read-only until verification and explicit cleanup. Existing clients
   reconnect through the cluster session and prepare statements again.

Cancellation before activation must first commit an abort in the same
catalog that can activate the job. Only a confirmed abort permits removing
the source fence. A lost reply or unreachable catalog leaves the source
fenced. A replacement coordinator reads the durable decision and resumes
cleanup or activation. After activation, rollback requires a new migration
that includes subsequent writes.

## Acceptance tests

Crash before and after each durable transition, partition the coordinator
during activation, race cancellation against activation, and retry with a
changed manifest. Prove that at most one side accepts writes and compare
rows, indexes, constraints and sequence values after recovery. Benchmark
ordinary local and replicated writes with no active job, then measure
promotion downtime, bytes transferred, peak memory and disk space separately.
