# Reviewing unsafe Go code

[Contributor guide](CONTRIBUTING.md) · [Storage ownership](store/durable/OWNERSHIP.md)

Start with the lifetime of the bytes. A slice into a mapped file can
still exist after the file is unmapped. Keeping that slice reachable
will not keep the mapping open. If a caller needs the bytes after the
owner releases them, copy them while the owner is still live.

## Review contract

Trace a single value from acquisition to release. Check the error paths
as well as the successful return.

| At this point | What to verify |
| --- | --- |
| Before a typed load | Validate offset, length, alignment and capacity. Check the entire range before constructing the view. |
| While borrowing memory | Identify the owner that keeps the backing storage alive. Keep Go pointers out of pointer-free external storage. Never carry a Go pointer as a `uintptr` across a safe point. |
| On return or cleanup | Invalidate every borrowed view before releasing its backing storage. The owning API sets the boundary, which may be a callback, snapshot, session, table, mapping or I/O operation. |
| During testing | Compare optimized code with a portable implementation on the same inputs. Run the relevant race, checkptr, corruption and lifetime tests. |

When investigating memory growth, compare resident memory with Go's
`HeapAlloc`. Mapped pages and external allocations can increase RSS even
when the Go heap stays flat.

## Generated root-module inventory

The [audit](internal/unsafeaudit/audit.go) parses imports across all build
tags. It lists production Go files in the root module that import `unsafe`
directly. It skips tests, `testdata`, vendor, nested modules and Git
metadata. It does not evaluate dependencies, C code reached through cgo
or the safety of any listed operation.

After adding or removing a production `unsafe` import, regenerate the list.
Review the diff, then run the audit again without the update flag.

```sh
go test ./internal/unsafeaudit -run TestUnsafeFileListMatchesSource -update
go test ./internal/unsafeaudit
```

<details>
<summary>Files that import unsafe</summary>

<!-- unsafe-file-list:start -->
The root module contains 148 non-test Go files that import `unsafe`:

```text
autosplit/recorder.go
gateway/catalog.go
gateway/cluster_insert.go
gateway/executor.go
gateway/index_metadata.go
gateway/live_graph.go
gateway/live_graph_lanes.go
gateway/pgwire_write.go
gateway/replicated_request_ledger_stream_reader.go
gateway/replicated_table.go
graph/analysis.go
graph/distance.go
graph/shard_file.go
graph/targets_arm64.go
graph/traversal_stream.go
graph/workspace.go
internal/colbert/sealed_v2.go
internal/colwire/decode.go
internal/colwire/intvec.go
internal/distributedtxn/replicated_codec.go
internal/exchange/registry.go
internal/gatewayruntime/serve_request_wire.go
internal/hnsw/rabitq_fastscan_amd64.go
internal/hnsw/rabitq_fastscan_arm64.go
internal/hnsw/rabitq_simd_amd64.go
internal/hnsw/rabitq_simd_arm64.go
internal/hnsw/sealed_v2.go
internal/pgfts/bm25_bp128_amd64.go
internal/pgfts/bm25_bp128_arm64.go
internal/pginput/simd_scan_amd64.go
internal/pginput/simd_scan_arm64.go
internal/raftservice/owner.go
internal/raftstore/namespace_proof_darwin.go
internal/raftstore/namespace_proof_linux.go
internal/raftstore/preallocate_windows.go
internal/raftstore/ready_write_linux.go
internal/rafttransport/frame.go
internal/replicatedstate/apply_batch.go
internal/replicatedstate/codec_overlap.go
internal/replicatedstate/mutation_canonical.go
internal/replication/completion.go
internal/replication/types.go
internal/sparsevec/sealed_v2.go
internal/spill/anonymous_linux.go
internal/spill/mmap_unix.go
internal/spill/trim_darwin.go
internal/storeio/common_primary_leaf.go
internal/storeio/common_primary_unified_scalar_capacity.go
internal/storeio/compact_primary_integer_groups.go
internal/storeio/compact_primary_merge.go
internal/storeio/compact_primary_stripe.go
internal/storeio/generation_leases.go
internal/storeio/global_tablet_catalog.go
internal/storeio/index_term_leaf.go
internal/storeio/index_term_leaf_bp128_amd64.go
internal/storeio/index_term_leaf_bp128_arm64.go
internal/storeio/page_cache_directory.go
internal/storeio/page_cache_inplace.go
internal/storeio/page_checksum_simd_amd64.go
internal/storeio/page_checksum_simd_arm64.go
internal/storeio/path_unix.go
internal/storeio/primary_graph.go
internal/storeio/read_epochs.go
internal/storeio/recovery_journal.go
internal/storeio/resident_primary_router.go
internal/storeio/resident_primary_router_index.go
internal/storeio/resident_primary_router_tree.go
internal/storeio/retired_interval_index.go
internal/storeio/ring_linux.go
internal/storeio/sealed_mmap.go
internal/storeio/sealed_mmap_windows.go
internal/storeio/unified_canonical_form.go
internal/tin/fold_wide.go
internal/txnclock/history.go
internal/vgraph/layout.go
internal/vgraph/mmap_windows.go
internal/wasmext/pool.go
pgwire/extended.go
pgwire/pgerror.go
planner/memo.go
planner/optimizer.go
planner/statistics.go
planner/statistics_groups.go
query/aggregate_pages.go
query/aggregate_runs.go
query/apply_cache.go
query/apply_kernel.go
query/compiler.go
query/correlated_mark_runtime.go
query/correlation_slots.go
query/exec.go
query/exec_read_reuse.go
query/file_candidates.go
query/file_group_index.go
query/file_projection.go
query/group_scratch.go
query/heap_work_budget.go
query/join_file.go
query/join_inlj.go
query/join_pair_budget.go
query/join_pairs.go
query/lateral_statement.go
query/mutation_join.go
query/portal_disk_unix.go
query/recursive_fixpoint_storage.go
query/relation_execute.go
query/relation_join.go
query/relation_runtime.go
query/relation_spool.go
query/result.go
query/result_budget.go
query/set_kernel.go
query/set_tree.go
query/source_filter.go
query/sql_scalar_statement.go
query/sqlstmt_read_reuse.go
query/table_batch.go
query/window_kernel.go
query/wire_cells.go
sql/driver/insert_select_exec.go
sql/driver/replicated_point_read_session.go
sql/driver/replicated_read_executor.go
sql/driver/tx_spill_trim_darwin.go
sql/driver/tx_spill_unix.go
sql/driver/write.go
sql/parser_read_reuse.go
sql/print.go
store/durable/store_file_free_scratch.go
store/durable/store_file_hole_punch_darwin.go
store/durable/store_file_index_bound.go
store/durable/store_file_journal_group.go
store/durable/store_file_operations.go
store/durable/store_file_primary_batch_tail.go
store/durable/store_file_primary_concurrent.go
store/durable/store_file_primary_fold_parallel.go
store/durable/store_file_primary_rcu.go
store/durable/store_file_primary_tail_checkpoint.go
store/durable/store_file_primary_unified_overlay.go
store/durable/store_file_resources.go
store/durable/store_file_tin_ref.go
store/segment.go
store/store_document_template.go
store/store_document_template_read.go
store/store_index_packed.go
store/store_mapped_docs.go
store/store_mapped_keys.go
store/store_mapped_persist.go
store/store_owned_documents.go
```
<!-- unsafe-file-list:end -->

</details>

## Source map

- [Inventory checks](internal/unsafeaudit/) compare the list with parsed imports.
- [Storage memory](internal/storemem/) and [storage I/O](internal/storeio/) manage backing storage.
- [Mapped keys](store/store_mapped_keys.go), [mapped documents](store/store_mapped_docs.go)
  and [owned documents](store/store_owned_documents.go) show how the store handles different lifetimes.
