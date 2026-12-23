# Nine-layer format consolidation architecture

[Formats](README.md) · [Documentation](../README.md) · [Format 0](../format.md)

How do VibeDB's existing binary formats collapse into 9 layers and 8 surviving
on-disk/wire magics? This document records the source-verified magic inventory
at revision `3c78c8d71`, states the storage and durability invariants each layer
must satisfy, and maps every existing tag to the single target magic that
absorbs it once callers migrate.

**Status: partial standalone landing (live storage-engine wiring pending).** At
`3c78c8d71`, standalone packages exist for `internal/delta` (`e59dd3de8`),
`internal/codec` (`c026ba78c`, `1680d4ced`, `ee6c03df5`), `internal/derive`
(`09ebc09c2`), `internal/index` learned-CDF directory (`2a0c9c91d`),
`internal/ledger` (`dc2a53365`), `internal/pipe` (`392804155`, `2478f3395`),
`internal/wire` (`b642e0d9b`), `internal/sim` (`8fd4f1693`), `internal/compose`
(`02510ef1a`), and `internal/exprjit` (`b0c5abdfb`), plus `query/composed_olap.go`
(`cf281edd2`). Target packages `internal/extent`, `internal/leaf`, and
`internal/plan` remain planned. None of the new target packages are wired into
the default storage engine path yet. All formats are unstable development
formats; once a layer replaces its predecessors in live default paths, the
absorbed magics and encoders are deleted with no backward compatibility shims.

## Target architecture (9 layers, 8 magics)

Every persistent byte and wire frame belongs to one of 8 self-describing,
Castagnoli-CRC32C-protected magics across 9 cohesive layers, plus one
cross-cutting deterministic simulation package.

| Layer | Target package | Status at `3c78c8d71` | Responsibility | Surviving magic(s) |
| --- | --- | --- | --- | --- |
| L0 Extent | `internal/extent` | Planned | Inline page/extent allocation, free-list tracking, tail relocation, checksummed framing, zero-`VACUUM` reclaim | **1. Extent frame** |
| L1 Delta | `internal/delta` | Merged (standalone, `e59dd3de8`; composed proof `02510ef1a`) | Append-only compressed write-ahead records (`VDR1`), group-commit batching, MVCC patch/undo logs, row/leaf delta chains | **2. Delta record** |
| L2 Leaf | `internal/leaf` | Planned | Sorted key/value leaves with inline buffered deltas, delete bitmaps, hot-update absorption, and zonemaps | **3. Leaf** |
| L3 Codec Tree | `internal/codec` | Merged (standalone, cond/shred/tree/hex: `c026ba78c`, `1680d4ced`, `ee6c03df5`) | Recursive typed columnar codecs (`CTR1`, `HXP1`, `CNCD`, `GSH1`, `FOR`, `ALP`, `FSST`, `BitWeaving/V`) and shared models (`CMDL`) | **4. Codec tree**, **5. Model epoch** |
| L4 Derived State | `internal/derive` | Merged (standalone, `09ebc09c2`; composed proof `02510ef1a`; `LCI1` in `internal/index` `2a0c9c91d`) | Secondary index locators (`DLOC`) and fold runs (`DRUN`), learned indexes (`LCI1`), filters, postings, vector graphs, stats, sketches | **6. Derived run** |
| L5 Ledger | `internal/ledger` | Merged (standalone, `dc2a53365`; composed proof `02510ef1a`) | Atomic root/checkpoint manifest, snapshot leases, instant schema evolution, MVCC watermarks, deamortized debt accounting | **7. Manifest** |
| L6 Pipeline | `internal/pipe` | Merged (standalone, `392804155`, `2478f3395`; `composed_olap.go` `cf281edd2`; `exprjit` `b0c5abdfb`) | Yannakakis semi-join reduction, WCB radix-hash join/agg (`radix_hash.go`), composed star HTAP, native expression JIT, bounded spill | *(none; spills reuse Extent frame or Wire frame)* |
| L7 Planner | `internal/plan` | Planned | Cost-based join ordering, filter/index pushdown, cardinality estimates, and distributed physical plan selection | *(none; persisted stats reuse Derived run)* |
| L8 Wire | `internal/wire` | Merged (standalone, `b642e0d9b`) | Unified columnar wire frame (`VWF1`), zero-alloc PG v3 edge transcoder, exchange shuffle, replication deltas, predicate transfer | **8. Wire frame** |
| Cross-cutting | `internal/sim` | Merged (standalone, `8fd4f1693`; composed proof `02510ef1a`) | Deterministic clock/I/O scheduler, torn-tail fault injection, and differential fuzz/oracle harness | *(none)* |

## Physics and trade-off invariants

Every layer replacement is gated by four explicit bounds rather than ad-hoc
microbenchmarks.

### Leaf-buffered delta write amplification

When a leaf buffers logical mutations of size $d$ that compress to $d_c$ on disk
and flushes to the base leaf once every $\beta$ buffered delta payloads, steady-state
write amplification satisfies:

$$WA \approx \frac{d_c}{d} \cdot \left(1 + \frac{1}{\beta}\right)$$

- $d$: uncompressed logical delta bytes accepted for the leaf.
- $d_c$: compressed delta bytes appended inline (`L1`/`L2`).
- $\beta$: ratio of accumulated delta bytes to base-leaf rewrite bytes before flush.

Raising $\beta$ reduces base-leaf rewrite amplification toward $d_c / d$ at the
cost of bounded read-merge work per point lookup or scan.

### Snapshot retention floor

While live snapshots or leases pin a fraction $f \in [0, 1]$ of a table of live
size $S$, no reclaim pass (`L0`/`L5`) may drop retained bytes below:

$$\text{Retained} \ge f \cdot S - \Delta_{\text{saved}}$$

where $\Delta_{\text{saved}} \ge 0$ is the net space saved by storing superseded
versions as compressed deltas rather than full-page copies. Any claim of
zero-`VACUUM` shrink is valid only after expired snapshots advance the MVCC
horizon watermark (`L5`) so $f$ drops.

### Deamortized ledger condition

To prevent foreground commit latency spikes from deferred compaction,
maintenance work runs under an explicit per-commit budget fraction $\tau$. Given
skew/rewrite amplification factor $g$ and debt generation rate $\rho$ (debt
bytes created per committed byte):

$$\tau \ge g \cdot \rho \implies \text{I/O}_{\text{commit}} \le (1 + \tau) \cdot w$$

where $w$ is the commit's logical write size. If a layer cannot bound debt
under $\tau$, it must backpressure admission deterministically instead of
spawning unbounded background work.

### Idle-debt `Maintain(budget)` contract

Every stateful layer (`L0`–`L5`) exposes a synchronous, deterministic
maintenance entry point:

```go
// Partial contract snippet (target packages do not exist yet).
type Maintainer interface {
    Maintain(budget int64) (spent int64, remainingDebt int64, err error)
}
```

- **No hidden goroutines:** library layers perform maintenance only when the
  caller invokes `Maintain(budget)` or inline during budgeted commits.
- **Fail-closed:** negative budgets return an error; a partial pass that hits
  `budget` leaves durable state valid and CRC32C-authenticated.
- **Deterministic under `internal/sim`:** identical operation sequences and
  budgets produce identical layouts and checksums.

## Current magic inventory and wiring status

Wiring status below is measured directly from non-test Go file cross-references
at revision `3c78c8d71`:

- **Wired (multi-file)**: referenced by multiple non-test production files across
  its caller path.
- **Single-consumer**: referenced by one external non-test file outside its
  defining file/package.
- **Standalone**: defined and tested in isolation with zero external non-test
  production callers yet.

### L0 Extent candidates

| Current magic | Defining file | Status at `3c78c8d71` | Notes |
| --- | --- | --- | --- |
| `SJPAGE00` | [`internal/storeio/page.go`](../../internal/storeio/page.go) | Wired | Format 0 page envelope |
| `SJINL000` | [`internal/storeio/inline_superblock.go`](../../internal/storeio/inline_superblock.go) | Wired | Format 0 inline superblock |
| `VER1` | [`store/durable/extent_reclaim.go`](../../store/durable/extent_reclaim.go) | Standalone | Inline extent allocator + CRC32C manifest |
| `VPR1` | [`internal/storeio/piggyback_repack.go`](../../internal/storeio/piggyback_repack.go) | Standalone | Piggyback inline repack metadata |
| `VSP1` (archive) | [`internal/storeio/image_archive.go`](../../internal/storeio/image_archive.go) | Wired | Format 0 split image archive; see [context disambiguation](#context-disambiguation) |

### L1 Delta candidates

| Current magic | Defining file | Status at `3c78c8d71` | Notes |
| --- | --- | --- | --- |
| `VJOURNAL` | [`internal/storeio/recovery_journal.go`](../../internal/storeio/recovery_journal.go) | Wired | Format 0 redo journal header |
| `VRED` | [`internal/storeio/recovery_journal.go`](../../internal/storeio/recovery_journal.go) | Wired | Format 0 redo record frame |
| `VJW1` | [`internal/storeio/vjw_common.go`](../../internal/storeio/vjw_common.go), [`internal/storeio/vjw1_journal_codec.go`](../../internal/storeio/vjw1_journal_codec.go) | Single-consumer | Front-coded LZ4 batch body inside `VRED` |
| `VJW2` | [`internal/storeio/vjw_common.go`](../../internal/storeio/vjw_common.go), [`internal/storeio/vjw2_binary_wal.go`](../../internal/storeio/vjw2_binary_wal.go) | Wired | Standalone binary WAL record frame |
| `VDW1` | [`store/durable/delta_compressed_wal.go`](../../store/durable/delta_compressed_wal.go) | Single-consumer | Delta-compressed WAL batch (used by `wal_batch_pipeline.go`) |
| `VGCB` | [`store/durable/sota_group_commit_batcher.go`](../../store/durable/sota_group_commit_batcher.go) | Standalone | Group-commit batch WAL envelope |
| `DML1` | [`internal/storeio/dml1_differential_mvcc.go`](../../internal/storeio/dml1_differential_mvcc.go) | Wired | Differential MVCC patch log |
| `TTD1` | [`store/durable/columnar_delta_log.go`](../../store/durable/columnar_delta_log.go) | Standalone | Columnar XOR time-travel / MVCC delta log |
| `SJMTRL00` | [`internal/storeio/materialization_journal.go`](../../internal/storeio/materialization_journal.go) | Wired | Materialization journal capsule |
| `VDR1` | [`internal/delta/record.go`](../../internal/delta/record.go) | Standalone | Unified single-write commit delta record (`e59dd3de8`) |

### L2 Leaf candidates

| Current magic | Defining file | Status at `3c78c8d71` | Notes |
| --- | --- | --- | --- |
| `VCS1` (leaf) | [`internal/storeio/compact_primary_stripe.go`](../../internal/storeio/compact_primary_stripe.go) | Wired | Compact primary leaf stripe; see [context disambiguation](#context-disambiguation) |
| `VCSB` | [`internal/storeio/columnar_primary_leaf.go`](../../internal/storeio/columnar_primary_leaf.go), [`internal/columnbatch/stripe_codec.go`](../../internal/columnbatch/stripe_codec.go) | Wired | Columnar primary leaf / stripe codec |
| `VPK1` | [`internal/storeio/vpk1_binary_leaf.go`](../../internal/storeio/vpk1_binary_leaf.go) | Wired | Binary relational columnar leaf |
| `VPT2` | [`internal/storeio/vpk2_vli2_table.go`](../../internal/storeio/vpk2_vli2_table.go) | Wired | Multi-leaf `VPK1` + `VLI2` table container |
| `VRS1` | [`internal/storeio/compact_primary_vrt1.go`](../../internal/storeio/compact_primary_vrt1.go) | Wired | Fixed-schema compact typed columnar stripe |
| `VRT1` | [`store/durable/store_file_typed_tuple.go`](../../store/durable/store_file_typed_tuple.go), [`internal/storeio/compact_primary_vrt1.go`](../../internal/storeio/compact_primary_vrt1.go) | Wired | Fixed-schema single-row typed tuple |
| `VBF1` | [`internal/storeio/buffered_delta_leaf.go`](../../internal/storeio/buffered_delta_leaf.go) | Standalone | B-epsilon-inspired leaf with inline delta buffer |
| `VDP1` | [`internal/storeio/dense_packed_leaf.go`](../../internal/storeio/dense_packed_leaf.go) | Standalone | Dense packed leaf with tail-swap arena |
| `VHA1` | [`internal/storeio/hot_update_absorber.go`](../../internal/storeio/hot_update_absorber.go) | Standalone | Hot-update in-leaf absorber checkpoint frame |
| `VCSW` | [`internal/storeio/column_swap_update.go`](../../internal/storeio/column_swap_update.go) | Single-consumer | Copy-on-write column-swap chunk (`query/bulk_dml_exec.go`) |
| `VDV1` | [`internal/storeio/delete_vector.go`](../../internal/storeio/delete_vector.go) | Standalone | 3-tier roaring leaf delete vector |
| `VXP1` | [`internal/storeio/primary_exact_pack.go`](../../internal/storeio/primary_exact_pack.go) | Wired | Primary exact leaf pack |
| `VJTL` | [`internal/storeio/index_term_leaf.go`](../../internal/storeio/index_term_leaf.go) | Wired | Exact-term index leaf |
| `VJDS` | [`internal/storeio/index_term_dense.go`](../../internal/storeio/index_term_dense.go) | Wired | Dense single-row exact-term leaf |

### L3 Codec Tree and Model Epoch candidates

| Current magic | Defining file | Status at `3c78c8d71` | Notes |
| --- | --- | --- | --- |
| `CSC1` | [`internal/storeio/cascade_codec.go`](../../internal/storeio/cascade_codec.go) | Wired | Recursive cascading column codec frame |
| `VPC2` (codec) | [`internal/storeio/cascade_frame_codec.go`](../../internal/storeio/cascade_frame_codec.go) | Wired | Per-column codec cascade frame; see [context disambiguation](#context-disambiguation) |
| `ALP1` | [`internal/storeio/alp_codec.go`](../../internal/storeio/alp_codec.go) | Wired | Adaptive lossless float64 / decimal block |
| `BWV1` | [`internal/storeio/bwv1_byteslice.go`](../../internal/storeio/bwv1_byteslice.go), [`internal/storeio/bitweaving.go`](../../internal/storeio/bitweaving.go) | Wired | ByteSlice bank or BitWeaving/V column; see [context disambiguation](#context-disambiguation) |
| `VS` | [`internal/storeio/structural_column.go`](../../internal/storeio/structural_column.go) | Wired | 2-byte structural string/FSST column header |
| `VJS1` | [`internal/storeio/jsonb_shredder.go`](../../internal/storeio/jsonb_shredder.go) | Single-consumer | Adaptive structural JSONB column shredder (`jsonb_shredder_codec.go`) |
| `VPTD` | [`internal/storeio/vpk1_binary_leaf.go`](../../internal/storeio/vpk1_binary_leaf.go) | Wired | Model epoch: table-shared FSST dictionary |
| `VTD1` | [`internal/storeio/table_dict.go`](../../internal/storeio/table_dict.go) | Wired | Model epoch: shared table template + FSST dictionary |
| `VFC1` | [`internal/storeio/table_dict.go`](../../internal/storeio/table_dict.go) | Wired | Canonical shared-`TableDict` FSST column |
| `VCD1` | [`internal/storeio/vcc1_correlation.go`](../../internal/storeio/vcc1_correlation.go) | Wired | Cross-column integer/timestamp delta block |
| `VFD1` | [`internal/storeio/vcc1_correlation.go`](../../internal/storeio/vcc1_correlation.go), [`internal/storeio/table_dict.go`](../../internal/storeio/table_dict.go) | Wired | FD dict fold or shared-`TableDict` FSST col; see [context disambiguation](#context-disambiguation) |
| `VCC2` | [`internal/storeio/vcc2_correlation_mst.go`](../../internal/storeio/vcc2_correlation_mst.go) | Wired | Model epoch: multi-column MST correlation frame |
| `TVC1` | [`store/durable/store_file_vcc1.go`](../../store/durable/store_file_vcc1.go) | Wired | Snapshot-pinned table `VCD1`/`VFD1` section |
| `VRA1` | [`internal/storeio/rans_column_codec.go`](../../internal/storeio/rans_column_codec.go) | Standalone | 8-way interleaved rANS column codec (`e876795ae`) |
| `CMDL` | [`internal/codec/cond_mdl.go`](../../internal/codec/cond_mdl.go) | Standalone | Model epoch: MDL Bayes-net conditional code model (`c026ba78c`) |
| `CNCD` | [`internal/codec/cond.go`](../../internal/codec/cond.go) | Standalone | Parent-conditioned dictionary-code column (`c026ba78c`) |
| `GSH1` | [`internal/codec/shred.go`](../../internal/codec/shred.go) | Standalone | Grammar-shredded string column frame (`1680d4ced`) |
| `CTR1` | [`internal/codec/tree.go`](../../internal/codec/tree.go) | Standalone | Unified MDL columnar tree codec frame (`ee6c03df5`) |
| `HXP1` | [`internal/codec/hex_pack.go`](../../internal/codec/hex_pack.go) | Standalone | 4-bit hex/UUID nibble-packed column frame (`ee6c03df5`) |
| `AFM1` | [`internal/codec/alp_markov.go`](../../internal/codec/alp_markov.go) | Standalone | Lossless ALP float64 and order-1 Markov VRA1 codec (`352ee241e`) |

### L4 Derived State candidates

| Current magic | Defining file | Status at `3c78c8d71` | Notes |
| --- | --- | --- | --- |
| `VLI2` | [`internal/storeio/vli2_pgm_index.go`](../../internal/storeio/vli2_pgm_index.go) | Wired | Multi-level PGM learned index |
| `RS01` | [`query/sota_radix_spline_index.go`](../../query/sota_radix_spline_index.go) | Standalone | Single-pass RadixSpline learned index |
| `VPKQ` | [`internal/storeio/prefix_quotient_index.go`](../../internal/storeio/prefix_quotient_index.go) | Standalone | Prefix-quotient sorted key index (embeds `VBM1` tombstones) |
| `VLD1` | [`internal/storeio/lazy_index_delete.go`](../../internal/storeio/lazy_index_delete.go) | Standalone | Lazy tombstone secondary index delete frame |
| `VBM1` | [`internal/bitmap/codec.go`](../../internal/bitmap/codec.go) | Wired | Canonical 64K Array/Bitmap/Run container |
| `VRP1` | [`internal/storeio/roaring_postings.go`](../../internal/storeio/roaring_postings.go) | Wired | Hybrid Roaring + Run + Elias-Fano postings |
| `BSI1` | [`internal/storeio/vrp1_bsi.go`](../../internal/storeio/vrp1_bsi.go) | Wired | Bit-sliced index over `VRP1` slices |
| `VBD1` | [`internal/storeio/vrp1_bsi_dict.go`](../../internal/storeio/vrp1_bsi_dict.go) | Wired | Order-preserving string dictionary `BSI1` |
| `TBI1` | [`store/durable/store_file_bsi.go`](../../store/durable/store_file_bsi.go) | Wired | Snapshot-pinned table `BSI1` section |
| `TDI1` | [`store/durable/store_file_bsi_dict.go`](../../store/durable/store_file_bsi_dict.go) | Wired | Snapshot-pinned table `VBD1` section |
| `VZM1` | [`internal/storeio/zonemap_table.go`](../../internal/storeio/zonemap_table.go) | Wired | Column-major extent zonemap table |
| `VZM2` | [`internal/storeio/vzm2_zorder_cluster.go`](../../internal/storeio/vzm2_zorder_cluster.go) | Single-consumer | 2D/3D Morton/Hilbert zone-map pruner (`hilbert_cluster.go`) |
| `HLC1` | [`internal/storeio/hilbert_cluster.go`](../../internal/storeio/hilbert_cluster.go) | Standalone | Hilbert 2D/3D leaf directory frame |
| `VSK1` | [`internal/storeio/vsk1_smart_skip_index.go`](../../internal/storeio/vsk1_smart_skip_index.go) | Single-consumer | Smart skip index with Binary-Fuse/XOR filters |
| `VRB1` | [`query/sota_ribbon_semijoin_filter.go`](../../query/sota_ribbon_semijoin_filter.go) | Standalone | 64-bit banded Ribbon semi-join filter |
| `SRF1` | [`internal/storeio/surf_filter.go`](../../internal/storeio/surf_filter.go) | Single-consumer | SuRF fast succinct trie range filter (`surf_query.go`) |
| `DRF1` | [`internal/storeio/rosetta_filter.go`](../../internal/storeio/rosetta_filter.go) | Single-consumer | Dyadic Rosetta range filter (`rosetta_query.go`) |
| `VCS1` (stats) | [`internal/storeio/vcs1_stats.go`](../../internal/storeio/vcs1_stats.go) | Wired | Table/column statistics block inside `VSB1` |
| `VDBSTAT1` | [`planner/analyze_wire.go`](../../planner/analyze_wire.go) | Wired | Persisted `ANALYZE` statistics blob |
| `SBF1` | [`query/sota_safebound_stats.go`](../../query/sota_safebound_stats.go) | Single-consumer | SafeBound join cardinality upper-bound stats |
| `HCS1` | [`query/sota_homomorphic_sketches.go`](../../query/sota_homomorphic_sketches.go) | Wired | Homomorphic sketch bundle |
| `HK1\x01` | [`query/heavy_keeper.go`](../../query/heavy_keeper.go) | Single-consumer | HeavyKeeper exponential-decay Top-K sketch |
| `VVR1` | [`internal/hnsw/vamana_rabitq_flat.go`](../../internal/hnsw/vamana_rabitq_flat.go) | Wired | Flat Vamana + RaBitQ-ex vector graph |
| `PGB1` | [`internal/pgfts/bm25_bp128.go`](../../internal/pgfts/bm25_bp128.go) | Wired | BP128 inverted BM25 full-text index |
| `BP1S` | [`store/durable/store_file_fts_bp128.go`](../../store/durable/store_file_fts_bp128.go) | Standalone | Snapshot-pinned durable `PGB1` sidecar |
| `VSP1` (spill) | [`query/sota_out_of_core_exec.go`](../../query/sota_out_of_core_exec.go) | Single-consumer | Out-of-core query spill block (`ooc_spill_pipeline.go`) |
| `VAC1` | [`query/algebraic_cube_index.go`](../../query/algebraic_cube_index.go) | Standalone | Algebraic prefix cube leaf summaries (`040ad9798`) |
| `DLOC` | [`internal/derive/locator.go`](../../internal/derive/locator.go) | Standalone | Derived bit-packed leaf locator permutation (`09ebc09c2`) |
| `DRUN` | [`internal/derive/run.go`](../../internal/derive/run.go) | Standalone | Derived append-at-fold secondary index run (`09ebc09c2`) |
| `LCI1` | [`internal/index/learned_cdf.go`](../../internal/index/learned_cdf.go) | Standalone | Learned-CDF monotone leaf directory (`2a0c9c91d`) |
| `HVQ1` | [`internal/hnsw/hybrid_cascade.go`](../../internal/hnsw/hybrid_cascade.go) | Standalone | Binary + 4-bit asymmetric filtered vector cascade (`083669049`) |
| `TRG1` | [`internal/index/trigram_roaring.go`](../../internal/index/trigram_roaring.go) | Standalone | Roaring trigram substring `LIKE` index (`bff337956`) |
| `HLL1` | [`query/streaming_sketches.go`](../../query/streaming_sketches.go) | Standalone | Streaming HyperLogLog++ 16K sketch (`af97549df`) |
| `DDS1` | [`query/streaming_sketches.go`](../../query/streaming_sketches.go) | Standalone | Streaming collapsing DDSketch quantile sketch (`af97549df`) |
| `IVH1` | [`internal/hnsw/ivf_hybrid.go`](../../internal/hnsw/ivf_hybrid.go) | Standalone | Voronoi IVF + 1-bit binary filtered ANN index (`e41b8fd10`) |

### L5 Ledger candidates

| Current magic | Defining file | Status at `3c78c8d71` | Notes |
| --- | --- | --- | --- |
| `SMF1` | [`store/durable/wal_vjw.go`](../../store/durable/wal_vjw.go) | Standalone | Columnar checkpoint manifest |
| `VSB1` | [`internal/storeio/vsb1_sidecar_bundle.go`](../../internal/storeio/vsb1_sidecar_bundle.go) | Wired | Snapshot-pinned sidecar bundle |
| `TVR1` | [`store/durable/store_file_vrs1_table.go`](../../store/durable/store_file_vrs1_table.go) | Standalone | Snapshot-pinned durable `VRS1` table envelope |
| `ISDM` | [`sql/driver/instant_schema_ddl.go`](../../sql/driver/instant_schema_ddl.go) | Standalone | Instant schema evolution DDL manifest |
| `VMH1` | [`internal/storeio/mvcc_horizon_gc.go`](../../internal/storeio/mvcc_horizon_gc.go) | Standalone | Per-table inline MVCC horizon / version-folding state |
| `SGMIGR00` | [`internal/storeio/generation_migration_manifest.go`](../../internal/storeio/generation_migration_manifest.go) | Wired | Format 0 generation migration manifest |
| `VTM1` / `VTCM` | [`internal/distributedtxn/manifest.go`](../../internal/distributedtxn/manifest.go) | Wired | Distributed transaction manifest frames |
| `VDBCAT\x00\x01` / `\x02` | *(see [Format 0](../format.md))* | Wired | Durable catalog root records |
| `VCDU` | [`store/durable/cow_branch_manifest.go`](../../store/durable/cow_branch_manifest.go) | Standalone | Copy-on-write branch and dedup manifest (`7a11da2bd`) |

### L8 Wire candidates

| Current magic | Defining file | Status at `3c78c8d71` | Notes |
| --- | --- | --- | --- |
| `CSB2` | [`internal/colwire/stream_frame_v2.go`](../../internal/colwire/stream_frame_v2.go) | Wired | Columnar streaming wire frame |
| `CSD1` / `CSW1` | [`internal/colwire/stream_dict.go`](../../internal/colwire/stream_dict.go), [`pgwire/csb2_direct.go`](../../pgwire/csb2_direct.go) | Wired | Streaming dictionary and direct wire frame |
| `XCB2` | [`internal/exchange/block_csb2.go`](../../internal/exchange/block_csb2.go) | Wired | Distributed shuffle exchange block |
| `DBLM1` | [`gateway/sota_distributed_predicate_transfer.go`](../../gateway/sota_distributed_predicate_transfer.go) | Wired | Distributed predicate-transfer Bloom filter |
| `VBPW` | [`pgwire/sota_vbp_wire.go`](../../pgwire/sota_vbp_wire.go) | Standalone | Vectorized `pgwire` binary frame |
| `VCR1` | [`internal/replication/compact_batch_codec.go`](../../internal/replication/compact_batch_codec.go) | Wired | Columnar Raft mutation batch envelope |
| `VDS1` | [`replication/sota_delta_snapshot_stream.go`](../../replication/sota_delta_snapshot_stream.go) | Single-consumer | Merkle leaf delta snapshot stream frame |
| `VDSQ` | [`replication/deterministic_sequencer.go`](../../replication/deterministic_sequencer.go) | Single-consumer | Deterministic cross-shard batch envelope |
| `PAR1` | [`internal/parquet/sota_parquet.go`](../../internal/parquet/sota_parquet.go) | Wired | External Parquet interchange (kept as import/export boundary) |
| `VWF1` | [`internal/wire/frame.go`](../../internal/wire/frame.go) | Standalone | Unified columnar wire frame (`b642e0d9b`) |
| *(reuses `VDR1`)* | [`replication/delta_catchup.go`](../../replication/delta_catchup.go) | Standalone | RF3 verbatim `VDR1` replication and Merkle catch-up (`a679224c0`) |

Note: subsystem-local journal/control magics (`VRL*`, `VRG*`, `VSC1`, `VMB1`,
`VT*`, `VIS1`, `VNS1`, `VRPL`, `VEL*`, `VEP*`, `VOR*`, `VPIT`, `tin*`,
`VDELTA01`, `VLXS0001`, `VREC0001`, `VGRAPH01`, `VDBTXSTG`) remain scoped to
their owning subsystem until Phase 2 consolidation evaluates merging them into
`L5`/`L8`.

## Context disambiguation

Five 4-byte ASCII tags collide across unrelated contexts at `3c78c8d71`. See
[master registry disambiguation](README.md#context-disambiguation) for full
header details: `BWV1`, `VCS1`, `VFD1`, `VPC2`, and `VSP1` (Format 0 split
archive in [`internal/storeio/image_archive.go`](../../internal/storeio/image_archive.go)
vs out-of-core query spill block in [`query/sota_out_of_core_exec.go`](../../query/sota_out_of_core_exec.go)).
Consolidating to 8 distinct magics eliminates every collision.

## Deprecation and collapse mapping

Each surviving magic absorbs the section tags listed below using an explicit
typed `sectionKind` / `recordKind` enum byte inside its header. Old magics are
deleted once live default paths switch over.

| Surviving magic | Target layer | Absorbs and deletes (once wired) |
| --- | --- | --- |
| **1. Extent frame** | `internal/extent` | `VER1`, `VPR1`, `VSP1` (archive & spill), `SJPAGE00` / `SJINL000` (after Format 0 cutover) |
| **2. Delta record** | `internal/delta` | `VJW1`, `VJW2`, `VDW1`, `VGCB`, `DML1`, `TTD1`, `VJOURNAL`/`VRED` (after Format 0 cutover) *(prototype: `VDR1`)* |
| **3. Leaf** | `internal/leaf` | `VPK1`, `VPT2`, `VRS1`, `VRT1`, `VBF1`, `VDP1`, `VHA1`, `VCSW`, `VDV1`, `VCS1` (leaf), `VCSB`, `VXP1`, `VJTL`, `VJDS` |
| **4. Codec tree** | `internal/codec` | `CSC1`, `VPC2` (codec), `ALP1`, `BWV1` (both layouts), `VS`, `VJS1`, `VRA1`, `VFC1`, `VCD1`, `VFD1` (both layouts) *(prototypes: `CNCD`, `GSH1`, `CTR1`, `HXP1`, `AFM1`)* |
| **5. Model epoch** | `internal/codec` | `VPTD`, `VTD1`, `VCC2`, `TVC1` *(prototype: `CMDL`)* |
| **6. Derived run** | `internal/derive` | `VLI2`, `RS01`, `VPKQ`, `VLD1`, `VBM1`, `VRP1`, `BSI1`, `VBD1`, `TBI1`, `TDI1`, `VZM1`, `VZM2`, `HLC1`, `VSK1`, `VRB1`, `SRF1`, `DRF1`, `VCS1` (stats), `VDBSTAT1`, `SBF1`, `HCS1`, `HK1\x01`, `VVR1`, `PGB1`, `BP1S`, `VAC1`, `LCI1`, `HVQ1`, `TRG1`, `HLL1`, `DDS1`, `IVH1` *(prototypes: `DLOC`, `DRUN`)* |
| **7. Manifest** | `internal/ledger` | `SMF1`, `VSB1`, `TVR1`, `ISDM`, `VMH1`, `VCDU`, `SGMIGR00` |
| **8. Wire frame** | `internal/wire` | `CSB2`, `CSD1`, `CSW1`, `XCB2`, `DBLM1`, `VBPW`, `VCR1`, `VDS1`, `VDSQ` *(prototype: `VWF1`)* |

External interchange exception: `PAR1` (`internal/parquet/sota_parquet.go`) stays
an import/export codec and does not count against the 8 internal magics.

## Migration order and verification gates

1. **Bottom-up layer landing:** `L0 Extent` → `L1 Delta` → `L2 Leaf` →
   `L3 Codec Tree` → `L4 Derived State` → `L5 Ledger` → `L6 Pipeline` →
   `L7 Planner` → `L8 Wire`, with `internal/sim` active from `L0`.
2. **One deletion PR per absorbed group:** delete the legacy magic encoder,
   decoder, and duplicate helpers in the same wave that switches the live
   default path.
3. **Mandatory gates for every surviving magic:**
   - Castagnoli CRC32C on header and frame/payload; fail closed on wrong magic,
     version, non-zero reserved bits, truncation, trailing bytes, or overflow.
   - Zero `unsafe` in `internal/extent`..`internal/wire` (enforced by
     `internal/unsafeaudit`).
   - `0 B/op, 0 allocs/op` warm on point decode, scan, and encode paths.
   - Zero hidden background goroutines; explicit `Maintain(budget)`.
   - Differential fuzzing + torn-tail crash simulation under `internal/sim`.
