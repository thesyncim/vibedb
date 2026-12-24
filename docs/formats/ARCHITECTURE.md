# Nine-layer format consolidation architecture

[Formats](README.md) · [Documentation](../README.md) · [Format 0](../format.md)

How do VibeDB's existing binary formats collapse into 9 layers and 8 surviving
on-disk/wire magics? This document records the source-verified magic inventory
at revision `98c64c427`, states the storage and durability invariants each layer
must satisfy, and maps every existing tag to the single target magic that
absorbs it once callers migrate.

**Status: 8 of 9 target layer packages landed and all 4 store layers
Unified / Wired (Trains 156–168, `#1727–#1793`); `internal/plan` remains
planned (`DPhyp` lives in `query/hypergraph_cbo.go`).** At `98c64c427`, target
packages exist for `internal/extent` (`CPC1`, `SLM1`/`SLA1`), `internal/delta`
(`VDR1`, `CWL1`, `WEL1`, `MVB1`, `NVMeGroupCommitWAL`), `internal/leaf` (`MBS1`,
`IPM1`), `internal/codec` (`CMDL`, `CNCD`, `GSH1`, `CTR1`, `HXP1`, `AFM1`,
`FRL1`, `XCR1`), `internal/derive` (`DLOC`, `DRUN`), `internal/index` (`LCI1`,
`TRG1`, `EF01`, `GCR1`, `BFF1`, `VART`), `internal/ledger`, `internal/pipe`
(`reduce`, `radix_hash`, `CoExec64Q`, `packed_swar_exec`), `internal/wire`
(`VWF1`, `VWS1`), `internal/sim`, `internal/compose` (`UltraEngine`),
`internal/bytemap`, and `internal/exprjit` (6-PR stack across all 12 Go archs,
see [`docs/design/exprjit.md`](../design/exprjit.md)). All four store layers
are **Unified / Wired**: In-Memory (`#1760`, `#1793`), Local Durable (`#1759`),
Remote Wire (`#1758`, `#1776`, `#1792`), and Distributed Cluster (`#1757`).
- `internal/crc32c` (single shared Castagnoli `Table`, `Checksum`, `Update`), `internal/fastconv` (`DigitPairs`, `Append{Int,Uint}64`, `ParseFloat64Fast`, `FastDaysFromCivil`, `SWARMatchByte`), `internal/codec` `UCT1` (`unified_table_codec.go`, racing `CTR1`, `XCR1`, and `Raw`), and `VCC2` extended MDL tags `20..28` (`internal/storeio/vcc2_correlation_mst.go`, `#1807`: `7.42x` all-4 / `12.65x` 3-compressible on `bench/honestscale`).
- Superseded files deleted in `#1804` (`VER1` `extent_reclaim.go`, `VPR1` `piggyback_repack.go`, `TTD1` `columnar_delta_log.go`, `VGCB` `group_commit_batcher.go`, `VDW1` `delta_compressed_wal.go`, `VBF1` `buffered_delta_leaf.go`, `VDP1` `dense_packed_leaf.go`, `VJS1` `jsonb_shredder*.go`, `olc_frame.go`, `adaptive_bitmatrix.go`, `vcs1_footer_merge.go`, `epoch_occ.go`, `wal_batch_pipeline.go`) and `#1806` (`vec_batch_exec.go`, `free_join.go`, `ooc_spill_pipeline.go`, `pgfts_eval_bp128.go`, `vrs1_export_fast.go`, `instant_schema_ddl.go`).
- Dead prototypes `hilbert_cluster`, `rosetta_filter`/`rosetta_query`,
`surf_filter`/`surf_query`, `sota_jsonb_gin_exec`, `sota_keyset_cursor_batch_in`,
`sota_radix_spline_index`, `sota_ribbon_semijoin_filter`, `sota_vcc2_cbo_bridge`,
and `sota_wcoj_leapfrog` are deleted (`#1789`, `#1791`); `pgwire/sota_vtr1_fragment_emitter.go`
and `pgwire/csb2_durable_stream.go` are queued for removal in cleanup PR `31ee6a19f`.

## Target architecture (9 layers, 8 magics)

Every persistent byte and wire frame belongs to one of 8 self-describing,
Castagnoli-CRC32C-protected magics across 9 cohesive layers, plus cross-cutting
deterministic simulation and pointer-free container packages.

| Layer | Target package | Status at `98c64c427` | Responsibility | Surviving magic(s) |
| --- | --- | --- | --- | --- |
| L0 Extent | `internal/extent` | Merged (`CPC1` `#1755`, `SLM1`/`SLA1` `#1779`) | Inline page/extent allocation, slotted micro-extent store (`SLM1`/`SLA1`), two-tier compressed resident cache (S3-FIFO + W-TinyLFU, LZ4/`VRA1`), zero-`VACUUM` reclaim | **1. Extent frame** |
| L1 Delta | `internal/delta` | Merged (`VDR1`, `CWL1`, `WEL1`, `MVB1`, `NVMeGroupCommitWAL` `#1780`) | Append-only compressed WAL, 512 B sector-aligned group commit (`WEL1`+`CWL1`), XOR delta buffer, sparse MVCC visibility bitsets | **2. Delta record** |
| L2 Leaf | `internal/leaf` | Merged (`MBS1` `#1750`, `IPM1` `#1753`) | 64-row micro-block direct-addressable leaves, in-place packed-column GF(2) CRC32C patching, delete bitmaps, zonemaps | **3. Leaf** |
| L3 Codec Tree | `internal/codec` | Merged (`CTR1`, `HXP1`, `CNCD`, `GSH1`, `AFM1`, `FRL1`, `XCR1` `#1777`) | Recursive typed columnar codecs, formula synthesis (`FRL1`), FD-quotient + conditional rANS (`XCR1`), `VPC2` upgrades, shared models (`CMDL`) | **4. Codec tree**, **5. Model epoch** |
| L4 Derived State | `internal/derive`, `internal/index` | Merged (`LCI1` wired, `TRG1`, `EF01`, `GCR1`, `BFF1`, `VART` `#1775`) | Secondary locators (`DLOC`), fold runs (`DRUN`), learned-CDF (`LCI1`), SWAR ART (`VART`), Elias-Fano (`EF01`), CSR graphs (`GCR1`), Binary Fuse (`BFF1`), postings, vector graphs, stats, sketches | **6. Derived run** |
| L5 Ledger | `internal/ledger` | Merged (standalone, `dc2a53365`; `UltraEngine` `#1778`) | Atomic root/checkpoint manifest, snapshot leases, instant schema evolution, MVCC watermarks, deamortized debt accounting | **7. Manifest** |
| L6 Pipeline | `internal/pipe`, `internal/exprjit` | Unified / Wired (`#1760`, `#1765`, `#1770`-`#1790`, `#1793`) | Yannakakis reduction, WCB radix-hash, `CoExec64Q`, packed SWAR predicates/Top-K, compressed-domain RLE/dict/FOR, W^X JIT across all 12 Go archs ([`exprjit.md`](../design/exprjit.md)) | *(none; spills reuse Extent frame or Wire frame)* |
| L7 Planner | `internal/plan` *(planned)* / `query/hypergraph_cbo.go` | Partial (`DPhyp` `#1781` wired in-memory `#1793`) | Zero-alloc `DPhyp` hypergraph CBO with FD/SafeBound guard, filter/index pushdown, distributed physical plan selection | *(none; persisted stats reuse Derived run)* |
| L8 Wire | `internal/wire` | Unified / Wired (`VWF1`, `VWS1` `#1776`, `VectoredRowBatch` `#1783`, `#1792`) | Unified columnar wire frame (`VWF1`), stateful cross-batch dict stream (`VWS1`), zero-alloc PG v3 `DataRow` batch encoder, exchange shuffle, replication deltas | **8. Wire frame** |
| Cross-cutting | `internal/sim`, `internal/bytemap`, `internal/compose` | Merged / Wired (`bytemap` `#1763`/`#1767`/`#1769`/`#1784`; `UltraEngine` `#1778`) | Deterministic clock/I/O fault injection; pointer-free 8-way SWAR `Table`/`Set`/`OrderedSlab`; integrated zero-bloat `UltraEngine` spine | *(none)* |

### Four-layer unification status (`98c64c427`)

| Store layer | Status | Key entry points |
| --- | --- | --- |
| **In-Memory** | **Unified / Wired** | `sql/driver/memory_fast_exec.go`, `sql/driver/memory_column_sql.go` (`#1760`, `#1793`: SIMD/JIT, compressed-domain, `DPhyp`, index, MVCC, codec) |
| **Local Durable** | **Unified / Wired** | `sql/driver/local_accelerated_table.go` (`#1759`: `LocalAcceleratedTable`), `internal/compose/ultra_engine.go` (`#1778`) |
| **Remote Wire** | **Unified / Wired** | `shardservice/columnar_wire_transport.go`, `pgwire/remote_stream_codec.go`, `pgwire/vectored_row_batch.go` (`#1758`, `#1776`, `#1783`, `#1792`: `VWF1`, stateful `VWS1`, `VectoredRowBatch`, `XCR1`/`FRL1`, `exprjit`, `BFF1`/`VART`) |
| **Distributed Cluster** | **Unified / Wired** | `gateway/distributed_unified_exec.go` (`#1757`: unified 8-shard execution plane) |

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
at revision `98c64c427`:

- **Wired (multi-file)**: referenced by multiple non-test production files across
  its caller path.
- **Single-consumer**: referenced by one external non-test file outside its
  defining file/package.
- **Standalone**: defined and tested in isolation with zero external non-test
  production callers yet.

### L0 Extent candidates

| Current magic | Defining file | Status at `0f0953eab` | Notes |
| --- | --- | --- | --- |
| `SJPAGE00` | [`internal/storeio/page.go`](../../internal/storeio/page.go) | Wired | Format 0 page envelope |
| `SJINL000` | [`internal/storeio/inline_superblock.go`](../../internal/storeio/inline_superblock.go) | Wired | Format 0 inline superblock |
| `VER1` | `store/durable/extent_reclaim.go` *(deleted in `#1804`)* | Deleted | Inline extent allocator + CRC32C manifest |
| `VPR1` | `internal/storeio/piggyback_repack.go` *(deleted in `#1804`)* | Deleted | Piggyback inline repack metadata |
| `VSP1` (archive) | [`internal/storeio/image_archive.go`](../../internal/storeio/image_archive.go) | Wired | Format 0 split image archive; see [context disambiguation](#context-disambiguation) |
| `CPC1` | [`internal/extent/compressed_cache.go`](../../internal/extent/compressed_cache.go) | Wired (`UltraEngine`) | Two-tier compressed resident cache policy domain (S3-FIFO + W-TinyLFU, LZ4/`VRA1`, `#1755`, `#1778`) |
| `SLM1` / `SLA1` | [`internal/extent/slm_store.go`](../../internal/extent/slm_store.go) | Standalone | Slotted micro-extent store (`IPM1`, `BFF1`, `LCI1`, `CTR1`) and `CTR1`-compressed archive snapshot (`#1779`) |

### L1 Delta candidates

| Current magic | Defining file | Status at `0f0953eab` | Notes |
| --- | --- | --- | --- |
| `VJOURNAL` | [`internal/storeio/recovery_journal.go`](../../internal/storeio/recovery_journal.go) | Wired | Format 0 redo journal header |
| `VRED` | [`internal/storeio/recovery_journal.go`](../../internal/storeio/recovery_journal.go) | Wired | Format 0 redo record frame |
| `VJW1` | [`internal/storeio/vjw_common.go`](../../internal/storeio/vjw_common.go), [`internal/storeio/vjw1_journal_codec.go`](../../internal/storeio/vjw1_journal_codec.go) | Single-consumer | Front-coded LZ4 batch body inside `VRED` |
| `VJW2` | [`internal/storeio/vjw_common.go`](../../internal/storeio/vjw_common.go), [`internal/storeio/vjw2_binary_wal.go`](../../internal/storeio/vjw2_binary_wal.go) | Wired | Standalone binary WAL record frame |
| `VDW1` | `store/durable/delta_compressed_wal.go` *(deleted in `#1804`)* | Deleted | Delta-compressed WAL batch |
| `VGCB` | `store/durable/group_commit_batcher.go` *(deleted in `#1804`)* | Deleted | Group-commit batch WAL envelope |
| `DML1` | [`internal/storeio/dml1_differential_mvcc.go`](../../internal/storeio/dml1_differential_mvcc.go) | Wired | Differential MVCC patch log |
| `TTD1` | `store/durable/columnar_delta_log.go` *(deleted in `#1804`)* | Deleted | Columnar XOR time-travel / MVCC delta log |
| `SJMTRL00` | [`internal/storeio/materialization_journal.go`](../../internal/storeio/materialization_journal.go) | Wired | Materialization journal capsule |
| `VDR1` | [`internal/delta/record.go`](../../internal/delta/record.go) | Standalone | Unified single-write commit delta record (`e59dd3de8`) |
| `CWL1` | [`internal/delta/columnar_wal.go`](../../internal/delta/columnar_wal.go) | Standalone | Column-transposed differential WAL frame (`#1751`) |
| `WEL1` | [`internal/delta/write_elision.go`](../../internal/delta/write_elision.go) | Standalone | Write-elision, hot-key coalescing, minimal-column XOR delta frame (`#1752`) |
| `MVB1` | [`internal/delta/mvcc_bitset.go`](../../internal/delta/mvcc_bitset.go) | Standalone | Sparse visibility-delta zero-header MVCC bitset frame (`#1754`) |

### L2 Leaf candidates

| Current magic | Defining file | Status at `0f0953eab` | Notes |
| --- | --- | --- | --- |
| `VCS1` (leaf) | [`internal/storeio/compact_primary_stripe.go`](../../internal/storeio/compact_primary_stripe.go) | Wired | Compact primary leaf stripe; see [context disambiguation](#context-disambiguation) |
| `VCSB` | [`internal/storeio/columnar_primary_leaf.go`](../../internal/storeio/columnar_primary_leaf.go), [`internal/columnbatch/stripe_codec.go`](../../internal/columnbatch/stripe_codec.go) | Wired | Columnar primary leaf / stripe codec |
| `VPK1` | [`internal/storeio/vpk1_binary_leaf.go`](../../internal/storeio/vpk1_binary_leaf.go) | Wired | Binary relational columnar leaf |
| `VPT2` | [`internal/storeio/vpk2_vli2_table.go`](../../internal/storeio/vpk2_vli2_table.go) | Wired | Multi-leaf `VPK1` + `VLI2` table container |
| `VRS1` | [`internal/storeio/compact_primary_vrt1.go`](../../internal/storeio/compact_primary_vrt1.go) | Wired | Fixed-schema compact typed columnar stripe |
| `VRT1` | [`store/durable/store_file_typed_tuple.go`](../../store/durable/store_file_typed_tuple.go), [`internal/storeio/compact_primary_vrt1.go`](../../internal/storeio/compact_primary_vrt1.go) | Wired | Fixed-schema single-row typed tuple |
| `VBF1` | `internal/storeio/buffered_delta_leaf.go` *(deleted in `#1804`)* | Deleted | B-epsilon-inspired leaf with inline delta buffer |
| `VDP1` | `internal/storeio/dense_packed_leaf.go` *(deleted in `#1804`)* | Deleted | Dense packed leaf with tail-swap arena |
| `VHA1` | [`internal/storeio/hot_update_absorber.go`](../../internal/storeio/hot_update_absorber.go) | Standalone | Hot-update in-leaf absorber checkpoint frame |
| `VCSW` | [`internal/storeio/column_swap_update.go`](../../internal/storeio/column_swap_update.go) | Single-consumer | Copy-on-write column-swap chunk (`query/bulk_dml_exec.go`) |
| `VDV1` | [`internal/storeio/delete_vector.go`](../../internal/storeio/delete_vector.go) | Standalone | 3-tier roaring leaf delete vector |
| `VXP1` | [`internal/storeio/primary_exact_pack.go`](../../internal/storeio/primary_exact_pack.go) | Wired | Primary exact leaf pack |
| `VJTL` | [`internal/storeio/index_term_leaf.go`](../../internal/storeio/index_term_leaf.go) | Wired | Exact-term index leaf |
| `VJDS` | [`internal/storeio/index_term_dense.go`](../../internal/storeio/index_term_dense.go) | Wired | Dense single-row exact-term leaf |
| `MBS1` | [`internal/leaf/microblock.go`](../../internal/leaf/microblock.go) | Standalone | 64-row micro-block direct-addressable columnar store (`#1750`) |
| `IPM1` | [`internal/leaf/inplace_crc_patch.go`](../../internal/leaf/inplace_crc_patch.go) | Standalone | Zero-bloat in-place packed-column GF(2) CRC32C leaf (`#1753`) |

### L3 Codec Tree and Model Epoch candidates

| Current magic | Defining file | Status at `0f0953eab` | Notes |
| --- | --- | --- | --- |
| `CSC1` | [`internal/storeio/cascade_codec.go`](../../internal/storeio/cascade_codec.go) | Wired | Recursive cascading column codec frame |
| `VPC2` (codec) | [`internal/storeio/cascade_frame_codec.go`](../../internal/storeio/cascade_frame_codec.go) | Wired | Per-column codec cascade frame (`VRA1` wrap, `FixedRaw`/`FixedHex`, `ALP`, `#1728`); see [context disambiguation](#context-disambiguation) |
| `ALP1` | [`internal/storeio/alp_codec.go`](../../internal/storeio/alp_codec.go) | Wired | Adaptive lossless float64 / decimal block |
| `BWV1` | [`internal/storeio/bwv1_byteslice.go`](../../internal/storeio/bwv1_byteslice.go), [`internal/storeio/bitweaving.go`](../../internal/storeio/bitweaving.go) | Wired | ByteSlice bank or BitWeaving/V column; see [context disambiguation](#context-disambiguation) |
| `VS` | [`internal/storeio/structural_column.go`](../../internal/storeio/structural_column.go) | Wired | 2-byte structural string/FSST column header |
| `VJS1` | `internal/storeio/jsonb_shredder.go` *(deleted in `#1804`)* | Deleted | Adaptive structural JSONB column shredder |
| `VPTD` | [`internal/storeio/vpk1_binary_leaf.go`](../../internal/storeio/vpk1_binary_leaf.go) | Wired | Model epoch: table-shared FSST dictionary |
| `VTD1` | [`internal/storeio/table_dict.go`](../../internal/storeio/table_dict.go) | Wired | Model epoch: shared table template + FSST dictionary |
| `VFC1` | [`internal/storeio/table_dict.go`](../../internal/storeio/table_dict.go) | Wired | Canonical shared-`TableDict` FSST column |
| `VCD1` | [`internal/storeio/vcc1_correlation.go`](../../internal/storeio/vcc1_correlation.go) | Wired | Cross-column integer/timestamp delta block |
| `VFD1` | [`internal/storeio/vcc1_correlation.go`](../../internal/storeio/vcc1_correlation.go), [`internal/storeio/table_dict.go`](../../internal/storeio/table_dict.go) | Wired | FD dict fold or shared-`TableDict` FSST col; see [context disambiguation](#context-disambiguation) |
| `VCC2` | [`internal/storeio/vcc2_correlation_mst.go`](../../internal/storeio/vcc2_correlation_mst.go) | Wired | Model epoch: multi-column MST correlation frame (extended tags `20..28`, `#1807`) |
| `TVC1` | [`store/durable/store_file_vcc1.go`](../../store/durable/store_file_vcc1.go) | Wired | Snapshot-pinned table `VCD1`/`VFD1` section |
| `VRA1` | [`internal/storeio/rans_column_codec.go`](../../internal/storeio/rans_column_codec.go) | Wired (multi-file) | 8-way interleaved rANS column codec (used by `VPC2`, `codec`, `delta`, `extent`, `wire`) |
| `CMDL` | [`internal/codec/cond_mdl.go`](../../internal/codec/cond_mdl.go) | Standalone | Model epoch: MDL Bayes-net conditional code model (`c026ba78c`) |
| `CNCD` | [`internal/codec/cond.go`](../../internal/codec/cond.go) | Standalone | Parent-conditioned dictionary-code column (`c026ba78c`) |
| `GSH1` | [`internal/codec/shred.go`](../../internal/codec/shred.go) | Standalone | Grammar-shredded string column frame (`1680d4ced`) |
| `CTR1` | [`internal/codec/tree.go`](../../internal/codec/tree.go) | Standalone | Unified MDL columnar tree codec frame (`ee6c03df5`, wraps `AFM1` `#1724`) |
| `HXP1` | [`internal/codec/hex_pack.go`](../../internal/codec/hex_pack.go) | Standalone | 4-bit hex/UUID nibble-packed column frame (`ee6c03df5`) |
| `AFM1` | [`internal/codec/alp_markov.go`](../../internal/codec/alp_markov.go) | Single-consumer | Lossless ALP float64 and order-1 Markov VRA1 codec (wired into `CTR1`, `#1724`) |
| `FRL1` | [`internal/codec/formula_synth.go`](../../internal/codec/formula_synth.go) | Wired (multi-file) | Cross-column formula synthesis codec frame (`#1735`, `UltraEngine` `#1778`, remote wire `#1792`) |
| `XCR1` | [`internal/codec/fd_quotient_xcr1.go`](../../internal/codec/fd_quotient_xcr1.go) | Wired (multi-file) | FD-quotient and conditional `VRA1` rANS columnar codec (`#1777`, remote wire `#1792`) |
| `UCT1` | [`internal/codec/unified_table_codec.go`](../../internal/codec/unified_table_codec.go) | Standalone | Unified MDL-racing columnar table codec container (`CTR1`, `XCR1`, `Raw`, `#1807`) |

### L4 Derived State candidates

| Current magic | Defining file | Status at `0f0953eab` | Notes |
| --- | --- | --- | --- |
| `VLI2` | [`internal/storeio/vli2_pgm_index.go`](../../internal/storeio/vli2_pgm_index.go) | Wired | Multi-level PGM learned index |
| `VPKQ` | [`internal/storeio/prefix_quotient_index.go`](../../internal/storeio/prefix_quotient_index.go) | Standalone | Prefix-quotient sorted key index (embeds `VBM1` tombstones) |
| `VLD1` | [`internal/storeio/lazy_index_delete.go`](../../internal/storeio/lazy_index_delete.go) | Standalone | Lazy tombstone secondary index delete frame |
| `VBM1` | [`internal/bitmap/codec.go`](../../internal/bitmap/codec.go) | Wired | Canonical 64K Array/Bitmap/Run container |
| `VRP1` | [`internal/storeio/roaring_postings.go`](../../internal/storeio/roaring_postings.go) | Wired | Hybrid Roaring + Run + Elias-Fano postings |
| `BSI1` | [`internal/storeio/vrp1_bsi.go`](../../internal/storeio/vrp1_bsi.go) | Wired | Bit-sliced index over `VRP1` slices |
| `VBD1` | [`internal/storeio/vrp1_bsi_dict.go`](../../internal/storeio/vrp1_bsi_dict.go) | Wired | Order-preserving string dictionary `BSI1` |
| `TBI1` | [`store/durable/store_file_bsi.go`](../../store/durable/store_file_bsi.go) | Wired | Snapshot-pinned table `BSI1` section |
| `TDI1` | [`store/durable/store_file_bsi_dict.go`](../../store/durable/store_file_bsi_dict.go) | Wired | Snapshot-pinned table `VBD1` section |
| `VZM1` | [`internal/storeio/zonemap_table.go`](../../internal/storeio/zonemap_table.go) | Wired | Column-major extent zonemap table |
| `VZM2` | [`internal/storeio/vzm2_zorder_cluster.go`](../../internal/storeio/vzm2_zorder_cluster.go) | Standalone | 2D/3D Morton/Hilbert zone-map pruner (`hilbert_cluster.go` deleted in `#1791`) |
| `VSK1` | [`internal/storeio/vsk1_smart_skip_index.go`](../../internal/storeio/vsk1_smart_skip_index.go) | Single-consumer | Smart skip index with Binary-Fuse/XOR filters |
| `VCS1` (stats) | [`internal/storeio/vcs1_stats.go`](../../internal/storeio/vcs1_stats.go) | Wired | Table/column statistics block inside `VSB1` |
| `VDBSTAT1` | [`planner/analyze_wire.go`](../../planner/analyze_wire.go) | Wired | Persisted `ANALYZE` statistics blob |
| `SBF1` | [`query/safebound_stats.go`](../../query/safebound_stats.go) | Single-consumer | SafeBound join cardinality upper-bound stats |
| `HCS1` | [`query/homomorphic_sketches.go`](../../query/homomorphic_sketches.go) | Wired | Homomorphic sketch bundle |
| `HK1\x01` | [`query/heavy_keeper.go`](../../query/heavy_keeper.go) | Single-consumer | HeavyKeeper exponential-decay Top-K sketch |
| `VVR1` | [`internal/hnsw/vamana_rabitq_flat.go`](../../internal/hnsw/vamana_rabitq_flat.go) | Wired | Flat Vamana + RaBitQ-ex vector graph |
| `PGB1` | [`internal/pgfts/bm25_bp128.go`](../../internal/pgfts/bm25_bp128.go) | Wired | BP128 inverted BM25 full-text index |
| `BP1S` | [`store/durable/store_file_fts_bp128.go`](../../store/durable/store_file_fts_bp128.go) | Standalone | Snapshot-pinned durable `PGB1` sidecar |
| `VSP1` (spill) | [`query/out_of_core_exec.go`](../../query/out_of_core_exec.go) | Single-consumer | Out-of-core query spill block (`ooc_spill_pipeline.go` deleted in `#1806`) |
| `VAC1` | [`query/algebraic_cube_index.go`](../../query/algebraic_cube_index.go) | Standalone | Algebraic prefix cube leaf summaries (`040ad9798`) |
| `DLOC` | [`internal/derive/locator.go`](../../internal/derive/locator.go) | Standalone | Derived bit-packed leaf locator permutation (`09ebc09c2`) |
| `DRUN` | [`internal/derive/run.go`](../../internal/derive/run.go) | Standalone | Derived append-at-fold secondary index run (`09ebc09c2`) |
| `LCI1` | [`internal/index/learned_cdf.go`](../../internal/index/learned_cdf.go) | Single-consumer | Learned-CDF monotone leaf directory (lazy snapshot routing `#1732`, `ResidentPrimaryRankView` `#1743`) |
| `HVQ1` | [`internal/hnsw/hybrid_cascade.go`](../../internal/hnsw/hybrid_cascade.go) | Standalone | Binary + 4-bit asymmetric filtered vector cascade (`083669049`) |
| `TRG1` | [`internal/index/trigram_roaring.go`](../../internal/index/trigram_roaring.go) | Standalone | Roaring trigram substring `LIKE` index (`bff337956`) |
| `HLL1` | [`query/streaming_sketches.go`](../../query/streaming_sketches.go) | Standalone | Streaming HyperLogLog++ 16K sketch (`af97549df`) |
| `DDS1` | [`query/streaming_sketches.go`](../../query/streaming_sketches.go) | Standalone | Streaming collapsing DDSketch quantile sketch (`af97549df`) |
| `IVH1` | [`internal/hnsw/ivf_hybrid.go`](../../internal/hnsw/ivf_hybrid.go) | Standalone | Voronoi IVF + 1-bit binary filtered ANN index (`e41b8fd10`) |
| `EF01` | [`internal/index/elias_fano.go`](../../internal/index/elias_fano.go) | Standalone | Succinct Elias-Fano monotone sequence and posting store (`#1756`) |
| `GCR1` | [`internal/index/graph_csr.go`](../../internal/index/graph_csr.go) | Standalone | CSR graph engine with Beamer BFS and triangle counting (`#1761`) |
| `BFF1` | [`internal/index/binary_fuse.go`](../../internal/index/binary_fuse.go) | Wired (multi-file) | Graf-Lemire 3-wise Binary Fuse filter, 8-bit / 16-bit (`#1762`, `UltraEngine`, `SLM1`, remote wire `#1792`) |
| `VART` | [`internal/index/art_swar.go`](../../internal/index/art_swar.go) | Wired (multi-file) | Pointer-free slab-indexed carry-free SWAR Adaptive Radix Tree (`#1775`, remote wire `#1792`) |

### L5 Ledger candidates

| Current magic | Defining file | Status at `0f0953eab` | Notes |
| --- | --- | --- | --- |
| `SMF1` | [`store/durable/wal_vjw.go`](../../store/durable/wal_vjw.go) | Standalone | Columnar checkpoint manifest |
| `VSB1` | [`internal/storeio/vsb1_sidecar_bundle.go`](../../internal/storeio/vsb1_sidecar_bundle.go) | Wired | Snapshot-pinned sidecar bundle |
| `TVR1` | [`store/durable/store_file_vrs1_table.go`](../../store/durable/store_file_vrs1_table.go) | Standalone | Snapshot-pinned durable `VRS1` table envelope |
| `ISDM` | `sql/driver/instant_schema_ddl.go` *(deleted in `#1806`)* | Deleted | Instant schema evolution DDL manifest |
| `VMH1` | [`internal/storeio/mvcc_horizon_gc.go`](../../internal/storeio/mvcc_horizon_gc.go) | Standalone | Per-table inline MVCC horizon / version-folding state |
| `SGMIGR00` | [`internal/storeio/generation_migration_manifest.go`](../../internal/storeio/generation_migration_manifest.go) | Wired | Format 0 generation migration manifest |
| `VTM1` / `VTCM` | [`internal/distributedtxn/manifest.go`](../../internal/distributedtxn/manifest.go) | Wired | Distributed transaction manifest frames |
| `VDBCAT\x00\x01` / `\x02` | *(see [Format 0](../format.md))* | Wired | Durable catalog root records |
| `VCDU` | [`store/durable/cow_branch_manifest.go`](../../store/durable/cow_branch_manifest.go) | Standalone | Copy-on-write branch and dedup manifest (`7a11da2bd`) |

### L8 Wire candidates

| Current magic | Defining file | Status at `0f0953eab` | Notes |
| --- | --- | --- | --- |
| `CSB2` | [`internal/colwire/stream_frame_v2.go`](../../internal/colwire/stream_frame_v2.go) | Wired | Columnar streaming wire frame |
| `CSD1` / `CSW1` | [`internal/colwire/stream_dict.go`](../../internal/colwire/stream_dict.go), [`pgwire/csb2_direct.go`](../../pgwire/csb2_direct.go) | Wired | Streaming dictionary and direct wire frame |
| `XCB2` | [`internal/exchange/block_csb2.go`](../../internal/exchange/block_csb2.go) | Wired | Distributed shuffle exchange block |
| `DBLM1` | [`gateway/distributed_predicate_transfer.go`](../../gateway/distributed_predicate_transfer.go) | Wired | Distributed predicate-transfer Bloom filter |
| `VBPW` | [`pgwire/vbp_wire.go`](../../pgwire/vbp_wire.go) | Standalone | Vectorized `pgwire` binary frame |
| `VCR1` | [`internal/replication/compact_batch_codec.go`](../../internal/replication/compact_batch_codec.go) | Wired | Columnar Raft mutation batch envelope |
| `VDS1` | [`replication/delta_snapshot_stream.go`](../../replication/delta_snapshot_stream.go) | Single-consumer | Merkle leaf delta snapshot stream frame |
| `VDSQ` | [`replication/deterministic_sequencer.go`](../../replication/deterministic_sequencer.go) | Single-consumer | Deterministic cross-shard batch envelope |
| `PAR1` | [`internal/parquet/parquet.go`](../../internal/parquet/parquet.go) | Wired | External Parquet interchange (kept as import/export boundary) |
| `VWF1` | [`internal/wire/frame.go`](../../internal/wire/frame.go) | Wired (multi-file) | Unified columnar wire frame (`shardservice/columnar_wire_transport.go`, `pgwire/remote_stream_codec.go`, `gateway/distributed_unified_exec.go`) |
| `VWS1` | [`internal/wire/stateful_stream.go`](../../internal/wire/stateful_stream.go) | Wired (multi-file) | Stateful synchronized dictionary wire stream (`#1738`, live in `shardservice`/`pgwire` `#1776`) |
| *(in-process)* | [`pgwire/vectored_row_batch.go`](../../pgwire/vectored_row_batch.go) | Wired (multi-file) | Zero-alloc `VectoredRowBatchEncoder` for PG v3 `DataRow` (`#1783`, remote wire `#1792`) |
| *(reuses `VDR1`)* | [`replication/delta_catchup.go`](../../replication/delta_catchup.go) | Standalone | RF3 verbatim `VDR1` replication and Merkle catch-up (`a679224c0`) |

Note: subsystem-local journal/control magics (`VRL*`, `VRG*`, `VSC1`, `VMB1`,
`VT*`, `VIS1`, `VNS1`, `VRPL`, `VEL*`, `VEP*`, `VOR*`, `VPIT`, `tin*`,
`VDELTA01`, `VLXS0001`, `VREC0001`, `VGRAPH01`, `VDBTXSTG`) remain scoped to
their owning subsystem until Phase 2 consolidation evaluates merging them into
`L5`/`L8`.

## Context disambiguation

Five 4-byte ASCII tags collide across unrelated contexts at `0f0953eab`. See
[master registry disambiguation](README.md#context-disambiguation) for full
header details: `BWV1`, `VCS1`, `VFD1`, `VPC2`, and `VSP1` (Format 0 split
archive in [`internal/storeio/image_archive.go`](../../internal/storeio/image_archive.go)
vs out-of-core query spill block in [`query/out_of_core_exec.go`](../../query/out_of_core_exec.go)).
Consolidating to 8 distinct magics eliminates every collision.

## Superseded legacy magics and consolidation audit

Summary of how legacy, standalone, and prototype magics at `98c64c427` map
toward the 8 surviving internal magics (external `PAR1` excluded). Deleted
legacy prototypes at `98c64c427`: `RS01` (`sota_radix_spline_index`), `VRB1`
(`sota_ribbon_semijoin_filter`), `SRF1` (`surf_filter`/`surf_query`), `DRF1`
(`rosetta_filter`/`rosetta_query`), `HLC1` (`hilbert_cluster`), plus
`sota_jsonb_gin_exec`, `sota_keyset_cursor_batch_in`, `sota_vcc2_cbo_bridge`,
and `sota_wcoj_leapfrog` (`#1789`, `#1791`); `pgwire/sota_vtr1_fragment_emitter`
and `pgwire/csb2_durable_stream` are queued for removal in cleanup PR `31ee6a19f`.

| Surviving magic | Target package | Current legacy/standalone magics absorbed | Next cutover step |
| --- | --- | --- | --- |
| **1. Extent frame** | `internal/extent` | `VER1`, `VPR1`, `VSP1` (archive & spill), `SJPAGE00`/`SJINL000` *(in-RAM domain: `CPC1`; slotted store: `SLM1`/`SLA1`)* | Route `store/durable` page cache & allocator through `internal/extent` |
| **2. Delta record** | `internal/delta` | `VJW1`, `VJW2`, `VDW1`, `VGCB`, `DML1`, `TTD1`, `VJOURNAL`/`VRED` *(live in `UltraEngine`/`NVMeGroupCommitWAL`: `VDR1`, `CWL1`, `WEL1`, `MVB1`)* | Replace legacy WAL/MVCC logs with unified `VDR1`/`CWL1` framing |
| **3. Leaf** | `internal/leaf` | `VPK1`, `VPT2`, `VRS1`, `VRT1`, `VBF1`, `VDP1`, `VHA1`, `VCSW`, `VDV1`, `VCS1` (leaf), `VCSB`, `VXP1`, `VJTL`, `VJDS` *(live in `UltraEngine`: `MBS1`, `IPM1`)* | Unify fixed-schema & packed leaf codecs into `internal/leaf` |
| **4. Codec tree** | `internal/codec` | `CSC1`, `VPC2` (codec), `ALP1`, `BWV1` (both), `VS`, `VJS1`, `VRA1`, `VFC1`, `VCD1`, `VFD1` (both) *(prototypes/live: `CNCD`, `GSH1`, `CTR1`, `HXP1`, `AFM1`, `FRL1`, `XCR1`)* | Fold `VPC2`/`CSC1` dispatch into `CTR1` (`AFM1` already wrapped) |
| **5. Model epoch** | `internal/codec` | `VPTD`, `VTD1`, `VCC2`, `TVC1` *(prototype: `CMDL`)* | Consolidate shared dict & correlation models under `CMDL` |
| **6. Derived run** | `internal/derive`, `internal/index` | `VLI2`, `VPKQ`, `VLD1`, `VBM1`, `VRP1`, `BSI1`, `VBD1`, `TBI1`, `TDI1`, `VZM1`, `VZM2`, `VSK1`, `VCS1` (stats), `VDBSTAT1`, `SBF1`, `HCS1`, `HK1\x01`, `VVR1`, `PGB1`, `BP1S`, `VAC1`, `LCI1`, `HVQ1`, `TRG1`, `HLL1`, `DDS1`, `IVH1`, `EF01`, `GCR1`, `BFF1` *(in-RAM: `VART`; prototypes: `DLOC`, `DRUN`)* | Wire `EF01`/`GCR1` into `DRUN` and retire duplicate filters |
| **7. Manifest** | `internal/ledger` | `SMF1`, `VSB1`, `TVR1`, `ISDM`, `VMH1`, `VCDU`, `SGMIGR00` | Cut over table root/sidecar manifests to `internal/ledger` |
| **8. Wire frame** | `internal/wire` | `CSB2`, `CSD1`, `CSW1`, `XCB2`, `DBLM1`, `VBPW`, `VCR1`, `VDS1`, `VDSQ` *(live: `VWF1`, `VWS1`)* | Migrate remaining `CSB2`/`XCB2`/`VCR1` callers onto `VWF1`/`VWS1` |

External interchange exception: `PAR1` (`internal/parquet/parquet.go`) stays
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
