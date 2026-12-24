# Internal storage and index formats

[Documentation](../README.md) · [Format 0](../format.md)

This directory specifies the byte-level layouts of VibeDB's columnar storage
leaves, sidecar bundles, binary WAL framing, secondary index formats, and
distributed exchange/replication encodings at repository revision `98c64c427`.
Format 0 page envelopes, root slots, redo journals, cross-table markers, and
replicated state records remain in [Format 0 on disk](../format.md).

**All formats are unstable development formats.** Incompatible changes may
reuse version byte `1` without backwards compatibility. Decoders must use
the writer's revision and reject unknown magic tags, versions, reserved bytes,
or failing checksums.

## Documents

| Specification | Question it answers |
| --- | --- |
| [9-layer consolidation architecture](ARCHITECTURE.md) | How do VibeDB's current magics collapse into 9 layers and 8 surviving magics, which formats are live-wired vs standalone, and what invariants gate each cutover? |
| [Storage leaves and sidecar bundle](storage-leaves.md) | How are `VPK1`/`VPT2` leaves, `ALP1`, `FSST`, `BWV1` (ByteSlice and BitWeaving/V), `VPC2`, `CSC1`, `VCC2`/`VCD1`/`VFD1`, `VRS1`/`VRT1`/`TVR1`, `DML1`, `TTD1`, `VDV1`, `VCSW`, `VLD1`, `VPR1`, `VSB1` (`VZM1`, `TBI1`/`BSI1`, `TDI1`/`VBD1`, `TVC1`, `VCS1`), `VBM1`, `VSK1`, and `HCS1` laid out and validated? |
| [WAL and durability](wal-and-durability.md) | How do the `VJW` codec family (`VJW1`/`VJW2`), `VGCB` group-commit batch envelopes, and `SMF1` checkpoint manifests frame records, and how do torn-tail and corruption rules differ? |
| [Indexes](indexes.md) | How are `VLI2` PGM learned indexes, `LCI1` learned-CDF directories, `EF01` Elias-Fano postings, `GCR1` CSR graphs, `BFF1` Binary Fuse filters, `HK1\x01` HeavyKeeper sketches, `VVR1` Vamana + RaBitQ-ex vector graphs, and `PGB1`/`BP1S` BP128 Block-Max WAND full-text indexes encoded and checked? *(Legacy prototypes `RS01`, `VRB1`, `SRF1`, `DRF1`, `HLC1` were deleted in `#1789`/`#1791`.)* |
| [Distributed exchange and replication](distributed-and-replication.md) | How are `VCR1` Raft batches, `VDS1` Merkle delta snapshots, `VDSQ` deterministic cross-shard batches, `VZT1` shard streams, and `XCB2` exchange blocks framed? |
| [Wire protocols](wire-protocols.md) | How are transport, RPC, and client wire frames encoded? |

## Conventions

- All multi-byte integers are unsigned or two's-complement **little-endian**
  unless a table explicitly marks big-endian.
- Byte ranges are half-open `[start, end)` and offsets are decimal unless
  prefixed with `0x`.
- **CRC32C** always refers to the Castagnoli polynomial (`crc32.Castagnoli`,
  standard Go `hash/crc32` reflected table). `storeio.PageChecksum` computes
  this checksum.
- **Fail-closed decoding:** every decoder rejects wrong magic bytes,
  unsupported versions, non-zero reserved/flag bits, truncated input, trailing
  bytes, 32-bit/64-bit size overflows, and CRC32C mismatches.
- **Pointer-free (`noscan`) views:** zero-copy view types hold only slice
  headers and scalar fields so Go's GC performs no pointer scanning over raw
  buffers.

## Master magic registry

Every storage, sidecar, WAL, and index magic tag below is verified directly
against its authoritative source file.

| Magic (ASCII) | Hex (LE u32 / bytes) | Role | Endian / CRC32C coverage | Authoritative source |
| --- | --- | --- | --- | --- |
| `VPK1` | `0x314b5056` | Binary relational columnar leaf (v1) | LE; trailing 4 B over `[0, len-4)` | [`internal/storeio/vpk1_binary_leaf.go`](../../internal/storeio/vpk1_binary_leaf.go) |
| `VPTD` | `0x44545056` | Table-shared FSST dictionary (v1) | LE; trailing 4 B over `[0, len-4)` | [`internal/storeio/vpk1_binary_leaf.go`](../../internal/storeio/vpk1_binary_leaf.go) |
| `VPT2` | `0x32545056` | Multi-leaf `VPK1` + `VLI2` table container (v1) | LE; trailing 4 B over `[0, len-4)` | [`internal/storeio/vpk2_vli2_table.go`](../../internal/storeio/vpk2_vli2_table.go) |
| `VPC2` | `0x32435056` | Per-column codec cascade frame (v1); see [context note](#context-disambiguation) | LE; trailing 4 B over `[0, len-4)` | [`internal/storeio/cascade_frame_codec.go`](../../internal/storeio/cascade_frame_codec.go) |
| `ALP1` | `0x31504c41` | Adaptive lossless float64 / decimal block (v1) | LE; optional trailing 4 B (`flags & 1`) over `[0, len-4)` | [`internal/storeio/alp_codec.go`](../../internal/storeio/alp_codec.go) |
| `BWV1` | `0x31565742` | ByteSlice banks or BitWeaving/V bit-sliced column (v1); see [context note](#context-disambiguation) | LE; trailing 4 B over `[0, len-4)` | [`internal/storeio/bwv1_byteslice.go`](../../internal/storeio/bwv1_byteslice.go), [`internal/storeio/bitweaving.go`](../../internal/storeio/bitweaving.go) |
| `CSC1` | `0x31435343` | Recursive cascading column codec frame (v1) | LE; trailing 4 B over `[0, len-4)` | [`internal/storeio/cascade_codec.go`](../../internal/storeio/cascade_codec.go) |
| `VS` | `0x5356` (2 B) | Structural string column header (v1, incl. FSST) | LE; validated by enclosing container | [`internal/storeio/structural_column.go`](../../internal/storeio/structural_column.go) |
| `VTD1` | `0x31445456` | Shared table template + FSST dictionary (v1) | LE; trailing 4 B over `[0, len-4)` | [`internal/storeio/table_dict.go`](../../internal/storeio/table_dict.go) |
| `VFC1` | `0x31434656` | Canonical shared-`TableDict` FSST column | LE; validated by enclosing leaf | [`internal/storeio/table_dict.go`](../../internal/storeio/table_dict.go) |
| `VCD1` | `0x31444356` | Cross-column integer/timestamp delta block (v1) | LE; trailing 4 B over `[0, len-4)` | [`internal/storeio/vcc1_correlation.go`](../../internal/storeio/vcc1_correlation.go) |
| `VFD1` | `0x31444656` | FD dictionary fold (v1) or shared-`TableDict` FSST col; see [context note](#context-disambiguation) | LE; `VFD1` correlation has trailing 4 B over `[0, len-4)` | [`internal/storeio/vcc1_correlation.go`](../../internal/storeio/vcc1_correlation.go), [`internal/storeio/table_dict.go`](../../internal/storeio/table_dict.go) |
| `VCC2` | `0x32434356` | Multi-column MST correlation frame (v1) | LE; trailing 4 B over `[0, len-4)` | [`internal/storeio/vcc2_correlation_mst.go`](../../internal/storeio/vcc2_correlation_mst.go) |
| `VRS1` | `0x31535256` | Fixed-schema compact typed columnar stripe (v1) | LE; trailing 4 B over `[0, len-4)` | [`internal/storeio/compact_primary_vrt1.go`](../../internal/storeio/compact_primary_vrt1.go) |
| `VRT1` | `0x31545256` | Fixed-schema single-row typed tuple (v1) | LE; validated by enclosing page | [`store/durable/store_file_typed_tuple.go`](../../store/durable/store_file_typed_tuple.go) |
| `TVR1` | `0x31525654` | Snapshot-pinned durable `VRS1` table envelope (v1) | LE; trailing 4 B over `[0, len-4)` | [`store/durable/store_file_vrs1_table.go`](../../store/durable/store_file_vrs1_table.go) |
| `DML1` | `0x314c4d44` | Differential MVCC patch log (v1) | LE; header `[28, 32)` over `[0, 28) ∥ [32, len)` | [`internal/storeio/dml1_differential_mvcc.go`](../../internal/storeio/dml1_differential_mvcc.go) |
| `TTD1` | `0x31445454` | *(deleted in `#1804`)* Columnar XOR time-travel / MVCC delta log | LE; trailing 4 B over `[0, len-4)` | `store/durable/columnar_delta_log.go` *(deleted)* |
| `VDV1` | `0x31564456` | 3-tier roaring leaf delete vector (v1) | LE; trailing 4 B over `[0, len-4)` (embeds `VBM1`) | [`internal/storeio/delete_vector.go`](../../internal/storeio/delete_vector.go) |
| `VCSW` | `0x57534356` | Copy-on-write column-swap chunk (v1) | LE; trailing 4 B over `[0, len-4)` | [`internal/storeio/column_swap_update.go`](../../internal/storeio/column_swap_update.go) |
| `VLD1` | `0x31444c56` | Lazy tombstone secondary index delete frame (v1) | LE; trailing 4 B over `[0, len-4)` (embeds `VBM1`) | [`internal/storeio/lazy_index_delete.go`](../../internal/storeio/lazy_index_delete.go) |
| `VPR1` | `0x31525056` | *(deleted in `#1804`)* Piggyback inline repack metadata | LE; trailing 4 B over `[0, len-4)` | `internal/storeio/piggyback_repack.go` *(deleted)* |
| `VSB1` | `0x31425356` | Snapshot-pinned sidecar bundle (v2) | LE; trailing 4 B over `[0, len-4)` | [`internal/storeio/vsb1_sidecar_bundle.go`](../../internal/storeio/vsb1_sidecar_bundle.go) |
| `VZM1` | `0x314d5a56` | Column-major extent zonemap table (v1) | LE; CRC32C validated | [`internal/storeio/zonemap_table.go`](../../internal/storeio/zonemap_table.go) |
| `VZM2` | `0x324d5a56` | 2D/3D Morton/Hilbert zone-map pruner (v1) | LE; header `[20, 24)` over payload `[24, len)` | [`internal/storeio/vzm2_zorder_cluster.go`](../../internal/storeio/vzm2_zorder_cluster.go) |
| `VRP1` | `0x31505256` | Hybrid Roaring + Run + Elias-Fano postings (v1) | LE; trailing 4 B over `[0, len-4)` | [`internal/storeio/roaring_postings.go`](../../internal/storeio/roaring_postings.go) |
| `VBM1` | `0x314d4256` | Canonical 64K Array/Bitmap/Run container codec (v1) | LE; trailing 4 B over `[0, len-4)` | [`internal/bitmap/codec.go`](../../internal/bitmap/codec.go) |
| `BSI1` | `0x31495342` | Bit-sliced index over `VRP1` slices (v1) | LE; trailing 4 B over `[0, len-4)` | [`internal/storeio/vrp1_bsi.go`](../../internal/storeio/vrp1_bsi.go) |
| `VBD1` | `0x31444256` | Order-preserving string dictionary `BSI1` (v1) | LE; trailing 4 B over `[0, len-4)` | [`internal/storeio/vrp1_bsi_dict.go`](../../internal/storeio/vrp1_bsi_dict.go) |
| `TBI1` | `0x31494254` | Snapshot-pinned table `BSI1` section (v1) | LE; trailing 4 B over `[0, len-4)` | [`store/durable/store_file_bsi.go`](../../store/durable/store_file_bsi.go) |
| `TDI1` | `0x31494454` | Snapshot-pinned table `VBD1` section (v1) | LE; trailing 4 B over `[0, len-4)` | [`store/durable/store_file_bsi_dict.go`](../../store/durable/store_file_bsi_dict.go) |
| `TVC1` | `0x31435654` | Snapshot-pinned table `VCD1`/`VFD1` section (v1) | LE; trailing 4 B over `[0, len-4)` | [`store/durable/store_file_vcc1.go`](../../store/durable/store_file_vcc1.go) |
| `VCS1` | `0x31534356` | Table/column stats block (v1) or compact primary stripe; see [context note](#context-disambiguation) | LE; stats block has trailing 4 B over `[0, len-4)` | [`internal/storeio/vcs1_stats.go`](../../internal/storeio/vcs1_stats.go), [`internal/storeio/compact_primary_stripe.go`](../../internal/storeio/compact_primary_stripe.go) |
| `VSK1` | `0x314b5356` | Smart skip index with Binary-Fuse/XOR filters (v1) | LE; header `[28, 32)` over `[0, 28) ∥ [32, len)` | [`internal/storeio/vsk1_smart_skip_index.go`](../../internal/storeio/vsk1_smart_skip_index.go) |
| `HCS1` | `0x31534348` | Homomorphic sketch bundle (v1) | LE; trailing 4 B over `[0, len-4)` | [`query/homomorphic_sketches.go`](../../query/homomorphic_sketches.go) |
| `VJW1` | `0x31574a56` | Front-coded LZ4 batch body inside `VRED` kind 7/8 | LE; protected by enclosing `VRED` CRC32C pair | [`internal/storeio/vjw_common.go`](../../internal/storeio/vjw_common.go), [`internal/storeio/vjw1_journal_codec.go`](../../internal/storeio/vjw1_journal_codec.go) |
| `VJW2` | `0x32574a56` | Standalone binary WAL record frame (v1) | LE; header CRC `[24, 28)` + trailer CRC over `[0, len-4)` | [`internal/storeio/vjw_common.go`](../../internal/storeio/vjw_common.go), [`internal/storeio/vjw2_binary_wal.go`](../../internal/storeio/vjw2_binary_wal.go) |
| `VGCB` | `0x42434756` | *(deleted in `#1804`)* Group-commit batch WAL envelope | LE; header CRC `[24, 28)` + trailer CRC over `[0, len-4)` | `store/durable/group_commit_batcher.go` *(deleted)* |
| `SMF1` | `0x31464d53` | Columnar checkpoint manifest (`MANIFEST.sota`, v1) | LE; trailing 4 B over `[0, len-4)` | [`store/durable/wal_vjw.go`](../../store/durable/wal_vjw.go) |
| `VDS1` | `0x31534456` | Merkle leaf delta snapshot stream frame (v1) | LE; trailing 4 B over `[0, len-4)` + 128-bit leaf fingerprint | [`replication/delta_snapshot_stream.go`](../../replication/delta_snapshot_stream.go) |
| `VDSQ` | `0x51534456` | Deterministic cross-shard batch envelope | LE; trailing 4 B over `[0, len-4)` | [`replication/deterministic_sequencer.go`](../../replication/deterministic_sequencer.go) |
| `VLI2` | `0x32494c56` | Multi-level PGM learned index (v1) | LE; trailing 4 B over `[0, len-4)` | [`internal/storeio/vli2_pgm_index.go`](../../internal/storeio/vli2_pgm_index.go) |
| `HK1\x01` | `0x01314b48` | HeavyKeeper exponential-decay Top-K sketch | LE; trailing 4 B over `[0, len-4)` | [`query/heavy_keeper.go`](../../query/heavy_keeper.go) |
| `VVR1` | `0x31525656` | Flat Vamana + RaBitQ-ex vector graph (v1) | LE; header `[52, 56)` over `[0, 52) ∥ [56, len)` | [`internal/hnsw/vamana_rabitq_flat.go`](../../internal/hnsw/vamana_rabitq_flat.go) |
| `PGB1` | `0x31424750` | BP128 inverted BM25 full-text index (v1) | LE; header `[32, 36)` over payload `[36, len)` | [`internal/pgfts/bm25_bp128.go`](../../internal/pgfts/bm25_bp128.go) |
| `BP1S` | `0x53315042` | Snapshot-pinned durable `PGB1` sidecar (v1) | LE; header `[32, 36)` over payload `[36, len)` | [`store/durable/store_file_fts_bp128.go`](../../store/durable/store_file_fts_bp128.go) |
| `VJTL` | `0x4c544a56` | Exact-term index leaf | LE; enclosing `SJPAGE00` checksum pair | [`internal/storeio/index_term_leaf.go`](../../internal/storeio/index_term_leaf.go) |
| `VJDS` | `0x53444a56` | Dense single-row exact-term leaf | LE; enclosing `SJPAGE00` checksum pair | [`internal/storeio/index_term_dense.go`](../../internal/storeio/index_term_dense.go) |
| `VXP1` | `0x31505856` | Primary exact leaf pack (v1) | LE; CRC32C validated | [`internal/storeio/primary_exact_pack.go`](../../internal/storeio/primary_exact_pack.go) |
| `VCSB` | `0x42534356` | Columnar primary leaf (v1) | LE; enclosing `SJPAGE00` checksum pair | [`internal/storeio/columnar_primary_leaf.go`](../../internal/storeio/columnar_primary_leaf.go) |
| `VJS1` | `0x31534a56` | *(deleted in `#1804`)* Adaptive structural JSONB column shredder | LE; trailing 4 B over `[0, len-4)` | `internal/storeio/jsonb_shredder.go` *(deleted)* |
| `VER1` | `0x31524556` | *(deleted in `#1804`)* Inline extent reclaim store manifest | LE; per-extent and manifest CRC32C | `store/durable/extent_reclaim.go` *(deleted)* |
| `VHA1` | `0x31414856` | Hot-update in-leaf absorber checkpoint frame (v1) | LE; CRC32C validated | [`internal/storeio/hot_update_absorber.go`](../../internal/storeio/hot_update_absorber.go) |
| `VBF1` | `0x31464256` | *(deleted in `#1804`)* Buffered inline delta sorted leaf | LE; header CRC `[28, 32)` + frame CRC `[len-4, len)` | `internal/storeio/buffered_delta_leaf.go` *(deleted)* |
| `VDW1` | `0x31574456` | *(deleted in `#1804`)* Delta-compressed WAL batch frame | LE; header CRC + body CRC | `store/durable/delta_compressed_wal.go` *(deleted)* |
| `VPKQ` | `0x514b5056` | Prefix-quotient sorted key index (v1) | LE; trailing 4 B over `[0, len-4)` (embeds `VBM1`) | [`internal/storeio/prefix_quotient_index.go`](../../internal/storeio/prefix_quotient_index.go) |
| `VDP1` | `0x31504456` | *(deleted in `#1804`)* Dense packed leaf with tail-swap arena | LE; CRC32C validated | `internal/storeio/dense_packed_leaf.go` *(deleted)* |
| `VSP1` | `0x31505356` | Split image archive or out-of-core spill block; see [context note](#context-disambiguation) | LE; archive checksum / spill header `[20, 24)` + trailer | [`internal/storeio/image_archive.go`](../../internal/storeio/image_archive.go), [`query/out_of_core_exec.go`](../../query/out_of_core_exec.go) |
| `ISDM` | `0x4d445349` | *(deleted in `#1806`)* Instant schema evolution DDL manifest | LE; trailing 4 B over `[0, len-4)` | `sql/driver/instant_schema_ddl.go` *(deleted)* |
| `VMH1` | `0x31484d56` | Inline MVCC horizon and version-folding state (v1) | LE; CRC32C validated | [`internal/storeio/mvcc_horizon_gc.go`](../../internal/storeio/mvcc_horizon_gc.go) |
| `VAC1` | `0x31434156` | Algebraic prefix cube leaf summaries (v1) | LE; header `[20, 24)` + trailing 4 B over `[0, len-4)` | [`query/algebraic_cube_index.go`](../../query/algebraic_cube_index.go) (`AlgebraicCubeIndex`) |
| `VRA1` | `0x31415256` | 8-way interleaved rANS column codec (v1) | LE; trailing 4 B over `[0, len-4)` | [`internal/storeio/rans_column_codec.go`](../../internal/storeio/rans_column_codec.go) (`EncodeRANSInto`, `DecodeRANSInto`) |
| `VCDU` | `0x55444356` | Copy-on-write branch and dedup manifest (v1) | LE; per-leaf + trailing 4 B over `[0, TotalBytes-4)` | [`store/durable/cow_branch_manifest.go`](../../store/durable/cow_branch_manifest.go) (`CowBranchStore`) |
| `VDR1` | `0x31524456` | Unified single-write commit delta record (v1) | LE; header + payload CRC32C | [`internal/delta/record.go`](../../internal/delta/record.go) (`MagicVDR1`, `EncodeRecordInto`) |
| `CMDL` | `0x4c444d43` | MDL Bayes-net conditional code model epoch (v1) | LE; trailing 4 B over `[0, len-4)` | [`internal/codec/cond_mdl.go`](../../internal/codec/cond_mdl.go) (`OpenCondModel`) |
| `CNCD` | `0x44434e43` | Parent-conditioned dictionary-code column (v1) | LE; trailing 4 B over `[0, len-4)` | [`internal/codec/cond.go`](../../internal/codec/cond.go) (`OpenCondColumn`) |
| `GSH1` | `0x31485347` | Grammar-shredded string column frame (v1) | LE; header/body CRC32C | [`internal/codec/shred.go`](../../internal/codec/shred.go) (`ShredMagic`, `OpenShredFrame`) |
| `DLOC` | `0x434f4c44` | Derived bit-packed leaf locator permutation (v1) | LE; trailing 4 B over `[0, len-4)` | [`internal/derive/locator.go`](../../internal/derive/locator.go) (`OpenLocatorInto`) |
| `DRUN` | `0x4e555244` | Derived append-at-fold secondary index run (v1) | LE; trailing 4 B over `[0, len-4)` | [`internal/derive/run.go`](../../internal/derive/run.go) (`OpenRunInto`) |
| `CTR1` | `0x31525443` | Unified MDL columnar tree codec frame (v1) | LE; header/body CRC32C (`24 B` hdr, `4 B` trailer) | [`internal/codec/tree.go`](../../internal/codec/tree.go) (`TreeMagic`, `EncodeTreeInto`, `OpenTree`) |
| `HXP1` | `0x31505848` | 4-bit hex/UUID nibble-packed column frame (v1) | LE; header/body CRC32C (`28 B` hdr, `4 B` trailer) | [`internal/codec/hex_pack.go`](../../internal/codec/hex_pack.go) (`HexPackMagic`, `OpenHexPack`) |
| `LCI1` | `0x3149434c` | Learned-CDF monotone leaf directory (v1) | LE; CRC32C validated (`48 B` hdr, `4 B` trailer) | [`internal/index/learned_cdf.go`](../../internal/index/learned_cdf.go) (`LearnedCDF`, `OpenLCI1`) |
| `VWF1` | `0x31465756` | Unified columnar wire frame (v1) | LE; CRC32C validated (`32 B` hdr, `4 B` trailer) | [`internal/wire/frame.go`](../../internal/wire/frame.go) (`FrameMagic`, `EncodeFrameInto`) |
| `HVQ1` | `0x31515648` | Binary + 4-bit asymmetric filtered vector cascade (v1) | LE; CRC32C validated (`32 B` hdr) | [`internal/hnsw/hybrid_cascade.go`](../../internal/hnsw/hybrid_cascade.go) (`HybridCascade`, `OpenHybridCascade`) |
| `AFM1` | `0x314d4641` | Lossless ALP float64 and order-1 Markov VRA1 codec (v1) | LE; CRC32C validated (`24 B` hdr, `4 B` trailer) | [`internal/codec/alp_markov.go`](../../internal/codec/alp_markov.go) (`ALPMagic`, `OpenALPFrame`) |
| `TRG1` | `0x31475254` | Roaring trigram substring `LIKE` index (v1) | LE; CRC32C validated (`36 B` hdr, `4 B` trailer) | [`internal/index/trigram_roaring.go`](../../internal/index/trigram_roaring.go) (`TrigramIndex`, `OpenTRG1`) |
| `HLL1` | `0x314c4c48` | Streaming HyperLogLog++ 16K sketch (p=14, v1) | LE; trailing 4 B CRC32C (`8 B` hdr, `16,384 B` regs) | [`query/streaming_sketches.go`](../../query/streaming_sketches.go) (`HLL16K`) |
| `DDS1` | `0x31534444` | Streaming collapsing DDSketch quantile sketch (v1) | LE; trailing 4 B CRC32C (`64 B` hdr, `2,048 B` payload+hdr) | [`query/streaming_sketches.go`](../../query/streaming_sketches.go) (`DDSketch`) |
| `IVH1` | `0x31485649` | Voronoi IVF + 1-bit binary filtered ANN index (v1) | LE; CRC32C validated (`40 B` hdr) | [`internal/hnsw/ivf_hybrid.go`](../../internal/hnsw/ivf_hybrid.go) (`IVFHybrid`, `OpenIVFHybrid`) |
| `FRL1` | `0x314c5246` | Cross-column formula synthesis codec frame (v1) | LE; dual CRC32C (`24 B` hdr `[20, 24)` + `4 B` body trailer) | [`internal/codec/formula_synth.go`](../../internal/codec/formula_synth.go) (`FormulaMagic`, `OpenFormulaFrame`) |
| `CWL1` | `0x314c5743` | Column-transposed differential WAL frame (v1) | LE; dual CRC32C (`32 B` hdr `[28, 32)` + `4 B` body trailer) | [`internal/delta/columnar_wal.go`](../../internal/delta/columnar_wal.go) (`CWL1Magic`, `EncodeCWL1Into`, `DecodeCWL1Into`) |
| `VWS1` | `0x31535756` | Stateful synchronized dictionary wire stream (v1) | LE; dual CRC32C (`28 B` hdr `[24, 28)` + `4 B` trailing over `[0, len-4)`) | [`internal/wire/stateful_stream.go`](../../internal/wire/stateful_stream.go) (`StreamMagic`, `StatefulStreamMaxDictBytes`) |
| `MBS1` | `0x3153424d` | 64-row micro-block direct-addressable columnar store (v1) | LE; dual CRC32C (`20 B` hdr `[16, 20)` + `4 B` trailing over `[0, len-4)`) | [`internal/leaf/microblock.go`](../../internal/leaf/microblock.go) (`mbsMagic`, `LeafMaxRows`) |
| `IPM1` | `0x314d5049` | In-place packed-column GF(2) CRC32C leaf (v1) | LE; `32 B` hdr + `16 B`/col dir + `4 B` trailing over `[0, len-4)` | [`internal/leaf/inplace_crc_patch.go`](../../internal/leaf/inplace_crc_patch.go) (`MagicIPM1`) |
| `WEL1` | `0x314c4557` | Write-elision, hot-key coalescing, minimal-column XOR delta frame (v1) | LE; `24 B` hdr + `4 B` trailing over `[0, len-4)` | [`internal/delta/write_elision.go`](../../internal/delta/write_elision.go) (`MagicWEL1`, `ApplyWEL1`) |
| `MVB1` | `0x3142564d` | Sparse visibility-delta zero-header MVCC bitset frame (v1) | LE; `24 B` hdr + `4 B` trailing over `[0, len-4)` | [`internal/delta/mvcc_bitset.go`](../../internal/delta/mvcc_bitset.go) (`MagicMVB1`) |
| `EF01` | `0x31304645` | Succinct Elias-Fano monotone sequence and posting store (v1) | LE; `64 B` hdr + `4 B` trailing over `[0, len-4)` | [`internal/index/elias_fano.go`](../../internal/index/elias_fano.go) (`MarshalInto`, `UnmarshalEliasFano`) |
| `GCR1` | `0x31524347` | CSR graph engine with Beamer BFS and triangle counting (v1) | LE; `24 B` hdr + `4 B` trailing over `[0, len-4)` | [`internal/index/graph_csr.go`](../../internal/index/graph_csr.go) (`MarshalInto`, `OpenGCR1`) |
| `BFF1` | `0x31464642` | Graf-Lemire 3-wise Binary Fuse filter, 8-bit / 16-bit (v1) | LE; `32 B` hdr + fingerprints + `4 B` trailing over `[0, len-4)` | [`internal/index/binary_fuse.go`](../../internal/index/binary_fuse.go) (`OpenBinaryFuse8`, `OpenBinaryFuse16`) |
| `CPC1` | `0x31435043` | Two-tier compressed resident cache policy domain (S3-FIFO + W-TinyLFU, LZ4/`VRA1`) | In-RAM pointer-free cache domain (no on-disk frame header) | [`internal/extent/compressed_cache.go`](../../internal/extent/compressed_cache.go) (`MagicCPC1`, `NewCompressedCache`) |
| `XCR1` | `0x31524358` | FD-quotient and conditional `VRA1` rANS columnar codec (v1) | LE; dual CRC32C (`20 B` hdr `[16, 20)` + `4 B` body trailer) | [`internal/codec/fd_quotient_xcr1.go`](../../internal/codec/fd_quotient_xcr1.go) (`XCR1Magic`) |
| `UCT1` | `0x31544355` | Unified MDL-racing columnar table codec container (`CTR1`, `XCR1`, `Raw`) | LE; CRC32C validated | [`internal/codec/unified_table_codec.go`](../../internal/codec/unified_table_codec.go) (`UnifiedTableMagic`, `EncodeUnifiedTableInto`, `DecodeUnifiedTableInto`) |
| `SLM1` | `0x314d4c53` | Slotted micro-extent store image (`IPM1`, `BFF1`, `LCI1`, `CTR1`, v1) | LE; `40 B` hdr + `24 B`/ext meta + `4 B` trailing CRC32C | [`internal/extent/slm_store.go`](../../internal/extent/slm_store.go) (`MagicSLM1`) |
| `SLA1` | `0x31414c53` | `CTR1`-compressed `SLM1` archive snapshot (v1) | LE; dual CRC32C (`24 B` hdr + `4 B` outer trailer) | [`internal/extent/slm_store.go`](../../internal/extent/slm_store.go) (`MagicSLMArchive`) |

In-memory execution and composition modules (no serialized on-disk magic):
- `VSM1`: register-fused superinstruction VM plan in [`query/fused_superop_vm.go`](../../query/fused_superop_vm.go) (`CompileFusedProgram`, `FusedProgram`).
- `UltraEngine`: end-to-end zero-bloat storage spine composing `WEL1`, `CWL1`, `IPM1`, `MBS1`, `MVB1`, `CPC1`, `BFF1`, and `FRL1` on dual 512 B `sim.Disk` superblocks in [`internal/compose/ultra_engine.go`](../../internal/compose/ultra_engine.go) (`#1778`).
- `NVMeGroupCommitWAL`: caller-driven 512 B sector-aligned group-commit WAL composing `WEL1` and `CWL1` in [`internal/delta/nvme_group_commit.go`](../../internal/delta/nvme_group_commit.go) (`#1780`).
- `VART`: pointer-free slab-indexed carry-free SWAR Adaptive Radix Tree in [`internal/index/art_swar.go`](../../internal/index/art_swar.go) (`#1775`).
- `DPhyp`: zero-alloc hypergraph cost-based join optimizer with FD/SafeBound guard in [`query/hypergraph_cbo.go`](../../query/hypergraph_cbo.go) (`#1781`).
- `VectoredRowBatchEncoder`: zero-alloc coalesced PostgreSQL v3 `DataRow` batch encoder (128 KiB target) in [`pgwire/vectored_row_batch.go`](../../pgwire/vectored_row_batch.go) (`#1783`).
- `internal/compose`: end-to-end storage spine proof over `sim`, `delta`, `ledger`, and `derive` in [`internal/compose/engine.go`](../../internal/compose/engine.go).
- `internal/exprjit` / `TieredExprExecutor`: formally verified W^X native expression JIT covering all 12 Go architectures (ARM64 NEON, AVX2/AMD64, RV64IM/RV64D, German-string prefix ops, `HashMix64`, hash-group JIT, uint8/uint16 packed SIMD JIT, float64 JIT, 3VL SSA optimizer, `opMeta`, projection/bitmask sinks, Windows W^X) — see [`docs/design/exprjit.md`](../design/exprjit.md) (`#1770`, `#1774`, `#1782`, `#1785`, `#1787`, `#1790`), [`query/jit_bridge.go`](../../query/jit_bridge.go), and [`query/vec_pipeline_jit.go`](../../query/vec_pipeline_jit.go).
- `ComposedStarEngine`: star-schema HTAP pipeline over `pipe`, `VAC1`, and `VSM1` in [`query/composed_olap.go`](../../query/composed_olap.go).
- WCB radix-partitioned SWAR hash join/agg in [`internal/pipe/radix_hash.go`](../../internal/pipe/radix_hash.go).
- `CoExec64Q`: bit-parallel 64-query shared-scan engine in [`internal/pipe/coexec_64q.go`](../../internal/pipe/coexec_64q.go).
- Bit-parallel packed SWAR predicates and order-preserving dictionary Top-K in [`internal/pipe/packed_swar_exec.go`](../../internal/pipe/packed_swar_exec.go).
- Pointer-free 8-way carry-free SWAR `Table`, `Set`, and `OrderedSlab` in [`internal/bytemap/table.go`](../../internal/bytemap/table.go), [`internal/bytemap/set.go`](../../internal/bytemap/set.go), and [`internal/bytemap/slab.go`](../../internal/bytemap/slab.go) (wired into row locks, `GroupByScratch`, `sql_agg_ext`, serial read sets, range index, and temp unique checks in `#1767`/`#1769`/`#1784`).
- Shared Castagnoli CRC-32C table and helpers in [`internal/crc32c/crc32c.go`](../../internal/crc32c/crc32c.go) (`Table`, `Checksum`, `Update`), replacing 97 redundant `crc32.MakeTable(crc32.Castagnoli)` definitions repo-wide.
- Shared zero-alloc numeric/date/SWAR primitives in [`internal/fastconv/fastconv.go`](../../internal/fastconv/fastconv.go) (`DigitPairs`, `AppendUint64`, `AppendInt64`, `ParseFloat64Fast`, `FastDaysFromCivil`, `SWARMatchByte`).
- `VCC2` extended MDL tags `20..28` (`VCCEncIntFORRANS`, `VCCEncIntDeltaFORRANS`, `VCCEncIntDictRANS`, `VCCEncIntAffineV2`, `VCCEncStrRawRANS`, `VCCEncStrDictRANS`, `VCCEncStrFDFromDictRANS`, `VCCEncStrHexPack`, `VCCEncStrDotQuad`) in [`internal/storeio/vcc2_correlation_mst.go`](../../internal/storeio/vcc2_correlation_mst.go) (`7.42x` all-4 / `12.65x` 3-compressible on `bench/honestscale`, `#1807`).
- Self-reordering 64-row `AdaptiveBitMatrix` predicate pushdown (`internal/storeio/adaptive_bitmatrix.go`, *deleted in `#1804`*).
- Pure-Go `GF(2)` Castagnoli shift-matrix `CRC32CPatchBytes` in [`internal/storeio/crc32c_gf2_patch.go`](../../internal/storeio/crc32c_gf2_patch.go), wired into [`internal/storeio/compact_primary_inplace_patch.go`](../../internal/storeio/compact_primary_inplace_patch.go).
- `VPC2` cascade upgrades (`VRA1` rANS wrap, `FixedRaw`/`FixedHex`, `ALP`) in [`internal/storeio/cascade_frame_codec.go`](../../internal/storeio/cascade_frame_codec.go), [`internal/storeio/cascade_frame_encode.go`](../../internal/storeio/cascade_frame_encode.go), [`internal/storeio/cascade_frame_decode.go`](../../internal/storeio/cascade_frame_decode.go), and [`internal/storeio/cascade_frame_select.go`](../../internal/storeio/cascade_frame_select.go).
- Live `LCI1` snapshot routing and O(1) `ResidentPrimaryRankView` in [`store/durable/leaf_directory_lci.go`](../../store/durable/leaf_directory_lci.go) and [`internal/storeio/resident_primary_router_tree.go`](../../internal/storeio/resident_primary_router_tree.go).
- All 4 store layers **Unified / Wired**:
  - **In-Memory:** all SIMD/JIT, compressed-domain, `DPhyp`, index, MVCC, and codec engines wired in [`sql/driver/memory_fast_exec.go`](../../sql/driver/memory_fast_exec.go) and [`sql/driver/memory_column_sql.go`](../../sql/driver/memory_column_sql.go) (`#1760`, `#1793`).
  - **Local Durable:** `LocalAcceleratedTable` in [`sql/driver/local_accelerated_table.go`](../../sql/driver/local_accelerated_table.go) (`#1759`).
  - **Remote Wire:** `VectoredRowBatch`, `XCR1`/`FRL1`, `exprjit` pushdown, `BFF1`/`VART`, and stateful cross-batch `VWS1`/`VWF1` streaming in [`shardservice/columnar_wire_transport.go`](../../shardservice/columnar_wire_transport.go) and [`pgwire/remote_stream_codec.go`](../../pgwire/remote_stream_codec.go) (`#1758`, `#1776`, `#1792`).
  - **Distributed Cluster:** unified 8-shard execution plane in [`gateway/distributed_unified_exec.go`](../../gateway/distributed_unified_exec.go) (`#1757`).
- Vectorized `ASOF JOIN` and monotonic-deque window engine in [`query/asof_window_engine.go`](../../query/asof_window_engine.go) (`ASOFDirection`, `ASOFWindowScratch`), plus bounded O(1) Lemire int64 monotonic deque and skip-zero-entropy LSD radix sort in `query/window_kernel.go`.
- Zero-materialization `VRS1` column-stripe export/streaming (`sql/driver/vrs1_export_fast.go`, *deleted in `#1806`*; superseded by [`sql/driver/copy_export_direct.go`](../../sql/driver/copy_export_direct.go)).
- Zero-JSON fixed-schema bulk sorted `COPY` ingest path in [`store/durable/copy_bulk_ingest.go`](../../store/durable/copy_bulk_ingest.go) (`CopyBulkRow`, `CopyBulkIterSource.SetFixedSchema`).
- RF3 verbatim `VDR1` replication and Merkle catch-up in [`replication/delta_catchup.go`](../../replication/delta_catchup.go) (`DeltaReplica`).
- Dual-heap sweep-line temporal interval-overlap join in [`query/temporal_interval_join.go`](../../query/temporal_interval_join.go) (`IntervalMode`, `IntervalPair`).
- AoS SWAR fast radix aggregation with partition-sharded API in [`internal/pipe/radix_hash_fast.go`](../../internal/pipe/radix_hash_fast.go).
- Yannakakis + verified native JIT star-OLAP bridge in [`query/jit_olap_bridge.go`](../../query/jit_olap_bridge.go) (`StarJITScratch`).
- L1 bitset edge-code projection in [`internal/pipe/reduce.go`](../../internal/pipe/reduce.go) (`JoinTree`).

Format 0 envelope magics (`SJINL000`, `SJPAGE00`, `SGMIGR00`, `VJOURNAL`,
`VRED`, `VTXNMRK\x00`, `VTMR`, `VPC2` checkpoint, `VSP1`, `VDBCAT\x00\x01`,
`VDBCAT\x00\x02`) are documented in [Format 0 on disk](../format.md).

## Context disambiguation

Five 4-byte ASCII tags are intentionally reused across distinct container
contexts. Always dispatch by the enclosing file, page kind, or decoder API
before matching magic bytes.

| Tag | Context A | Context B |
| --- | --- | --- |
| `BWV1` | MSB-first ByteSlice bank column, 32-byte header ([`bwv1_byteslice.go`](../../internal/storeio/bwv1_byteslice.go)) | BitWeaving/V vertical bit-sliced column, 24-byte header ([`bitweaving.go`](../../internal/storeio/bitweaving.go)) |
| `VCS1` | Compact primary leaf stripe ([format.md](../format.md#read-a-compact-leaf), [`compact_primary_stripe.go`](../../internal/storeio/compact_primary_stripe.go)) | Table/column statistics block inside `VSB1` section 4 ([`vcs1_stats.go`](../../internal/storeio/vcs1_stats.go)) |
| `VFD1` | Functional-dependency dictionary fold inside `TVC1` ([`vcc1_correlation.go`](../../internal/storeio/vcc1_correlation.go)) | Shared-`TableDict` FSST string column inside a compact leaf ([`table_dict.go`](../../internal/storeio/table_dict.go)) |
| `VPC2` | Per-column codec cascade frame ([`cascade_frame_codec.go`](../../internal/storeio/cascade_frame_codec.go)) | Local publisher checkpoint file `.publisher-v1` ([format.md](../format.md#local-publisher-checkpoint)) |
| `VSP1` | Format 0 split image archive ([`image_archive.go`](../../internal/storeio/image_archive.go)) | Out-of-core query spill block ([`out_of_core_exec.go`](../../query/out_of_core_exec.go)) |
