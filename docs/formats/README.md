# Internals and Binary Formats Manual

[Documentation](../README.md) · [Format 0](../format.md) · [Architecture](ARCHITECTURE.md)

This manual specifies the byte-level layouts of VibeDB's live storage leaves,
columnar codecs, sidecar bundles, WAL framing, secondary indexes, wire
protocols, distributed exchange tunnels, replicated state records, and Raft
transport frames at repository revision `8536349d4`. Format 0 page envelopes,
root slots, redo journals, transaction markers, and catalog roots remain in
[Format 0 on disk](../format.md).

**All formats are unstable development formats.** Incompatible changes may
reuse version byte `1` without backwards compatibility. Decoders must match
the writer's revision and reject unknown magic tags, versions, nonzero
reserved bytes, truncated inputs, trailing bytes, overflows, or failing
checksums.

## Chapters

| Chapter | Specification | Scope |
| --- | --- | --- |
| Overview | [Format and protocol architecture](ARCHITECTURE.md) | Live layering at `8536349d4`, real magic overlaps/collisions, invariants, and realistic consolidation plan |
| Chapter 1 | [Storage leaves and sidecar bundle](storage-leaves.md) | `VPK1`/`VPTD`/`VPT2`, `VPC2`, `ALP1`, `BWV1`, `VS`, `VTD1`/`VFC1`, `VCD1`/`VFD1`, `VRS1`/`VRT1`/`TVR1`, `VCSW`, `VSB1` (`VZM1`, `TBI1`/`BSI1`, `TDI1`/`VBD1`, `TVC1`, `VCS1`), `VSK1`/`VTT1`/`WSK1`, `VRA1`, `PAX1`, and `internal/codec` |
| Chapter 2 | [WAL and durability](wal-and-durability.md) | `VJOURNAL`, `VRED`, `VJW1` front-coded LZ4 journal batches, `MVB1`, and crash/torn-tail recovery framing |
| Chapter 3 | [Indexes](indexes.md) | `VLI2`, `LCI1`, `EF01`, `BFF1`, `TRG1`, `VZM2`, `VVR1`, `IVR1`/`IRX1`/`RBTQ`/`RBQX`, `PGB1`/`BP1S`, `HLL1`/`DDS1`, `VGRAPH01`, `BFS1`, `VRNG0001`, `VTRGM001`, `VSPV0001`/`VSPV002`, `VCOLB001`/`VCOLB002`, `VHNSW001`/`VHNSW002`, and in-memory `VART` |
| Chapter 4 | [Wire protocols](wire-protocols.md) | PostgreSQL v3 framing, `VDB1` binary wire, `VBPW`, `VZW1` edge tunnel, `VWF1`, `CWPT`, `CSBA`, `CSB2`, and `CSW1` |
| Chapter 5 | [Distributed exchange, replicated state, and Raft transport](distributed-and-replication.md) | `CSB2`/`CSD1`/`CSW1`/`CWPT`/`CSBA`/`UCT1`/`XCB2`/`VZT1`/`DBLM1`/`EJI1`/`PJA1`, `VDBCMD`/`VDBCMP`/`RMB1`/`VCR1`/`JID1`/`JID2`/`JCP1`/`VRL1`/`VDBRSM`/`VDBSNAP`/`VDS1`/`VDSQ`, `VTC1`..`VTRC`, row-lock wire, `VDRF`, peer TLS, `VDBGATE`, `VBENROL`, `VBSNAP`/`BKI1`, `VBSPREQ` |

## Conventions

- All multi-byte integers are unsigned or two's-complement **little-endian**
  unless a table explicitly marks **big-endian** (notably `shardservice` RPC
  frames, row-lock payloads, `VDRF`, `VDBGATE`, `VBSNAP`, `VBSPREQ`, and
  `VDB1`).
- Byte ranges are half-open `[start, end)` and offsets are decimal unless
  prefixed with `0x`.
- **CRC32C** always refers to the Castagnoli polynomial (`crc32.Castagnoli`),
  computed through the shared table in
  [`internal/crc32c`](../../internal/crc32c/crc32c.go) (`storeio.PageChecksum`).
- **SHA-256** checksums in `internal/replicatedstate` are domain-separated:
  `SHA-256(domain || body)`.
- **Fail-closed decoding:** every decoder rejects wrong magic bytes,
  unsupported versions, nonzero reserved/flag bits, truncated input, trailing
  bytes, size overflows, and checksum mismatches.
- **Pointer-free (`noscan`) views:** zero-copy view types hold only slice
  headers and scalars so Go's GC avoids pointer scanning over raw buffers.
- **Source citations:** tables reference repository-relative paths and Go
  symbol names rather than brittle line numbers.

## Master magic registry

Every tag below is verified directly against live non-test `.go` source files
at revision `8536349d4`. Wiring status reflects actual cross-file references:

- **Live (multi-file)**: referenced across multiple non-test `.go` files on a
  serving, storage, or replication path.
- **Live (single-consumer)**: referenced by one external non-test file beyond
  its defining package/file.
- **Standalone**: defined in live source without external non-test callers yet.

### Storage leaves, columnar codecs, and sidecar bundles

| Magic (ASCII) | Hex (LE u32 / bytes) | Role | Endian / integrity | Status | Authoritative source |
| --- | --- | --- | --- | --- | --- |
| `VPK1` | `0x314b5056` | Binary relational columnar leaf (v1) | LE; trailing 4 B CRC32C | Live | [`internal/storeio/vpk1_binary_leaf.go`](../../internal/storeio/vpk1_binary_leaf.go) |
| `VPTD` | `0x44545056` | Table-shared FSST dictionary (v1) | LE; trailing 4 B CRC32C | Live | [`internal/storeio/vpk1_binary_leaf.go`](../../internal/storeio/vpk1_binary_leaf.go) |
| `VPT2` | `0x32545056` | Multi-leaf `VPK1` + `VLI2` table container | LE; trailing 4 B CRC32C | Live | [`internal/storeio/vpk2_vli2_table.go`](../../internal/storeio/vpk2_vli2_table.go) |
| `VPC2` | `0x32435056` | Per-column codec cascade frame (see [disambiguation](#context-disambiguation)) | LE; trailing 4 B CRC32C | Live | [`internal/storeio/cascade_frame_select.go`](../../internal/storeio/cascade_frame_select.go), [`cascade_frame_codec.go`](../../internal/storeio/cascade_frame_codec.go) |
| `ALP1` | `0x31504c41` | Adaptive lossless float64 / decimal block | LE; optional trailing 4 B CRC32C | Live | [`internal/storeio/alp_codec.go`](../../internal/storeio/alp_codec.go) |
| `BWV1` | `0x31565742` | MSB-first ByteSlice bank column (32 B hdr) | LE; trailing 4 B CRC32C | Live | [`internal/storeio/bwv1_byteslice.go`](../../internal/storeio/bwv1_byteslice.go) |
| `VS` | `0x5356` (2 B) | Structural string / FSST / timestamp / ALP column header | LE; enclosing container | Live | [`internal/storeio/structural_column.go`](../../internal/storeio/structural_column.go) |
| `VTD1` | `0x31445456` | Shared immutable `TableDict` template + FSST dict (see [disambiguation](#context-disambiguation)) | LE; trailing 4 B CRC32C | Live | [`internal/storeio/table_dict.go`](../../internal/storeio/table_dict.go) |
| `VFC1` | `0x31434656` | Canonical shared-`TableDict` FSST column | LE; enclosing leaf | Live | [`internal/storeio/table_dict.go`](../../internal/storeio/table_dict.go) |
| `VCD1` | `0x31444356` | Cross-column integer/timestamp delta block | LE; trailing 4 B CRC32C | Live | [`internal/storeio/vcc1_correlation.go`](../../internal/storeio/vcc1_correlation.go) |
| `VFD1` | `0x31444656` | FD dictionary fold or shared-`TableDict` FSST col (see [disambiguation](#context-disambiguation)) | LE; correlation has trailing 4 B CRC32C | Live | [`internal/storeio/vcc1_correlation.go`](../../internal/storeio/vcc1_correlation.go), [`table_dict.go`](../../internal/storeio/table_dict.go) |
| `VRS1` | `0x31535256` | Fixed-schema compact typed columnar stripe | LE; trailing 4 B CRC32C | Live | [`internal/storeio/compact_primary_vrt1.go`](../../internal/storeio/compact_primary_vrt1.go) |
| `VRT1` | `0x31545256` | Fixed-schema single-row typed tuple | LE; enclosing page | Live | [`store/durable/store_file_typed_tuple.go`](../../store/durable/store_file_typed_tuple.go) |
| `TVR1` | `0x31525654` | Snapshot-pinned durable `VRS1` table envelope | LE; trailing 4 B CRC32C | Live | [`store/durable/store_file_vrs1_table.go`](../../store/durable/store_file_vrs1_table.go) |
| `VCS1` | `0x31534356` | Compact primary leaf stripe OR optimizer stats block (see [disambiguation](#context-disambiguation)) | LE; stats has trailing 4 B CRC32C | Live | [`internal/storeio/compact_primary_stripe.go`](../../internal/storeio/compact_primary_stripe.go), [`vcs1_stats.go`](../../internal/storeio/vcs1_stats.go) |
| `VCSB` | `0x42534356` | Columnar primary leaf / stripe codec | LE; enclosing page / stripe | Live | [`internal/storeio/columnar_primary_leaf.go`](../../internal/storeio/columnar_primary_leaf.go), [`internal/columnbatch/stripe_codec.go`](../../internal/columnbatch/stripe_codec.go) |
| `VXP1` | `0x31505856` | Primary exact leaf pack | LE; CRC32C validated | Live | [`internal/storeio/primary_exact_pack.go`](../../internal/storeio/primary_exact_pack.go) |
| `VJTL` | `0x4c544a56` | Exact-term index leaf | LE; enclosing `SJPAGE00` | Live | [`internal/storeio/index_term_leaf.go`](../../internal/storeio/index_term_leaf.go) |
| `VJDS` | `0x53444a56` | Dense single-row exact-term leaf | LE; enclosing `SJPAGE00` | Live | [`internal/storeio/index_term_dense.go`](../../internal/storeio/index_term_dense.go) |
| `VCSW` | `0x57534356` | Copy-on-write column-swap chunk | LE; trailing 4 B CRC32C | Live | [`internal/storeio/column_swap_update.go`](../../internal/storeio/column_swap_update.go) |
| `VSB1` | `0x31425356` | Snapshot-pinned sidecar bundle | LE; trailing 4 B CRC32C | Live | [`internal/storeio/vsb1_sidecar_bundle.go`](../../internal/storeio/vsb1_sidecar_bundle.go) |
| `TBI1` | `0x31494254` | Snapshot-pinned table `BSI1` section | LE; trailing 4 B CRC32C | Live | [`store/durable/store_file_bsi.go`](../../store/durable/store_file_bsi.go) |
| `TDI1` | `0x31494454` | Snapshot-pinned table `VBD1` section | LE; trailing 4 B CRC32C | Live | [`store/durable/store_file_bsi_dict.go`](../../store/durable/store_file_bsi_dict.go) |
| `TVC1` | `0x31435654` | Snapshot-pinned table `VCD1`/`VFD1` section | LE; trailing 4 B CRC32C | Live | [`store/durable/store_file_vcc1.go`](../../store/durable/store_file_vcc1.go) |
| `VSK1` | `0x314b5356` | Smart skip index with Binary-Fuse/XOR filters | LE; header + payload CRC32C | Live | [`internal/storeio/vsk1_smart_skip_index.go`](../../internal/storeio/vsk1_smart_skip_index.go) |
| `VTT1` | `0x31545456` | Standalone token + trigram skip-filter trailer | LE; header CRC32C | Live | [`internal/storeio/vsk1_token_skip.go`](../../internal/storeio/vsk1_token_skip.go) |
| `WSK1` | `0x314b5357` | Wide columnar block skip trailer | LE; header CRC32C | Live | [`internal/storeio/columnar_wide_block.go`](../../internal/storeio/columnar_wide_block.go) |
| `VRA1` | `0x31415256` | 8-way interleaved rANS column codec | LE; trailing 4 B CRC32C | Live | [`internal/storeio/rans_column_codec.go`](../../internal/storeio/rans_column_codec.go) |
| `PAX1` | `0x31584150` | Sealed PAX columnar block with zonemaps/filters | LE; trailing 4 B CRC32C | Live | [`internal/paxblock/seal.go`](../../internal/paxblock/seal.go) |
| `CMDL` | `0x4c444d43` | MDL Bayes-net conditional code model | LE; trailing 4 B CRC32C | Standalone | [`internal/codec/cond_mdl.go`](../../internal/codec/cond_mdl.go) |
| `CNCD` | `0x44434e43` | Parent-conditioned dictionary-code column | LE; trailing 4 B CRC32C | Standalone | [`internal/codec/cond.go`](../../internal/codec/cond.go) |
| `GSH1` | `0x31485347` | Grammar-shredded string column frame | LE; header/body CRC32C | Live | [`internal/codec/shred.go`](../../internal/codec/shred.go) |
| `CTR1` | `0x31525443` | Unified MDL columnar tree codec frame | LE; header + trailer CRC32C | Live | [`internal/codec/tree.go`](../../internal/codec/tree.go) |
| `HXP1` | `0x31505848` | 4-bit hex/UUID nibble-packed column frame | LE; header/body CRC32C | Live | [`internal/codec/hex_pack.go`](../../internal/codec/hex_pack.go) |
| `AFM1` | `0x314d4641` | Lossless ALP float64 + order-1 Markov `VRA1` codec | LE; CRC32C validated | Live | [`internal/codec/alp_markov.go`](../../internal/codec/alp_markov.go) |
| `FRL1` | `0x314c5246` | Cross-column formula synthesis codec frame | LE; dual CRC32C | Live | [`internal/codec/formula_synth.go`](../../internal/codec/formula_synth.go) |
| `XCR1` | `0x31524358` | FD-quotient + conditional `VRA1` rANS codec | LE; dual CRC32C | Live | [`internal/codec/fd_quotient_xcr1.go`](../../internal/codec/fd_quotient_xcr1.go) |
| `UCT1` | `0x31544355` | Unified MDL-racing columnar table (`CTR1`/`XCR1`/`Raw`) | LE; CRC32C validated | Live | [`internal/codec/unified_table_codec.go`](../../internal/codec/unified_table_codec.go) |
| `VDELTA01` | `56 44 45 4c 54 41 30 31` | Corpus incremental delta segment | LE; XXH64 validated | Live | [`corpus/delta/format.go`](../../corpus/delta/format.go) |
| `VLXS0001` | `56 4c 58 53 30 30 30 31` | Corpus lexical statistics segment | LE; checksummed | Live | [`corpus/lexstats/format.go`](../../corpus/lexstats/format.go) |
| `VREC0001` | `56 52 45 43 30 30 30 31` | Corpus record file | LE; checksummed | Live | [`corpus/recfile/format.go`](../../corpus/recfile/format.go) |

### Format 0 envelopes, WAL, and durability

| Magic (ASCII) | Hex (LE u32 / bytes) | Role | Endian / integrity | Status | Authoritative source |
| --- | --- | --- | --- | --- | --- |
| `SJPAGE00` | `53 4a 50 41 47 45 30 30` | Format 0 page envelope | LE; dual CRC32C | Live | [`internal/storeio/page.go`](../../internal/storeio/page.go) |
| `SJINL000` | `53 4a 49 4e 4c 30 30 30` | Format 0 inline superblock | LE; checksummed | Live | [`internal/storeio/inline_superblock.go`](../../internal/storeio/inline_superblock.go) |
| `SJCATC00` | `53 4a 43 41 54 43 30 30` | Page catalog canonical record | LE; checksummed | Live | [`internal/storeio/page_catalog.go`](../../internal/storeio/page_catalog.go) |
| `SGMIGR00` | `53 47 4d 49 47 52 30 30` | Generation migration manifest | LE; checksummed | Live | [`internal/storeio/generation_migration_manifest.go`](../../internal/storeio/generation_migration_manifest.go) |
| `SGTVEC00` | `53 47 54 56 45 43 30 30` | Generation migration tablet vector | LE; checksummed | Live | [`internal/storeio/generation_migration_tablet_vector.go`](../../internal/storeio/generation_migration_tablet_vector.go) |
| `SJMTRL00` | `53 4a 4d 54 52 4c 30 30` | Materialization journal capsule | LE; checksummed | Live | [`internal/storeio/materialization_journal.go`](../../internal/storeio/materialization_journal.go) |
| `VJOURNAL` | `56 4a 4f 55 52 4e 41 4c` | Format 0 redo journal header | LE; checksummed | Live | [`internal/storeio/recovery_journal_framing.go`](../../internal/storeio/recovery_journal_framing.go) |
| `VRED` | `0x44455256` | Format 0 redo record frame | LE; sector-padded CRC32C pair | Live | [`internal/storeio/recovery_journal_framing.go`](../../internal/storeio/recovery_journal_framing.go) |
| `VJW1` | `0x31574a56` | Front-coded LZ4 batch body inside `VRED` | LE; enclosing `VRED` CRC32C pair | Live | [`internal/storeio/vjw_common.go`](../../internal/storeio/vjw_common.go), [`vjw1_journal_codec.go`](../../internal/storeio/vjw1_journal_codec.go) |
| `MVB1` | `0x3142564d` | Sparse visibility-delta MVCC bitset frame | LE; header + trailing CRC32C | Standalone | [`internal/delta/mvcc_bitset.go`](../../internal/delta/mvcc_bitset.go) |
| `VTXNMRK\x00` | `56 54 58 4e 4d 52 4b 00` | Cross-table transaction marker | LE; checksummed | Live | [`internal/storeio/txn_marker.go`](../../internal/storeio/txn_marker.go) |
| `VSP1` | `0x31505356` | Format 0 split image archive OR query spill block (see [disambiguation](#context-disambiguation)) | LE; SHA-256 (archive) / CRC32C (spill) | Live | [`internal/storeio/image_archive.go`](../../internal/storeio/image_archive.go), [`query/out_of_core_exec.go`](../../query/out_of_core_exec.go) |
| `STRROOT0` | `53 54 52 52 4f 4f 54 30` | Segmented tablet router root | LE; checksummed | Live | [`internal/storeio/segmented_tablet_router.go`](../../internal/storeio/segmented_tablet_router.go) |
| `AMLAB000` / `AHLAB000` | ASCII 8 B | Tablet anchor map and handle | LE; checksummed | Live | [`internal/storeio/tablet_anchor_map.go`](../../internal/storeio/tablet_anchor_map.go) |
| `VIBERVC\x00` | `56 49 42 45 52 56 43 00` | Durable root vector record | LE; checksummed | Live | [`internal/storeio/root_vector.go`](../../internal/storeio/root_vector.go) |
| `VIBECPG\x00` / `VIBECPM\x00` / `VIBECMI\x00` | ASCII 8 B | Checkpoint group, membership, and resize intent | LE; checksummed | Live | [`store/durable/checkpoint_group.go`](../../store/durable/checkpoint_group.go) |
| `VDBCAT\x00\x02` | `56 44 42 43 41 54 00 02` | Durable catalog commit envelope | LE; checksummed | Live | [`sql/driver/catalog_envelope.go`](../../sql/driver/catalog_envelope.go) |
| `VDBTXSTG` | `56 44 42 54 58 53 54 47` | Staged local commit record | LE; checksummed | Live | [`sql/driver/staged_commit.go`](../../sql/driver/staged_commit.go) |

### Indexes, sketches, and statistics

| Magic (ASCII) | Hex (LE u32 / bytes) | Role | Endian / integrity | Status | Authoritative source |
| --- | --- | --- | --- | --- | --- |
| `VLI2` | `0x32494c56` | Multi-level PGM learned index | LE; trailing 4 B CRC32C | Live | [`internal/storeio/vli2_pgm_index.go`](../../internal/storeio/vli2_pgm_index.go) |
| `LCI1` | `0x3149434c` | Learned-CDF monotone leaf directory | LE; CRC32C validated | Live | [`internal/index/learned_cdf.go`](../../internal/index/learned_cdf.go) |
| `EF01` | `0x31304645` | Succinct Elias-Fano monotone postings | LE; trailing 4 B CRC32C | Live | [`internal/index/elias_fano.go`](../../internal/index/elias_fano.go) |
| `BFF1` | `0x31464642` | 3-wise Binary Fuse filter (8-bit / 16-bit) | LE; trailing 4 B CRC32C | Live | [`internal/index/binary_fuse.go`](../../internal/index/binary_fuse.go) |
| `TRG1` | `0x31475254` | Roaring trigram substring `LIKE` index | LE; CRC32C validated | Live | [`internal/index/trigram_roaring.go`](../../internal/index/trigram_roaring.go) |
| `VBM1` | `0x314d4256` | Canonical 64K Array/Bitmap/Run container | LE; trailing 4 B CRC32C | Live | [`internal/bitmap/codec.go`](../../internal/bitmap/codec.go) |
| `VRP1` | `0x31505256` | Hybrid Roaring + Run + Elias-Fano postings | LE; trailing 4 B CRC32C | Live | [`internal/storeio/roaring_postings.go`](../../internal/storeio/roaring_postings.go) |
| `BSI1` | `0x31495342` | Bit-sliced index over `VRP1` slices | LE; trailing 4 B CRC32C | Live | [`internal/storeio/vrp1_bsi.go`](../../internal/storeio/vrp1_bsi.go) |
| `VBD1` | `0x31444256` | Order-preserving string dictionary `BSI1` | LE; trailing 4 B CRC32C | Live | [`internal/storeio/vrp1_bsi_dict.go`](../../internal/storeio/vrp1_bsi_dict.go) |
| `VZM1` | `0x314d5a56` | Column-major extent zonemap table | LE; CRC32C validated | Live | [`internal/storeio/zonemap_table.go`](../../internal/storeio/zonemap_table.go) |
| `VZM2` | `0x324d5a56` | 2D/3D Morton/Hilbert zone-map pruner | LE; header CRC32C | Live | [`internal/storeio/vzm2_zorder_cluster.go`](../../internal/storeio/vzm2_zorder_cluster.go) |
| `VVR1` | `0x31525656` | Flat Vamana + RaBitQ-ex vector graph | LE; header CRC32C | Live | [`internal/hnsw/vamana_rabitq_flat.go`](../../internal/hnsw/vamana_rabitq_flat.go) |
| `PGB1` | `0x31424750` | BP128 inverted BM25 full-text index | LE; header CRC32C | Live | [`internal/pgfts/bm25_bp128.go`](../../internal/pgfts/bm25_bp128.go) |
| `BP1S` | `0x53315042` | Snapshot-pinned durable `PGB1` sidecar | LE; header CRC32C | Live | [`store/durable/store_file_fts_bp128.go`](../../store/durable/store_file_fts_bp128.go) |
| `HLL1` | `0x314c4c48` | Streaming HyperLogLog++ 16K sketch | LE; trailing 4 B CRC32C | Live | [`query/streaming_sketches.go`](../../query/streaming_sketches.go) |
| `DDS1` | `0x31534444` | Streaming collapsing DDSketch quantile sketch | LE; trailing 4 B CRC32C | Live | [`query/streaming_sketches.go`](../../query/streaming_sketches.go) |
| `SBF1` | `0x31464253` | SafeBound join cardinality upper-bound stats | LE; CRC32C validated | Live | [`query/safebound_stats.go`](../../query/safebound_stats.go) |
| `VDBSTAT1` | `56 44 42 53 54 41 54 31` | Persisted `ANALYZE` statistics blob | LE; checksummed | Live | [`planner/analyze_wire.go`](../../planner/analyze_wire.go) |
| `VGRAPH01` | `56 47 52 41 50 48 30 31` | Property graph persistent format | LE; checksummed | Live | [`internal/vgraph/format.go`](../../internal/vgraph/format.go) |
| `BFS1` | `0x31534642` | Graph traversal stream frame | LE; checksummed | Live | [`graph/traversal_stream.go`](../../graph/traversal_stream.go) |
| `VRNG0001` / `VRNGEND1` | ASCII 8 B | Range index persistent header/footer | LE; checksummed | Live | [`internal/rangeidx/persist.go`](../../internal/rangeidx/persist.go) |
| `VTRGM001` / `VTRGMEND` | ASCII 8 B | Trigram index persistent header/footer | LE; checksummed | Live | [`internal/trgm/persist.go`](../../internal/trgm/persist.go) |
| `VSPV0001` / `VSPVEND!` / `VSPV002\x00` | ASCII 8 B | Sparse vector index persistence | LE; checksummed | Live | [`internal/sparsevec/persist.go`](../../internal/sparsevec/persist.go), [`sealed_v2.go`](../../internal/sparsevec/sealed_v2.go) |
| `VCOLB001` / `VCOLBEND` / `VCOLB002` | ASCII 8 B | ColBERT index persistence | LE; checksummed | Live | [`internal/colbert/persist.go`](../../internal/colbert/persist.go), [`sealed_v2.go`](../../internal/colbert/sealed_v2.go) |
| `VHNSW001` / `VHNSWEND` / `VHNSW002` | ASCII 8 B | HNSW index persistence | LE; checksummed | Live | [`internal/hnsw/persist.go`](../../internal/hnsw/persist.go), [`sealed_v2.go`](../../internal/hnsw/sealed_v2.go) |
| `vdbT` / `tin{D,C,S,F,G,I}` | ASCII 4 B | `tin` sidecar and wire stats/segment frames | LE; checksummed | Live | [`store/durable/store_file_tin_persist.go`](../../store/durable/store_file_tin_persist.go), [`internal/tin/sealed_stream.go`](../../internal/tin/sealed_stream.go) |

### Wire protocols, exchange, replication, and Raft transport

| Magic (ASCII) | Hex (LE u32 / bytes) | Role | Endian / integrity | Status | Authoritative source |
| --- | --- | --- | --- | --- | --- |
| `CSB2` | `0x32425343` | Multi-column streaming wire frame | LE; trailing 4 B CRC32C | Live | [`internal/colwire/stream_frame_v2.go`](../../internal/colwire/stream_frame_v2.go) |
| `CSD1` | `0x31445343` | Cross-frame delta dictionary frame | LE; trailing 4 B CRC32C | Live | [`internal/colwire/stream_dict.go`](../../internal/colwire/stream_dict.go) |
| `CSW1` | `0x31575343` | Structural / `ALP1` wire column | LE; trailing 4 B CRC32C | Live | [`internal/colwire/stream_dict.go`](../../internal/colwire/stream_dict.go), [`pgwire/csb2_direct.go`](../../pgwire/csb2_direct.go) |
| `CWPT` | `0x54505743` | Zero-transcode storage passthrough frame | LE; header CRC32C over body | Live | [`internal/colwire/passthrough.go`](../../internal/colwire/passthrough.go) |
| `CSBA` | `0x41425343` | Adaptive sparse-filter envelope over `CSB2` | LE; body CRC32C + inner `CSB2` CRC32C | Live | [`shardservice/replicated_query_encode.go`](../../shardservice/replicated_query_encode.go), [`pgwire/csba.go`](../../pgwire/csba.go) |
| `XCB2` | `0x32424358` | Distributed shuffle exchange block | LE; header CRC32C + conditional body CRC32C | Live | [`internal/exchange/block_csb2.go`](../../internal/exchange/block_csb2.go) |
| `VZT1` | `0x31545a56` | Zero-transcode shard streaming tunnel | LE; dual CRC32C (header + frame) | Live | [`gateway/zero_transcode_stream.go`](../../gateway/zero_transcode_stream.go) |
| `DBL1` | `0x314c4244` | Embedded Bloom sub-header inside `VZT1` | LE; enclosing `VZT1` CRC32C | Live | [`gateway/zero_transcode_stream.go`](../../gateway/zero_transcode_stream.go) |
| `DBLM1` | `44 42 4c 4d 31` | Standalone predicate-transfer Bloom filter | LE; header CRC32C over hdr+payload | Live | [`gateway/distributed_predicate_transfer.go`](../../gateway/distributed_predicate_transfer.go) |
| `EJI1` | `0x31494a45` | Portable verified `exprjit` IR wire frame | LE; trailing 4 B CRC32C | Live | [`internal/exprjit/ir_wire.go`](../../internal/exprjit/ir_wire.go) |
| `PJA1` | `0x31414a50` | Shard `exprjit` partial aggregate frame | LE; trailing 4 B CRC32C | Live | [`shardservice/exprjit_pushdown.go`](../../shardservice/exprjit_pushdown.go) |
| `VWF1` | `0x31465756` | Unified columnar wire frame | LE; CRC32C validated | Live | [`internal/wire/frame.go`](../../internal/wire/frame.go) |
| `VZW1` | `0x31575a56` | Zero-copy edge tunnel framing (`pgwire`) | LE; header + payload CRC32C | Live | [`pgwire/vzw1_edge_tunnel.go`](../../pgwire/vzw1_edge_tunnel.go) |
| `VBPW` | `0x57504256` | Vectorized `pgwire` binary frame | LE; CRC32C validated | Live | [`pgwire/vbp_wire.go`](../../pgwire/vbp_wire.go) |
| `VDB1\x00\x01\x00\x00` | `56 44 42 31 00 01 00 00` | Native binary client wire protocol | Protocol-specific | Live | [`pgwire/binary_wire.go`](../../pgwire/binary_wire.go) |
| `PAR1` | `0x31524150` | External Parquet interchange (boundary) | Parquet spec | Live | [`internal/parquet/parquet.go`](../../internal/parquet/parquet.go) |
| `VDBCMD\x00\x00` | `56 44 42 43 4d 44 00 00` | Outer deterministic replication command | LE; 8 B `CRC32C \|\| ^CRC32C` | Live | [`internal/replication/command.go`](../../internal/replication/command.go) |
| `VDBCMP\x00\x00` | `56 44 42 43 4d 50 00 00` | Retained command completion envelope | LE; 8 B `CRC32C \|\| ^CRC32C` | Live | [`internal/replication/completion.go`](../../internal/replication/completion.go) |
| `RMB1` | `0x31424d52` | Template-compressed mutation batch | LE; trailing 4 B CRC32C | Live | [`internal/replication/compact_batch_codec.go`](../../internal/replication/compact_batch_codec.go) |
| `VCR1` | `0x31524356` | Vectorized columnar Raft batch | LE; trailing 4 B CRC32C | Live | [`internal/replication/vcr1_columnar_batch_log.go`](../../internal/replication/vcr1_columnar_batch_log.go) |
| `JID1` / `JID2` / `JCP1` | `0x3144494a` / `0x3244494a` / `0x3150434a` | Apply-time JSON integer-delta and column-patch descriptors | LE; enclosing `VDBCMD` | Live | [`internal/replication/json_delta.go`](../../internal/replication/json_delta.go) |
| `VRL1` | `0x314c5256` | Replicated mutation delta log frame | LE; trailing 4 B CRC32C | Live | [`internal/replicatedstate/delta_log_codec.go`](../../internal/replicatedstate/delta_log_codec.go) |
| `VDBRSM\x00\x00` | `56 44 42 52 53 4d 00 00` | Replicated state header | LE; trailing 32 B domain SHA-256 | Live | [`internal/replicatedstate/state_codec.go`](../../internal/replicatedstate/state_codec.go) |
| `VDBTCTL\x00` .. `VDBTREL\x00` | ASCII 8 B | Hidden transaction state records | LE; trailing 32 B domain SHA-256 | Live | [`internal/replicatedstate/transaction_codec.go`](../../internal/replicatedstate/transaction_codec.go) |
| `VDBSNAP\x00` / `VDBSCHK\x00` / `VDBSREL\x00` / `VDBSEND\x00` | ASCII 8 B | Snapshot artifact stream (`UCT1`/LZ4 chunks) | LE; domain SHA-256 | Live | [`internal/replicatedstate/snapshot_artifact.go`](../../internal/replicatedstate/snapshot_artifact.go), [`snapshot_uct1.go`](../../internal/replicatedstate/snapshot_uct1.go) |
| `VDS1` | `0x31534456` | Merkle leaf delta snapshot stream frame | LE; trailing 4 B CRC32C + 128-bit fingerprint | Live | [`replication/delta_snapshot_stream.go`](../../replication/delta_snapshot_stream.go) |
| `VDSQ` | `0x51534456` | Deterministic cross-shard batch envelope | LE; trailing 4 B CRC32C | Live | [`replication/deterministic_sequencer.go`](../../replication/deterministic_sequencer.go) |
| `VTC1` / `VTP1` | `0x31435456` / `0x31505456` | Inline txn coordinator and target records | LE; trailing 4 B CRC32C | Live | [`internal/distributedtxn/codec.go`](../../internal/distributedtxn/codec.go) |
| `VTD1` | `0x31445456` | Interactive MVCC decision record (see [disambiguation](#context-disambiguation)) | LE; trailing 4 B CRC32C | Live | [`internal/distributedtxn/interactive_mvcc.go`](../../internal/distributedtxn/interactive_mvcc.go) |
| `VTI1` / `VTCI` | `0x31495456` / `0x49435456` | Interactive MVCC intent and coordinator lease | LE; trailing 4 B CRC32C | Live | [`internal/distributedtxn/interactive_mvcc.go`](../../internal/distributedtxn/interactive_mvcc.go), [`interactive_record.go`](../../internal/distributedtxn/interactive_record.go) |
| `VTJ1` / `VTCT` / `VTTT` | `0x314a5456` / `0x54435456` / `0x54545456` | Local txn journal and compacted tombstones | LE; trailing 4 B CRC32C | Live | [`internal/distributedtxn/journal.go`](../../internal/distributedtxn/journal.go) |
| `VTM1` / `VTCM` | `0x314d5456` / `0x4d435456` | Segmented txn manifest page & coordinator | LE; trailing 4 B CRC32C | Live | [`internal/distributedtxn/manifest.go`](../../internal/distributedtxn/manifest.go) |
| `VTRC` | `0x43525456` | Replicated txn control body | LE; trailing 4 B CRC32C | Live | [`internal/distributedtxn/replicated_codec.go`](../../internal/distributedtxn/replicated_codec.go) |
| `VDRF` | BE `0x56445246` | Raft peer transport frame (format 2) | BE; mTLS-authenticated stream | Live | [`internal/rafttransport/frame.go`](../../internal/rafttransport/frame.go) |
| `VDBGATE\x00` | `56 44 42 47 41 54 45 00` | Internal build compatibility preface (104 B) | BE capability words | Live | [`internal/buildgate/preface.go`](../../internal/buildgate/preface.go) |
| `VBENROL\x00` / `VBENACK\x00` | ASCII 8 B | Enrollment control RPC & ACK | BE; `TrafficShardControl` | Live | [`internal/rafttransport/enrollment_control.go`](../../internal/rafttransport/enrollment_control.go) |
| `VBSNAP\x00\x00` | `56 42 53 4e 41 50 00 00` | Snapshot transfer descriptor (232 B) | BE; fixed-width | Live | [`internal/snapshottransfer/descriptor.go`](../../internal/snapshottransfer/descriptor.go) |
| `VBSREQ\x00\x00` / `VBSRES\x00\x00` | ASCII 8 B | Snapshot transfer request/response | BE; `TrafficSnapshot` | Live | [`internal/snapshottransfer/service.go`](../../internal/snapshottransfer/service.go), [`source_control.go`](../../internal/snapshottransfer/source_control.go) |
| `BKI1` | `0x31494b42` | LZ4+CRC32C backup/snapshot chunk stream | LE; per-chunk + EOF CRC32C | Live | [`internal/backupimage/stream.go`](../../internal/backupimage/stream.go), [`internal/snapshottransfer/bki1_wire.go`](../../internal/snapshottransfer/bki1_wire.go) |
| `VBSPREQ\x00` / `VBSPRES\x00` | ASCII 8 B | Range-split artifact stream RPC | BE; `TrafficSnapshot` | Live | [`internal/splitartifact/protocol.go`](../../internal/splitartifact/protocol.go) |

Subsystem-local control and persistence families are also live at `8536349d4`:
`VRL*` (`internal/requestledger`), `VRG*` (`internal/routegate`), `VEL*`
(`internal/executionpin`), `VMB1` (`shardservice/mutation_batch.go`), `VSC1`
(`shardcontrol/journal.go`), `VPIT` (`internal/pitr`), `VNS1`/`VIS1`/`VRPL`
(`gateway/`), `VDPA` (`sql/driver/distributed_transaction.go`), `VDBRWAL\x00`/
`VDBRREC\x00`/`VDBSEGH\x00`/`VDBNODE\x00` (`internal/raftstore`), and
`VBCLUSBK`/`VBCONSBK`/`VBRSTACT`/`VBRSGRNT` (`internal/clusterbackup`,
`internal/clusterrestore`).

## Context disambiguation

Five 4-byte ASCII tags collide across unrelated live binary contexts. Always
dispatch by the enclosing file, page kind, or decoder API before matching
magic bytes.

| Tag | Context A | Context B |
| --- | --- | --- |
| `VCS1` | Compact primary leaf stripe ([`internal/storeio/compact_primary_stripe.go`](../../internal/storeio/compact_primary_stripe.go)) | Table/column optimizer statistics block inside `VSB1` ([`internal/storeio/vcs1_stats.go`](../../internal/storeio/vcs1_stats.go)) |
| `VPC2` | Per-column codec cascade frame ([`internal/storeio/cascade_frame_select.go`](../../internal/storeio/cascade_frame_select.go)) | Local publisher checkpoint file `.publisher-v1` ([`snapshot/publisher_resume.go`](../../snapshot/publisher_resume.go)) |
| `VTD1` | Shared immutable `TableDict` template + FSST dictionary ([`internal/storeio/table_dict.go`](../../internal/storeio/table_dict.go)) | Interactive MVCC transaction decision record ([`internal/distributedtxn/interactive_mvcc.go`](../../internal/distributedtxn/interactive_mvcc.go)) |
| `VFD1` | Functional-dependency dictionary fold inside `TVC1` ([`internal/storeio/vcc1_correlation.go`](../../internal/storeio/vcc1_correlation.go)) | Shared-`TableDict` FSST string column inside a compact leaf ([`internal/storeio/table_dict.go`](../../internal/storeio/table_dict.go)) |
| `VSP1` | Format 0 split image archive ([`internal/storeio/image_archive.go`](../../internal/storeio/image_archive.go)) | Out-of-core query spill block ([`query/out_of_core_exec.go`](../../query/out_of_core_exec.go)) |

Intentional cross-package reuses of the **same** logical format are not
collisions: `VCSB` (`storeio` + `columnbatch`), `CSW1` (`colwire` + `pgwire`),
`VDBSNAP\x00` (`replicatedstate` + `clusterbackup` + `pitr`), `VDBSTAIL`
(`rangesplit`), `VRPL` (`requestledger` + `gateway`), and `VBSREQ\x00\x00`/
`VBSRES\x00\x00` (`snapshottransfer`).

## Removed formats (verified absent at `8536349d4`)

The following legacy or prototype tags referenced by older documentation no
longer exist anywhere in non-test Go code on `origin/main` (`8536349d4`):

`CSC1`, `VJW2`, `VGCB`, `SMF1`, `VCDU`, `TTD1`, `VPR1`, `VJS1`, `VER1`,
`VBF1`, `VDW1`, `VDP1`, `ISDM`, `RS01`, `VRB1`, `SRF1`, `DRF1`, `HLC1`,
`HK1\x01`, `DML1`, `VDV1`, `VLD1`, `VHA1`, `VPKQ`, `VMH1`, `VAC1`, `HCS1`,
`HVQ1`, `IVH1`, `VWS1`, `GCR1`, `DLOC`, `DRUN`, `CPC1`, `SLM1`, `SLA1`,
`CWL1`, `WEL1`, `MBS1`, `IPM1`, `VDR1` (and `replication/delta_catchup.go`).

Note: `VPTD`, `VDS1`, and `VDSQ` remain **live** in
[`internal/storeio/vpk1_binary_leaf.go`](../../internal/storeio/vpk1_binary_leaf.go),
[`replication/delta_snapshot_stream.go`](../../replication/delta_snapshot_stream.go),
and [`replication/deterministic_sequencer.go`](../../replication/deterministic_sequencer.go).
